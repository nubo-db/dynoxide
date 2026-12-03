//! The restore journal: what it records of each write route, whose time it
//! records, and what turning point-in-time recovery on and off, DeleteTable
//! and trimming leave of it.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use pollster::block_on;
use rusqlite::Connection;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use super::continuous_backups::{self, Recovery};
use super::helpers::with_write_transaction;
use crate::storage::Storage;
use crate::storage_backend::{BaseItemRow, Clock, DataTable, ManualClock};
use crate::{Database, ImportOptions, Item};

fn req<T: DeserializeOwned>(v: Value) -> T {
    serde_json::from_value(v).unwrap()
}

fn temp_path() -> (tempfile::TempDir, String) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.db").to_str().unwrap().to_string();
    (dir, path)
}

fn create(db: &Database, name: &str) {
    db.create_table(req(json!({
        "TableName": name,
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST"
    })))
    .unwrap();
}

fn put(db: &Database, table: &str, item: Value) {
    db.put_item(req(json!({"TableName": table, "Item": item})))
        .unwrap();
}

/// One row of the journal, as stored.
#[derive(Debug, Clone, PartialEq)]
struct Row {
    seq: i64,
    table_id: String,
    at_ms: i64,
    pk: String,
    sk: String,
    previous: Option<String>,
    previous_size: Option<i64>,
}

fn journal(conn: &Connection) -> Vec<Row> {
    let mut stmt = conn
        .prepare(
            "SELECT seq, table_id, at_ms, pk, sk, previous, previous_size \
             FROM \"_dynoxide::restore_journal\" ORDER BY seq",
        )
        .unwrap();
    stmt.query_map([], |r| {
        Ok(Row {
            seq: r.get(0)?,
            table_id: r.get(1)?,
            at_ms: r.get(2)?,
            pk: r.get(3)?,
            sk: r.get(4)?,
            previous: r.get(5)?,
            previous_size: r.get(6)?,
        })
    })
    .unwrap()
    .map(Result::unwrap)
    .collect()
}

fn data_name(side: &Storage, table: &str) -> String {
    side.get_table_metadata(table)
        .unwrap()
        .unwrap()
        .data_table()
        .name()
        .to_string()
}

fn contents(side: &Storage, data: &str) -> HashMap<(String, String), (String, i64)> {
    let sql = format!("SELECT pk, sk, item_json, item_size FROM \"{data}\"");
    let mut stmt = side.conn().prepare(&sql).unwrap();
    stmt.query_map([], |r| Ok(((r.get(0)?, r.get(1)?), (r.get(2)?, r.get(3)?))))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

fn triggers_on(side: &Storage, data: &str) -> u32 {
    side.journal_triggers_on(DataTable::named_for_tests(data))
        .unwrap()
}

/// Turn recovery on for `table` through `side`, as UpdateContinuousBackups
/// does, with a period of `days`.
fn turn_on(side: &Storage, table: &str, days: u32) -> Recovery {
    let meta = side.get_table_metadata(table).unwrap().unwrap();
    block_on(with_write_transaction(side, async {
        continuous_backups::turn_on(side, &meta, days).await
    }))
    .unwrap()
}

fn turn_off(side: &Storage, table: &str) {
    let meta = side.get_table_metadata(table).unwrap().unwrap();
    block_on(with_write_transaction(side, async {
        continuous_backups::turn_off(side, &meta).await
    }))
    .unwrap();
}

fn recovery(side: &Storage, table: &str) -> Option<Recovery> {
    let meta = side.get_table_metadata(table).unwrap().unwrap();
    block_on(continuous_backups::load(side, &meta)).unwrap()
}

/// Run `write` and check it journalled exactly the keys `expected`, in any
/// order, each with the item and its stored size from just before.
fn step(side: &Storage, data: &str, label: &str, expected: &[&str], write: impl FnOnce()) {
    let before = contents(side, data);
    let seen = journal(side.conn()).len();
    write();
    let rows: Vec<Row> = journal(side.conn())[seen..].to_vec();
    let mut keys: Vec<&str> = rows.iter().map(|r| r.pk.as_str()).collect();
    keys.sort();
    let mut want = expected.to_vec();
    want.sort();
    assert_eq!(keys, want, "{label}: keys journalled");
    for row in &rows {
        let was = before.get(&(row.pk.clone(), row.sk.clone()));
        assert_eq!(
            row.previous,
            was.map(|(json, _)| json.clone()),
            "{label}: previous image of {}",
            row.pk
        );
        assert_eq!(
            row.previous_size,
            was.map(|(_, size)| *size),
            "{label}: previous size of {}",
            row.pk
        );
    }
}

/// Every write route reaches the triggers, the public storage methods
/// included, and each write is one row holding the item as it was. The
/// updates a data table gets that don't change an item are not journalled.
#[test]
fn every_write_route_journals_one_row_with_the_previous_image() {
    let (_dir, path) = temp_path();
    let db = Database::new(&path).unwrap();
    create(&db, "Ttt");
    put(&db, "Ttt", json!({"pk": {"S": "x"}, "v": {"N": "0"}}));
    let side = Storage::new(&path).unwrap();
    let data = data_name(&side, "Ttt");
    assert_eq!(triggers_on(&side, &data), 0, "recovery off: no triggers");
    turn_on(&side, "Ttt", 35);
    assert_eq!(triggers_on(&side, &data), 2);

    step(&side, &data, "PutItem new", &["S:a"], || {
        put(&db, "Ttt", json!({"pk": {"S": "a"}}))
    });
    step(&side, &data, "PutItem overwrite", &["S:x"], || {
        put(&db, "Ttt", json!({"pk": {"S": "x"}, "v": {"N": "1"}}))
    });
    step(&side, &data, "UpdateItem existing", &["S:x"], || {
        db.update_item(req(json!({
            "TableName": "Ttt", "Key": {"pk": {"S": "x"}},
            "UpdateExpression": "SET v = :v", "ExpressionAttributeValues": {":v": {"N": "2"}}
        })))
        .unwrap();
    });
    step(&side, &data, "UpdateItem new", &["S:b"], || {
        db.update_item(req(json!({
            "TableName": "Ttt", "Key": {"pk": {"S": "b"}},
            "UpdateExpression": "SET v = :v", "ExpressionAttributeValues": {":v": {"N": "1"}}
        })))
        .unwrap();
    });
    step(&side, &data, "DeleteItem", &["S:b"], || {
        db.delete_item(req(json!({"TableName": "Ttt", "Key": {"pk": {"S": "b"}}})))
            .unwrap();
    });
    step(&side, &data, "DeleteItem of nothing", &[], || {
        db.delete_item(req(
            json!({"TableName": "Ttt", "Key": {"pk": {"S": "nothing"}}}),
        ))
        .unwrap();
    });
    step(&side, &data, "BatchWriteItem", &["S:c", "S:a"], || {
        db.batch_write_item(req(json!({"RequestItems": {"Ttt": [
            {"PutRequest": {"Item": {"pk": {"S": "c"}}}},
            {"DeleteRequest": {"Key": {"pk": {"S": "a"}}}}
        ]}})))
        .unwrap();
    });
    step(
        &side,
        &data,
        "TransactWriteItems",
        &["S:d", "S:c", "S:x"],
        || {
            db.transact_write_items(req(json!({"TransactItems": [
            {"Put": {"TableName": "Ttt", "Item": {"pk": {"S": "d"}}}},
            {"Update": {"TableName": "Ttt", "Key": {"pk": {"S": "c"}},
                "UpdateExpression": "SET v = :v", "ExpressionAttributeValues": {":v": {"N": "3"}}}},
            {"Delete": {"TableName": "Ttt", "Key": {"pk": {"S": "x"}}}}
        ]})))
        .unwrap();
        },
    );
    step(&side, &data, "PartiQL INSERT", &["S:e"], || {
        db.execute_statement(req(
            json!({"Statement": "INSERT INTO \"Ttt\" VALUE {'pk': 'e'}"}),
        ))
        .unwrap();
    });
    step(&side, &data, "PartiQL UPDATE", &["S:e"], || {
        db.execute_statement(req(
            json!({"Statement": "UPDATE \"Ttt\" SET v = 5 WHERE pk = 'e'"}),
        ))
        .unwrap();
    });
    step(&side, &data, "PartiQL DELETE", &["S:e"], || {
        db.execute_statement(req(
            json!({"Statement": "DELETE FROM \"Ttt\" WHERE pk = 'e'"}),
        ))
        .unwrap();
    });
    step(&side, &data, "ExecuteTransaction", &["S:f", "S:d"], || {
        db.execute_transaction(req(json!({"TransactStatements": [
            {"Statement": "INSERT INTO \"Ttt\" VALUE {'pk': 'f'}"},
            {"Statement": "UPDATE \"Ttt\" SET v = 6 WHERE pk = 'd'"}
        ]})))
        .unwrap();
    });
    step(&side, &data, "BatchExecuteStatement", &["S:g"], || {
        db.batch_execute_statement(req(json!({"Statements": [
            {"Statement": "INSERT INTO \"Ttt\" VALUE {'pk': 'g'}"}
        ]})))
        .unwrap();
    });
    step(&side, &data, "import", &["S:h", "S:g"], || {
        let items: Vec<Item> = vec![
            req(json!({"pk": {"S": "h"}})),
            req(json!({"pk": {"S": "g"}, "v": {"N": "7"}})),
        ];
        db.import_items("Ttt", items, ImportOptions::default())
            .unwrap();
    });
    db.update_time_to_live(req(json!({
        "TableName": "Ttt",
        "TimeToLiveSpecification": {"Enabled": true, "AttributeName": "exp"}
    })))
    .unwrap();
    step(&side, &data, "PutItem expiring", &["S:old"], || {
        put(
            &db,
            "Ttt",
            json!({"pk": {"S": "old"}, "exp": {"N": "1000"}}),
        )
    });
    step(&side, &data, "TTL sweep", &["S:old"], || {
        db.sweep_ttl().unwrap();
    });
    let table = DataTable::named_for_tests(&data);
    step(&side, &data, "Storage::put_item", &["S:z"], || {
        side.put_item(table, "S:z", "", "{\"pk\":{\"S\":\"z\"}}", 10)
            .unwrap();
    });
    step(
        &side,
        &data,
        "Storage::put_base_items",
        &["S:z", "S:y"],
        || {
            let row = |pk: &str| BaseItemRow {
                pk: pk.to_string(),
                sk: String::new(),
                item_json: format!(
                    "{{\"pk\":{{\"S\":\"{}\"}},\"bulk\":{{\"BOOL\":true}}}}",
                    &pk[2..]
                ),
                item_size: 12,
                cached_at: None,
            };
            side.put_base_items(table, &[row("S:z"), row("S:y")])
                .unwrap();
        },
    );
    step(&side, &data, "Storage::delete_item", &["S:y"], || {
        side.delete_item(table, "S:y", "").unwrap();
    });
    step(
        &side,
        &data,
        "updates of the stored size, cache time and digests",
        &[],
        || {
            side.conn()
                .execute_batch(&format!(
                    "UPDATE \"{data}\" SET item_size = item_size; \
                     UPDATE \"{data}\" SET cached_at = 1.0; \
                     UPDATE \"{data}\" SET hash_prefix = hash_prefix;"
                ))
                .unwrap();
        },
    );

    // Every row names the table by its id.
    let id = side
        .get_table_metadata("Ttt")
        .unwrap()
        .unwrap()
        .table_id
        .unwrap();
    assert!(journal(side.conn()).iter().all(|r| r.table_id == id));
}

/// A connection that has written to the table, so that its metadata cache
/// and prepared statements are warm, is journalled once another connection
/// turns recovery on, and stops being once it is turned off.
#[test]
fn a_warm_connection_follows_another_turning_recovery_on_and_off() {
    let (_dir, path) = temp_path();
    let a = Database::new(&path).unwrap();
    create(&a, "Www");
    for n in 0..3 {
        put(
            &a,
            "Www",
            json!({"pk": {"S": "w1"}, "n": {"N": n.to_string()}}),
        );
        a.import_items(
            "Www",
            vec![req(json!({"pk": {"S": "bulk"}, "n": {"N": n.to_string()}}))],
            ImportOptions::default(),
        )
        .unwrap();
    }
    let b = Storage::new(&path).unwrap();
    turn_on(&b, "Www", 35);
    let data = data_name(&b, "Www");
    step(&b, &data, "warm PutItem overwrite", &["S:w1"], || {
        put(&a, "Www", json!({"pk": {"S": "w1"}, "n": {"N": "9"}}))
    });
    step(&b, &data, "warm PutItem new", &["S:w2"], || {
        put(&a, "Www", json!({"pk": {"S": "w2"}}))
    });
    step(&b, &data, "warm import overwrite", &["S:bulk"], || {
        a.import_items(
            "Www",
            vec![req(json!({"pk": {"S": "bulk"}, "n": {"N": "9"}}))],
            ImportOptions::default(),
        )
        .unwrap();
    });
    turn_off(&b, "Www");
    step(&b, &data, "after turning off", &[], || {
        put(&a, "Www", json!({"pk": {"S": "w3"}}))
    });
}

/// A clock that moves on a millisecond each time it is read.
struct Ticking(AtomicU64);

impl Clock for Ticking {
    fn now_unix_secs(&self) -> u64 {
        self.0.fetch_add(1, Ordering::SeqCst) / 1000
    }
    fn now_unix_secs_f64(&self) -> f64 {
        self.0.fetch_add(1, Ordering::SeqCst) as f64 / 1000.0
    }
}

/// Every row one write transaction journals carries one time, read from the
/// database's clock; a write outside one reads the clock for itself, and a
/// transaction rolled back leaves no time behind.
#[test]
fn every_row_of_one_transaction_carries_one_time() {
    let (_dir, path) = temp_path();
    let db = Database::new(&path).unwrap();
    create(&db, "Ccc");
    let side = Storage::new(&path)
        .unwrap()
        .with_clock(Arc::new(Ticking(AtomicU64::new(1_700_000_000_000))));
    turn_on(&side, "Ccc", 35);
    let data = data_name(&side, "Ccc");
    let table = DataTable::named_for_tests(&data);
    let item = |pk: &str| format!("{{\"pk\":{{\"S\":\"{pk}\"}}}}");

    side.begin_transaction().unwrap();
    for pk in ["S:1", "S:2", "S:3"] {
        side.put_item(table, pk, "", &item(pk), 10).unwrap();
    }
    side.delete_item(table, "S:1", "").unwrap();
    side.commit().unwrap();
    let rows = journal(side.conn());
    assert_eq!(rows.len(), 4);
    assert!(rows.iter().all(|r| r.at_ms == rows[0].at_ms), "{rows:?}");
    // The clock is the database's: the manual time, not the wall clock's.
    assert!(rows[0].at_ms < 1_700_000_001_000, "{rows:?}");

    for pk in ["S:4", "S:5"] {
        side.put_item(table, pk, "", &item(pk), 10).unwrap();
    }
    let rows = journal(side.conn());
    assert!(
        rows[4].at_ms > rows[0].at_ms && rows[5].at_ms > rows[4].at_ms,
        "{rows:?}"
    );

    side.begin_transaction().unwrap();
    side.put_item(table, "S:6", "", &item("S:6"), 10).unwrap();
    side.rollback().unwrap();
    side.put_item(table, "S:7", "", &item("S:7"), 10).unwrap();
    let rows = journal(side.conn());
    assert_eq!(rows.len(), 7, "{rows:?}");
    assert!(rows[6].at_ms > rows[5].at_ms);
}

/// A time is held in whole milliseconds, rounded rather than cut short, so a
/// write at `.123` is not stamped `.122`.
#[test]
fn a_time_is_rounded_to_the_millisecond() {
    for (secs, ms) in [
        (1_700_000_000.123, 1_700_000_000_123),
        (1_700_000_000.000_5, 1_700_000_000_001),
        (1_700_000_000.999_9, 1_700_000_001_000),
    ] {
        assert_eq!(
            crate::storage_backend::clock::unix_millis(secs),
            ms,
            "{secs}"
        );
    }
}

/// A replace fires the insert trigger alone while `recursive_triggers` is
/// off, which it is on every connection Dynoxide opens. With it on, a replace
/// would be journalled twice.
#[test]
fn a_replace_is_journalled_once_with_recursive_triggers_off() {
    let (_dir, path) = temp_path();
    let db = Database::new(&path).unwrap();
    create(&db, "Rrr");
    put(&db, "Rrr", json!({"pk": {"S": "r"}}));
    let side = Storage::new(&path).unwrap();
    turn_on(&side, "Rrr", 35);
    let data = data_name(&side, "Rrr");
    let table = DataTable::named_for_tests(&data);
    let off: i64 = side
        .conn()
        .query_row("PRAGMA recursive_triggers", [], |r| r.get(0))
        .unwrap();
    assert_eq!(off, 0);
    step(&side, &data, "replace", &["S:r"], || {
        side.put_item(
            table,
            "S:r",
            "",
            "{\"pk\":{\"S\":\"r\"},\"n\":{\"N\":\"1\"}}",
            10,
        )
        .unwrap();
    });
    side.conn()
        .execute_batch("PRAGMA recursive_triggers = ON")
        .unwrap();
    let seen = journal(side.conn()).len();
    side.put_item(
        table,
        "S:r",
        "",
        "{\"pk\":{\"S\":\"r\"},\"n\":{\"N\":\"2\"}}",
        10,
    )
    .unwrap();
    assert_eq!(journal(side.conn()).len() - seen, 2);
}

/// The time function is marked innocuous, so the triggers run on a
/// connection with `trusted_schema` off; one not so marked can't be called
/// from them there.
#[test]
fn the_time_function_runs_with_trusted_schema_off() {
    let (_dir, path) = temp_path();
    let db = Database::new(&path).unwrap();
    create(&db, "Sss");
    let side = Storage::new(&path).unwrap();
    turn_on(&side, "Sss", 35);
    let data = data_name(&side, "Sss");
    side.conn()
        .execute_batch("PRAGMA trusted_schema = OFF")
        .unwrap();
    step(&side, &data, "trusted_schema off", &["S:t"], || {
        side.put_item(DataTable::named_for_tests(&data), "S:t", "", "{}", 2)
            .unwrap();
    });

    let raw = Connection::open(&path).unwrap();
    raw.create_scalar_function(
        "dynoxide_journal_ms",
        0,
        rusqlite::functions::FunctionFlags::SQLITE_UTF8,
        |_| Ok(0i64),
    )
    .unwrap();
    raw.execute_batch("PRAGMA trusted_schema = OFF").unwrap();
    let insert = format!(
        "INSERT INTO \"{data}\" (pk, sk, item_json, item_size, hash_prefix) \
         VALUES ('S:u', '', '{{}}', 2, '')"
    );
    let err = raw.execute_batch(&insert).unwrap_err().to_string();
    assert!(err.contains("unsafe use of dynoxide_journal_ms"), "{err}");
}

/// A connection without the time function, as an engine without it opens
/// the file (an older build refuses the file's schema version first), can't
/// write a table with recovery on: the write fails and writes nothing.
#[test]
fn a_connection_without_the_time_function_cannot_write_the_table() {
    let (_dir, path) = temp_path();
    let db = Database::new(&path).unwrap();
    create(&db, "Nnn");
    let side = Storage::new(&path).unwrap();
    turn_on(&side, "Nnn", 35);
    let data = data_name(&side, "Nnn");
    let raw = Connection::open(&path).unwrap();
    let err = raw
        .execute_batch(&format!(
            "INSERT OR REPLACE INTO \"{data}\" (pk, sk, item_json, item_size, hash_prefix) \
             VALUES ('S:n', '', '{{}}', 2, '')"
        ))
        .unwrap_err()
        .to_string();
    assert!(err.contains("no such function"), "{err}");
    assert!(contents(&side, &data).is_empty());
    put(&db, "Nnn", json!({"pk": {"S": "n"}}));
    let err = raw
        .execute_batch(&format!("DELETE FROM \"{data}\""))
        .unwrap_err()
        .to_string();
    assert!(err.contains("no such function"), "{err}");
    assert_eq!(contents(&side, &data).len(), 1);
}

/// What a schema change to a data table does to its triggers: a column added
/// keeps them and a rename moves them, but a copy into a new table that drops
/// the old one loses them, which is why a schema step that does that puts
/// them back.
#[test]
fn a_data_table_copied_and_dropped_loses_its_triggers() {
    let (_dir, path) = temp_path();
    let db = Database::new(&path).unwrap();
    create(&db, "Mmm");
    put(&db, "Mmm", json!({"pk": {"S": "m"}}));
    let side = Storage::new(&path).unwrap();
    turn_on(&side, "Mmm", 35);
    let data = data_name(&side, "Mmm");
    let conn = side.conn();
    conn.execute_batch(&format!("ALTER TABLE \"{data}\" ADD COLUMN extra TEXT"))
        .unwrap();
    assert_eq!(triggers_on(&side, &data), 2, "a column added keeps them");
    let renamed = format!("{data}::renamed");
    conn.execute_batch(&format!("ALTER TABLE \"{data}\" RENAME TO \"{renamed}\""))
        .unwrap();
    let on_renamed: u32 = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'trigger' AND tbl_name = ?1",
            [&renamed],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(on_renamed, 2, "a rename moves them");
    conn.execute_batch(&format!(
        "CREATE TABLE \"{data}\" AS SELECT * FROM \"{renamed}\"; DROP TABLE \"{renamed}\";"
    ))
    .unwrap();
    assert_eq!(
        triggers_on(&side, &data),
        0,
        "a table made by a copy has none"
    );
}

/// Turning recovery on stores as the floor the second read from the database's clock, and
/// starts the journal empty, even of rows an earlier spell left; turning it
/// off takes the triggers, the rows and the record together.
#[test]
fn turning_recovery_on_and_off_leaves_the_journal_and_the_floor_as_described() {
    let clock = ManualClock::new(1_700_000_000);
    let db = Database::from_storage(Storage::memory().unwrap().with_clock(clock.arc()));
    create(&db, "Ooo");
    put(&db, "Ooo", json!({"pk": {"S": "a"}}));
    db.with_storage(|side| {
        let data = data_name(side, "Ooo");
        clock.tick(std::time::Duration::from_millis(250));
        let on = turn_on(side, "Ooo", 7);
        assert_eq!(
            on,
            Recovery {
                floor_ms: 1_700_000_000_000,
                period_days: 7
            }
        );
        assert_eq!(recovery(side, "Ooo"), Some(on));
        assert_eq!(triggers_on(side, &data), 2);
        Ok(())
    })
    .unwrap();
    put(&db, "Ooo", json!({"pk": {"S": "b"}}));
    db.with_storage(|side| {
        assert_eq!(journal(side.conn()).len(), 1);
        let data = data_name(side, "Ooo");
        turn_off(side, "Ooo");
        assert_eq!(recovery(side, "Ooo"), None);
        assert_eq!(triggers_on(side, &data), 0);
        assert!(journal(side.conn()).is_empty());

        // Rows a crash could have left for the table are cleared when it is
        // turned on again.
        let meta = side.get_table_metadata("Ooo").unwrap().unwrap();
        let id = crate::actions::table_id_of(&meta);
        side.conn()
            .execute(
                "INSERT INTO \"_dynoxide::restore_journal\" (table_id, at_ms, pk, sk) \
                 VALUES (?1, 1, 'S:left', '')",
                [&id],
            )
            .unwrap();
        clock.tick(std::time::Duration::from_secs(1));
        assert_eq!(turn_on(side, "Ooo", 35).floor_ms, 1_700_000_001_000);
        assert!(journal(side.conn()).is_empty());
        Ok(())
    })
    .unwrap();
}

/// DeleteTable takes the table's journal rows and record with it, and a new
/// table of the name starts with recovery off and no triggers.
#[test]
fn deletetable_takes_the_journal_and_the_record() {
    let db = Database::memory().unwrap();
    create(&db, "Ddd");
    create(&db, "Kept");
    db.with_storage(|side| {
        turn_on(side, "Ddd", 35);
        turn_on(side, "Kept", 35);
        Ok(())
    })
    .unwrap();
    put(&db, "Ddd", json!({"pk": {"S": "a"}}));
    put(&db, "Kept", json!({"pk": {"S": "a"}}));
    db.delete_table(req(json!({"TableName": "Ddd"}))).unwrap();
    create(&db, "Ddd");
    db.with_storage(|side| {
        let rows = journal(side.conn());
        let kept = crate::actions::table_id_of(&side.get_table_metadata("Kept")?.unwrap());
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].table_id, kept);
        assert_eq!(recovery(side, "Ddd"), None);
        assert_eq!(triggers_on(side, &data_name(side, "Ddd")), 0);
        assert!(
            side.get_record(&super::table_records::Kind::ContinuousBackups.key("Ddd"))?
                .is_none()
        );
        Ok(())
    })
    .unwrap();
}

/// Trimming removes the rows older than the period, by sequence, and raises
/// the floor to the period's start in the same transaction. A period
/// lengthened afterwards, or a clock set back, can't move the floor back.
#[test]
fn trimming_removes_the_old_rows_and_raises_the_floor_for_good() {
    const DAY: u64 = 86_400;
    let clock = ManualClock::new(1_700_000_000);
    let db = Database::from_storage(Storage::memory().unwrap().with_clock(clock.arc()));
    create(&db, "Aaa");
    db.with_storage(|side| {
        turn_on(side, "Aaa", 2);
        Ok(())
    })
    .unwrap();
    // A write on each of four days.
    for day in 0..4 {
        put(
            &db,
            "Aaa",
            json!({"pk": {"S": "k"}, "day": {"N": day.to_string()}}),
        );
        clock.tick(std::time::Duration::from_secs(DAY));
    }
    let trim = |side: &Storage| {
        let meta = side.get_table_metadata("Aaa").unwrap().unwrap();
        let on = block_on(continuous_backups::load(side, &meta))
            .unwrap()
            .unwrap();
        block_on(with_write_transaction(side, async {
            continuous_backups::trim(side, &meta, on).await
        }))
        .unwrap()
    };
    db.with_storage(|side| {
        // Now day 4: the period reaches back to day 2.
        let trimmed = trim(side);
        assert_eq!(trimmed.floor_ms, (1_700_000_000 + 2 * DAY) as i64 * 1000);
        // The rows of days 0 to 2 go, the last at the period's start itself.
        let left: Vec<i64> = journal(side.conn()).iter().map(|r| r.at_ms).collect();
        assert_eq!(left, vec![(1_700_000_000 + 3 * DAY) as i64 * 1000]);
        assert_eq!(recovery(side, "Aaa"), Some(trimmed));

        // Lengthening the period keeps the floor where trimming left it.
        let longer = turn_on(side, "Aaa", 10);
        assert_eq!(longer.floor_ms, trimmed.floor_ms);
        assert_eq!(longer.earliest_ms(clock_ms(&clock)), trimmed.floor_ms);
        Ok(())
    })
    .unwrap();

    // A clock set back before the floor doesn't move it back.
    clock.set(1_700_000_000);
    db.with_storage(|side| {
        let on = recovery(side, "Aaa").unwrap();
        assert_eq!(trim(side), on);
        assert_eq!(on.earliest_ms(clock_ms(&clock)), on.floor_ms);
        Ok(())
    })
    .unwrap();
}

fn clock_ms(clock: &ManualClock) -> i64 {
    crate::storage_backend::clock::now_unix_millis(clock)
}

/// Trimming goes by sequence number: after a clock set back, a row stamped
/// earlier than an older one is removed only with everything before it, so
/// the rows left still undo every change after any time in the window.
#[test]
fn trimming_after_the_clock_went_back_removes_a_prefix_by_sequence() {
    const DAY: u64 = 86_400;
    let clock = ManualClock::new(1_700_000_000 + 10 * DAY);
    let db = Database::from_storage(Storage::memory().unwrap().with_clock(clock.arc()));
    create(&db, "Bbb");
    db.with_storage(|side| {
        turn_on(side, "Bbb", 1);
        Ok(())
    })
    .unwrap();
    // Day 10, then the clock goes back to day 9, then on to day 12.
    put(&db, "Bbb", json!({"pk": {"S": "k"}, "n": {"N": "1"}}));
    clock.set(1_700_000_000 + 9 * DAY);
    put(&db, "Bbb", json!({"pk": {"S": "k"}, "n": {"N": "2"}}));
    clock.set(1_700_000_000 + 12 * DAY);
    put(&db, "Bbb", json!({"pk": {"S": "k"}, "n": {"N": "3"}}));
    db.with_storage(|side| {
        let before = journal(side.conn());
        assert_eq!(before.len(), 3);
        let meta = side.get_table_metadata("Bbb").unwrap().unwrap();
        let on = block_on(continuous_backups::load(side, &meta))
            .unwrap()
            .unwrap();
        block_on(with_write_transaction(side, async {
            continuous_backups::trim(side, &meta, on).await
        }))
        .unwrap();
        // The period starts at day 11: both earlier rows go, and the row
        // after them stays, whatever order their times are in.
        let left = journal(side.conn());
        assert_eq!(left, before[2..].to_vec());
        Ok(())
    })
    .unwrap();
}

/// The journal reads the same way on a file reopened after the engine
/// stopped: the rows, the triggers and the record are in the file.
#[test]
fn the_journal_and_the_record_survive_a_restart() {
    let (_dir, path) = temp_path();
    let db = Database::new(&path).unwrap();
    create(&db, "Ppp");
    db.with_storage(|side| {
        turn_on(side, "Ppp", 35);
        Ok(())
    })
    .unwrap();
    put(&db, "Ppp", json!({"pk": {"S": "a"}}));
    let on = db.with_storage(|side| Ok(recovery(side, "Ppp"))).unwrap();
    drop(db);
    let db = Database::new(&path).unwrap();
    put(&db, "Ppp", json!({"pk": {"S": "a"}, "n": {"N": "1"}}));
    db.with_storage(|side| {
        assert_eq!(recovery(side, "Ppp"), on);
        let rows = journal(side.conn());
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[1].previous.as_deref(), Some("{\"pk\":{\"S\":\"a\"}}"));
        Ok(())
    })
    .unwrap();
}

/// The snapshot copies the engine keeps in memory can be written as the
/// engine writes them: the time function is registered on them too.
#[test]
fn an_in_memory_copy_of_the_database_has_the_time_function() {
    let db = Database::memory().unwrap();
    create(&db, "Snap");
    db.with_storage(|side| {
        turn_on(side, "Snap", 35);
        let copy = side.backup_to_memory()?;
        let data = data_name(side, "Snap");
        copy.execute_batch(&format!(
            "INSERT INTO \"{data}\" (pk, sk, item_json, item_size, hash_prefix) \
             VALUES ('S:c', '', '{{}}', 2, '')"
        ))?;
        assert_eq!(journal(&copy).len(), 1);
        Ok(())
    })
    .unwrap();
}

/// A restore reads the journal rows after its cut a page at a time. Each
/// page is one walk of the table's sequence index from where the last one
/// stopped: no sort, and no pass over the rows other pages read, so a
/// restore reads each row once however many pages it takes.
#[test]
fn a_page_of_the_journal_is_read_from_the_sequence_index_without_a_sort() {
    let db = Database::memory().unwrap();
    let plan = db
        .with_storage(|side| {
            let (sql, params) =
                crate::storage_backend::sql_builders::journal_rows_page("id", 0, 1000);
            let mut stmt = side.conn().prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
            let rows = stmt
                .query_map(rusqlite::params_from_iter(params.iter()), |r| {
                    r.get::<_, String>(3)
                })?
                .collect::<rusqlite::Result<Vec<String>>>()?;
            Ok(rows)
        })
        .unwrap();
    assert!(
        plan.iter()
            .any(|step| step.contains("USING INDEX") && step.contains("seq>?")),
        "{plan:?}"
    );
    assert!(
        !plan.iter().any(|step| step.contains("TEMP B-TREE")),
        "{plan:?}"
    );
}

/// A transaction that couldn't begin, because another connection held the
/// write lock, leaves no time fixed: the writes after it, each committed on
/// its own, read the clock each time. A begin refused because a transaction
/// is already open leaves that transaction's one time as it was.
#[test]
fn a_transaction_that_failed_to_begin_fixes_no_time() {
    let (_dir, path) = temp_path();
    create(&Database::new(&path).unwrap(), "Bbb");
    let clock = ManualClock::new(1_700_000_000);
    let side = Storage::new(&path).unwrap().with_clock(clock.arc());
    turn_on(&side, "Bbb", 35);
    let data = data_name(&side, "Bbb");
    let table = DataTable::named_for_tests(&data);
    let item = |pk: &str| format!("{{\"pk\":{{\"S\":\"{pk}\"}}}}");

    side.conn().busy_timeout(std::time::Duration::ZERO).unwrap();
    let other = Connection::open(&path).unwrap();
    other.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert!(side.begin_transaction().is_err());
    other.execute_batch("COMMIT").unwrap();

    side.put_item(table, "S:1", "", &item("S:1"), 10).unwrap();
    clock.tick(std::time::Duration::from_secs(5));
    side.put_item(table, "S:2", "", &item("S:2"), 10).unwrap();
    let rows = journal(side.conn());
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert_eq!(rows[1].at_ms - rows[0].at_ms, 5_000, "{rows:?}");

    side.begin_transaction().unwrap();
    side.put_item(table, "S:3", "", &item("S:3"), 10).unwrap();
    clock.tick(std::time::Duration::from_secs(5));
    assert!(side.begin_transaction().is_err());
    side.put_item(table, "S:4", "", &item("S:4"), 10).unwrap();
    side.commit().unwrap();
    let rows = journal(side.conn());
    assert_eq!(rows.len(), 4, "{rows:?}");
    assert_eq!(rows[3].at_ms, rows[2].at_ms, "{rows:?}");
}
