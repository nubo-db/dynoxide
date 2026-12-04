//! A point-in-time restore returns exactly the items the source held at the
//! time it names: whatever route wrote them, inside a transaction or not,
//! across a restart, once older writes have aged out of the window, with the
//! period changed, and with the clock set back.

use std::time::Duration;

use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::errors::DynoxideError;
use crate::storage::Storage;
use crate::storage_backend::ManualClock;
use crate::{Database, ImportOptions, Item};

const DAY: u64 = 86_400;
const START: u64 = 1_700_000_000;

fn req<T: DeserializeOwned>(v: Value) -> T {
    serde_json::from_value(v).unwrap()
}

fn open_memory() -> (Database, ManualClock) {
    let clock = ManualClock::new(START);
    let db = Database::from_storage(Storage::memory().unwrap().with_clock(clock.arc()));
    (db, clock)
}

fn open_file(path: &str, clock: &ManualClock) -> Database {
    Database::from_storage(Storage::new(path).unwrap().with_clock(clock.arc()))
}

fn create(db: &Database, name: &str) {
    db.create_table(req(json!({
        "TableName": name,
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"}
        ],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"}
        ],
        "BillingMode": "PAY_PER_REQUEST"
    })))
    .unwrap();
}

fn item(pk: &str, v: &str) -> Value {
    json!({"pk": {"S": pk}, "sk": {"S": "s"}, "v": {"S": v}})
}

fn key(pk: &str) -> Value {
    json!({"pk": {"S": pk}, "sk": {"S": "s"}})
}

fn put(db: &Database, table: &str, pk: &str, v: &str) {
    db.put_item(req(json!({"TableName": table, "Item": item(pk, v)})))
        .unwrap();
}

fn delete(db: &Database, table: &str, pk: &str) {
    db.delete_item(req(json!({"TableName": table, "Key": key(pk)})))
        .unwrap();
}

fn set_recovery(db: &Database, table: &str, on: bool, days: Option<u32>) -> Value {
    let mut spec = json!({"PointInTimeRecoveryEnabled": on});
    if let Some(days) = days {
        spec["RecoveryPeriodInDays"] = json!(days);
    }
    let answer = db
        .update_continuous_backups(req(json!({
            "TableName": table,
            "PointInTimeRecoverySpecification": spec
        })))
        .unwrap();
    serde_json::to_value(answer).unwrap()
}

fn window(db: &Database, table: &str) -> (f64, f64) {
    let answer = db
        .describe_continuous_backups(req(json!({"TableName": table})))
        .unwrap();
    let pitr = answer
        .continuous_backups_description
        .point_in_time_recovery_description;
    (
        pitr.earliest_restorable_date_time.unwrap(),
        pitr.latest_restorable_date_time.unwrap(),
    )
}

/// The table's items as stored: key, item and stored size, in key order.
type Rows = Vec<(String, String, String, i64)>;

fn rows(db: &Database, table: &str) -> Rows {
    db.with_storage(|side| {
        let meta = side.get_table_metadata(table)?.unwrap();
        let sql = format!(
            "SELECT pk, sk, item_json, item_size FROM \"{}\" ORDER BY pk, sk",
            meta.data_table().escaped()
        );
        let mut stmt = side.conn().prepare(&sql)?;
        let rows = stmt
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
            .collect::<rusqlite::Result<Rows>>()?;
        Ok(rows)
    })
    .unwrap()
}

fn now(clock: &ManualClock) -> f64 {
    use crate::storage_backend::Clock;
    clock.now_unix_secs_f64()
}

fn restore(db: &Database, source: &str, target: &str, at: f64) -> crate::errors::Result<Value> {
    db.restore_table_to_point_in_time(req(json!({
        "SourceTableName": source,
        "TargetTableName": target,
        "RestoreDateTime": at
    })))
    .map(|answer| serde_json::to_value(answer).unwrap())
}

/// Restore `source` to each of `points` into a new table, and check each
/// holds exactly the rows noted at that time.
fn check_restores(db: &Database, source: &str, label: &str, points: &[(f64, Rows)]) {
    for (n, (at, expected)) in points.iter().enumerate() {
        let target = format!("{source}_{label}_{n}");
        let answer = restore(db, source, &target, *at)
            .unwrap_or_else(|e| panic!("{label} restore {n} to {at}: {e}"));
        assert_eq!(
            answer["TableDescription"]["RestoreSummary"]["RestoreDateTime"],
            json!(at),
            "{label} {n}"
        );
        assert_eq!(&rows(db, &target), expected, "{label}: restore {n} to {at}");
    }
}

fn tick(clock: &ManualClock, ms: u64) {
    clock.tick(Duration::from_millis(ms));
}

/// Every write route, and the times between them: a restore to each of three
/// times holds what the source held then, item for item and byte for byte.
#[test]
fn a_restore_to_each_of_three_times_holds_what_every_write_route_left() {
    let (db, clock) = open_memory();
    create(&db, "Routes");
    db.update_time_to_live(req(json!({
        "TableName": "Routes",
        "TimeToLiveSpecification": {"Enabled": true, "AttributeName": "exp"}
    })))
    .unwrap();
    put(&db, "Routes", "before", "0");
    let at_enabling = rows(&db, "Routes");
    tick(&clock, 400);
    set_recovery(&db, "Routes", true, None);
    tick(&clock, 1000);

    // Round one.
    put(&db, "Routes", "a", "1");
    put(&db, "Routes", "b", "1");
    db.batch_write_item(req(json!({"RequestItems": {"Routes": [
        {"PutRequest": {"Item": item("c", "1")}},
        {"PutRequest": {"Item": item("d", "1")}}
    ]}})))
    .unwrap();
    db.transact_write_items(req(json!({"TransactItems": [
        {"Put": {"TableName": "Routes", "Item": item("e", "1")}},
        {"Update": {"TableName": "Routes", "Key": key("before"),
            "UpdateExpression": "SET v = :v", "ExpressionAttributeValues": {":v": {"S": "1"}}}}
    ]})))
    .unwrap();
    let mut expiring = item("exp", "1");
    expiring["exp"] = json!({"N": "1000"});
    db.put_item(req(json!({"TableName": "Routes", "Item": expiring})))
        .unwrap();
    let one = (now(&clock), rows(&db, "Routes"));
    tick(&clock, 1000);

    // Round two.
    db.update_item(req(json!({
        "TableName": "Routes", "Key": key("a"),
        "UpdateExpression": "SET v = :v", "ExpressionAttributeValues": {":v": {"S": "2"}}
    })))
    .unwrap();
    delete(&db, "Routes", "b");
    for statement in [
        "INSERT INTO \"Routes\" VALUE {'pk': 'f', 'sk': 's', 'v': '2'}",
        "UPDATE \"Routes\" SET v = '2' WHERE pk = 'c' AND sk = 's'",
        "DELETE FROM \"Routes\" WHERE pk = 'd' AND sk = 's'",
    ] {
        db.execute_statement(req(json!({"Statement": statement})))
            .unwrap();
    }
    db.execute_transaction(req(json!({"TransactStatements": [
        {"Statement": "INSERT INTO \"Routes\" VALUE {'pk': 'g', 'sk': 's', 'v': '2'}"},
        {"Statement": "UPDATE \"Routes\" SET v = '2' WHERE pk = 'e' AND sk = 's'"}
    ]})))
    .unwrap();
    db.batch_execute_statement(req(json!({"Statements": [
        {"Statement": "INSERT INTO \"Routes\" VALUE {'pk': 'h', 'sk': 's', 'v': '2'}"}
    ]})))
    .unwrap();
    let imported: Vec<Item> = vec![req(item("a", "2b")), req(item("i", "2"))];
    db.import_items("Routes", imported, ImportOptions::default())
        .unwrap();
    let two = (now(&clock), rows(&db, "Routes"));
    tick(&clock, 1000);

    // Round three.
    assert_eq!(db.sweep_ttl().unwrap(), 1);
    db.batch_write_item(req(json!({"RequestItems": {"Routes": [
        {"DeleteRequest": {"Key": key("c")}},
        {"PutRequest": {"Item": item("j", "3")}}
    ]}})))
    .unwrap();
    db.transact_write_items(req(json!({"TransactItems": [
        {"Delete": {"TableName": "Routes", "Key": key("e")}},
        {"Put": {"TableName": "Routes", "Item": item("a", "3")}}
    ]})))
    .unwrap();
    db.execute_statement(req(json!({
        "Statement": "DELETE FROM \"Routes\" WHERE pk = 'f' AND sk = 's'"
    })))
    .unwrap();
    let three = (now(&clock), rows(&db, "Routes"));
    tick(&clock, 1000);

    // Writes after the last time, which no restore may hold.
    for pk in ["a", "before", "g", "h", "i", "j"] {
        delete(&db, "Routes", pk);
    }
    put(&db, "Routes", "z", "4");

    for (_, noted) in [&one, &two, &three] {
        assert_ne!(noted, &rows(&db, "Routes"));
    }
    assert_ne!(one.1, two.1);
    assert_ne!(two.1, three.1);
    let earliest = window(&db, "Routes").0;
    assert_eq!(earliest, START as f64);
    check_restores(
        &db,
        "Routes",
        "routes",
        &[(earliest, at_enabling), one, two, three],
    );
}

/// The writes of one transaction share one time, so a restore holds all of
/// them or none; writes outside one each have their own.
#[test]
fn a_restore_holds_all_of_a_transaction_or_none_of_it() {
    let (db, clock) = open_memory();
    create(&db, "Txn");
    set_recovery(&db, "Txn", true, None);
    tick(&clock, 1000);
    put(&db, "Txn", "x", "1");
    let after_x = (now(&clock), rows(&db, "Txn"));
    tick(&clock, 1);
    put(&db, "Txn", "y", "1");
    let after_y = (now(&clock), rows(&db, "Txn"));
    tick(&clock, 1);
    db.transact_write_items(req(json!({"TransactItems": [
        {"Update": {"TableName": "Txn", "Key": key("x"),
            "UpdateExpression": "SET v = :v", "ExpressionAttributeValues": {":v": {"S": "2"}}}},
        {"Put": {"TableName": "Txn", "Item": item("z", "2")}},
        {"Delete": {"TableName": "Txn", "Key": key("y")}}
    ]})))
    .unwrap();
    let after_txn = (now(&clock), rows(&db, "Txn"));
    tick(&clock, 1);
    put(&db, "Txn", "x", "3");

    let times: Vec<i64> = db
        .with_storage(|side| {
            let mut stmt = side.conn().prepare(
                "SELECT at_ms FROM \"_dynoxide::restore_journal\" ORDER BY seq DESC LIMIT 4",
            )?;
            let times = stmt
                .query_map([], |r| r.get(0))?
                .collect::<rusqlite::Result<Vec<i64>>>()?;
            Ok(times)
        })
        .unwrap();
    // The last put, then the transaction's three rows at one time.
    assert!(times[0] > times[1], "{times:?}");
    assert_eq!(times[1..], [times[1]; 3], "{times:?}");

    let just_before_txn = (after_txn.0 - 0.001, after_y.1.clone());
    check_restores(
        &db,
        "Txn",
        "txn",
        &[after_x, after_y, just_before_txn, after_txn],
    );
}

/// The journal and the window are in the file: a restore after the engine
/// has been stopped and started again, twice, reaches writes from before
/// each restart.
#[test]
fn a_restore_reaches_back_across_restarts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("restart.db").to_str().unwrap().to_string();
    let clock = ManualClock::new(START);
    let db = open_file(&path, &clock);
    create(&db, "Kept");
    put(&db, "Kept", "a", "0");
    set_recovery(&db, "Kept", true, Some(7));
    tick(&clock, 1000);
    put(&db, "Kept", "a", "1");
    put(&db, "Kept", "b", "1");
    let one = (now(&clock), rows(&db, "Kept"));
    let described = window(&db, "Kept");
    drop(db);

    tick(&clock, 1000);
    let db = open_file(&path, &clock);
    assert_eq!(window(&db, "Kept").0, described.0);
    delete(&db, "Kept", "a");
    put(&db, "Kept", "c", "2");
    let two = (now(&clock), rows(&db, "Kept"));
    drop(db);

    tick(&clock, 1000);
    let db = open_file(&path, &clock);
    put(&db, "Kept", "b", "3");
    let three = (now(&clock), rows(&db, "Kept"));
    tick(&clock, 1000);
    delete(&db, "Kept", "b");
    check_restores(&db, "Kept", "restart", &[one, two, three]);
}

/// Writes older than the period age out: a time before the window's start
/// is refused, and a restore to one inside it still holds what the table
/// held then, after the journal rows before it have been trimmed.
#[test]
fn a_restore_inside_the_window_holds_its_items_after_older_writes_age_out() {
    let (db, clock) = open_memory();
    create(&db, "Aged");
    set_recovery(&db, "Aged", true, Some(1));
    let mut points = Vec::new();
    // Two rounds of writes a day, a quarter and a half of the way through it.
    for day in 0..4 {
        clock.tick(Duration::from_secs(DAY / 4));
        put(&db, "Aged", "k", &format!("day {day}"));
        put(&db, "Aged", &format!("only {day}"), "x");
        if day > 0 {
            delete(&db, "Aged", &format!("only {}", day - 1));
        }
        points.push((now(&clock), rows(&db, "Aged")));
        clock.tick(Duration::from_secs(DAY / 4));
        put(&db, "Aged", "k", &format!("day {day}, later"));
        put(&db, "Aged", &format!("later {day}"), "x");
        points.push((now(&clock), rows(&db, "Aged")));
        clock.tick(Duration::from_secs(DAY / 2));
    }
    // Now the start of day 4: the window reaches back a day, to the start of
    // day 3, so day 2's times have aged out and day 3's are in it.
    let (earliest, _) = window(&db, "Aged");
    assert_eq!(earliest, (START + 3 * DAY) as f64);
    let journal = |db: &Database| -> i64 {
        db.with_storage(|side| {
            Ok(side.conn().query_row(
                "SELECT COUNT(*) FROM \"_dynoxide::restore_journal\"",
                [],
                |r| r.get(0),
            )?)
        })
        .unwrap()
    };
    let before_trim = journal(&db);
    for (n, (at, _)) in points[..6].iter().enumerate() {
        let err = restore(&db, "Aged", &format!("too_old_{n}"), *at).unwrap_err();
        assert!(
            matches!(err, DynoxideError::InvalidRestoreTimeException(_)),
            "{err}"
        );
    }
    // A restore leaves the source's journal as it is. An update trims it,
    // and the times left still restore.
    check_restores(&db, "Aged", "aged", &points[6..]);
    assert_eq!(journal(&db), before_trim);
    set_recovery(&db, "Aged", true, Some(1));
    assert!(journal(&db) < before_trim);
    check_restores(&db, "Aged", "again", &points[6..]);
}

/// A period shortened moves the window's start forward at once; one
/// lengthened again doesn't move it back over writes the shorter one let go.
#[test]
fn a_period_shortened_and_lengthened_keeps_every_time_it_still_offers() {
    let (db, clock) = open_memory();
    create(&db, "Period");
    set_recovery(&db, "Period", true, None);
    let mut points = Vec::new();
    for day in 0..6 {
        clock.tick(Duration::from_secs(DAY));
        put(&db, "Period", "k", &format!("day {day}"));
        put(&db, "Period", &format!("only {day}"), "x");
        points.push((now(&clock), rows(&db, "Period")));
    }
    tick(&clock, 1000);
    // Shortened to two days: the start moves from the enabling to day 4.
    let shortened = set_recovery(&db, "Period", true, Some(2));
    let start = (now(&clock) - 2.0 * DAY as f64).floor();
    assert_eq!(
        shortened["ContinuousBackupsDescription"]["PointInTimeRecoveryDescription"]["EarliestRestorableDateTime"],
        json!(start)
    );
    assert!(restore(&db, "Period", "gone", points[2].0).is_err());
    check_restores(&db, "Period", "short", &points[4..]);

    // Lengthened to ten: the start stays where the shorter period left it.
    let lengthened = set_recovery(&db, "Period", true, Some(10));
    assert_eq!(
        lengthened["ContinuousBackupsDescription"]["PointInTimeRecoveryDescription"]["EarliestRestorableDateTime"],
        json!(start)
    );
    assert_eq!(
        lengthened["ContinuousBackupsDescription"]["PointInTimeRecoveryDescription"]["RecoveryPeriodInDays"],
        json!(10)
    );
    assert!(restore(&db, "Period", "still_gone", points[2].0).is_err());
    tick(&clock, 1000);
    put(&db, "Period", "k", "later");
    check_restores(&db, "Period", "long", &points[4..]);
}

/// With the clock set back, a time is read through the order the writes
/// were made in: a restore holds every write made up to the last one stamped
/// at or before it. The window never moves back before where it started.
#[test]
fn a_restore_after_the_clock_was_set_back_follows_the_order_of_the_writes() {
    let (db, clock) = open_memory();
    create(&db, "Back");
    put(&db, "Back", "k", "0");
    clock.set(START + DAY);
    set_recovery(&db, "Back", true, None);
    let at_enabling = rows(&db, "Back");

    clock.set(START + 3 * DAY);
    put(&db, "Back", "k", "1");
    let after_first = rows(&db, "Back");
    // Set back to day 2, before the write just made.
    clock.set(START + 2 * DAY);
    put(&db, "Back", "k", "2");
    put(&db, "Back", "two", "2");
    let after_second = rows(&db, "Back");
    clock.set(START + 4 * DAY);
    put(&db, "Back", "k", "3");
    let after_third = rows(&db, "Back");
    assert_ne!(after_first, after_second);

    let at = |days: f64| START as f64 + days * DAY as f64;
    check_restores(
        &db,
        "Back",
        "back",
        &[
            // Before every write.
            (at(1.5), at_enabling),
            // The second write is stamped day 2 but made after the first,
            // so any time from day 2 on holds both.
            (at(2.5), after_second.clone()),
            (at(3.0), after_second),
            (at(4.0), after_third),
        ],
    );
    // A time the first write's stamp alone would pick is not on offer as a
    // state of its own: the order of the writes decides.
    assert_ne!(rows(&db, "Back_back_2"), after_first);

    // A clock set back before the window's start leaves the start alone and
    // refuses every time, the present included.
    clock.set(START);
    let (earliest, latest) = window(&db, "Back");
    assert_eq!(earliest, (START + DAY) as f64);
    assert_eq!(latest, earliest);
    let err = restore(&db, "Back", "refused", START as f64).unwrap_err();
    assert!(
        matches!(err, DynoxideError::InvalidRestoreTimeException(_)),
        "{err}"
    );
}

/// A table with a vector index, whose items are billed at a size that
/// depends on it.
fn create_with_vectors(db: &Database, name: &str, with_index: bool) {
    let mut table = json!({
        "TableName": name,
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST"
    });
    if with_index {
        table["VectorIndexes"] = json!([{
            "IndexName": "cosine",
            "VectorAttribute": {"AttributeName": "embedding"},
            "Dimensions": 3,
            "DistanceFunction": "COSINE",
            "Projection": {"ProjectionType": "ALL"}
        }]);
    }
    db.create_table(req(table)).unwrap();
}

fn put_vector(db: &Database, table: &str, pk: &str, tag: &str) {
    db.put_item(req(json!({
        "TableName": table,
        "Item": {
            "pk": {"S": pk},
            "tag": {"S": tag},
            "embedding": {"L": [
                {"N": "0.123456789012345"},
                {"N": "0.223456789012345"},
                {"N": "0.323456789012345"}
            ]}
        }
    })))
    .unwrap();
}

fn size_and_count(db: &Database, table: &str) -> (Value, Value) {
    let table = serde_json::to_value(
        db.describe_table(req(json!({"TableName": table})))
            .unwrap()
            .table,
    )
    .unwrap();
    (table["TableSizeBytes"].clone(), table["ItemCount"].clone())
}

/// An item put back from the journal was sized for the vector indexes the
/// source had when it was written. A restore made after the index was
/// deleted sizes it as a table without the index does, and one with the
/// index kept as a table with it does.
#[test]
fn a_restored_item_is_sized_for_the_restored_tables_own_vector_indexes() {
    for delete_the_index in [true, false] {
        let (db, clock) = open_memory();
        create_with_vectors(&db, "Vectors", true);
        put_vector(&db, "Vectors", "a", "one");
        set_recovery(&db, "Vectors", true, None);
        tick(&clock, 10_000);
        let at = now(&clock);
        tick(&clock, 10_000);
        put_vector(&db, "Vectors", "a", "two");
        tick(&clock, 10_000);
        if delete_the_index {
            db.update_table(req(json!({
                "TableName": "Vectors",
                "VectorIndexUpdates": [{"Delete": {"IndexName": "cosine"}}]
            })))
            .unwrap();
        }
        tick(&clock, 10_000);
        restore(&db, "Vectors", "Copy", at).unwrap();

        create_with_vectors(&db, "Control", !delete_the_index);
        put_vector(&db, "Control", "a", "one");
        let (with_index, _) = size_and_count(&db, "Vectors");
        assert_eq!(
            size_and_count(&db, "Copy"),
            size_and_count(&db, "Control"),
            "index deleted: {delete_the_index}, source now {with_index}"
        );
    }
}
