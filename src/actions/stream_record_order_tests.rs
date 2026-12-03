//! The step to schema version 18, which gives `_stream_records` an index on
//! the table name and sequence number and a `created_at_ms` column, on files
//! an earlier build wrote.

use crate::Database;
use crate::storage_backend::schema::STREAM_RECORD_ORDER;
use crate::storage_backend::sql_builders::{
    SCHEMA_VERSION, STREAM_RECORDS_HAVE_CREATED_AT_MS, STREAM_RECORDS_INDEX,
};
use rusqlite::Connection;
use serde_json::{Value, json};

/// The schema version just before the step.
pub(crate) const BEFORE: u32 = STREAM_RECORD_ORDER - 1;

/// The second each record of [`file_before_the_step`] was written in.
const WRITTEN: [i64; 3] = [1_700_000_100, 1_700_000_101, 1_700_000_102];

fn from<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

fn temp_path() -> (tempfile::TempDir, String) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db").to_str().unwrap().to_string();
    (dir, path)
}

fn put(db: &Database, value: &str) {
    db.put_item(from(json!({
        "TableName": "Events",
        "Item": {"pk": {"S": "r"}, "v": {"S": value}}
    })))
    .unwrap();
}

/// Write a file as a build at schema version 17 left it: a table `Events`
/// with a stream and three records, `r0` to `r2`, written in the seconds of
/// [`WRITTEN`], and `_stream_records` with neither the index nor the
/// `created_at_ms` column.
pub(crate) fn file_before_the_step(path: &str) {
    {
        let db = Database::new(path).unwrap();
        db.create_table(from(json!({
            "TableName": "Events",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST",
            "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"}
        })))
        .unwrap();
        for i in 0..WRITTEN.len() {
            put(&db, &format!("r{i}"));
        }
    }
    let conn = Connection::open(path).unwrap();
    conn.execute_batch(&format!(
        "DROP INDEX \"{STREAM_RECORDS_INDEX}\";
         ALTER TABLE _stream_records DROP COLUMN created_at_ms;"
    ))
    .unwrap();
    for (offset, second) in WRITTEN.iter().enumerate() {
        conn.execute(
            "UPDATE _stream_records SET created_at = ?1 WHERE rowid = (SELECT rowid \
             FROM _stream_records ORDER BY CAST(sequence_number AS INTEGER) LIMIT 1 OFFSET ?2)",
            rusqlite::params![second, offset as i64],
        )
        .unwrap();
    }
    conn.execute(
        "UPDATE _config SET value = ?1 WHERE key = 'schema_version'",
        [BEFORE.to_string()],
    )
    .unwrap();
}

pub(crate) fn recorded(path: &str) -> String {
    Connection::open(path)
        .unwrap()
        .query_row(
            "SELECT value FROM _config WHERE key = 'schema_version'",
            [],
            |row| row.get(0),
        )
        .unwrap()
}

/// Whether the file has the index, and whether it has the column.
pub(crate) fn index_and_column(path: &str) -> (bool, bool) {
    let conn = Connection::open(path).unwrap();
    let index = conn
        .query_row(
            "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'index' AND name = ?1)",
            [STREAM_RECORDS_INDEX],
            |row| row.get(0),
        )
        .unwrap();
    let column = conn
        .query_row(STREAM_RECORDS_HAVE_CREATED_AT_MS, [], |row| row.get(0))
        .unwrap();
    (index, column)
}

/// Every stream record's `created_at` and `created_at_ms`, in sequence order.
fn write_times(path: &str) -> Vec<(i64, Option<i64>)> {
    Connection::open(path)
        .unwrap()
        .prepare(
            "SELECT created_at, created_at_ms FROM _stream_records \
             ORDER BY CAST(sequence_number AS INTEGER)",
        )
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

/// Every object in a file with the statement that made it, its recorded
/// version, and every stream record it holds.
type Everything = (
    Vec<(String, String, Option<String>)>,
    String,
    Vec<Vec<String>>,
);

/// What [`Everything`] a file holds, for telling whether an open changed
/// anything.
fn everything(path: &str) -> Everything {
    let conn = Connection::open(path).unwrap();
    let objects = conn
        .prepare("SELECT type, name, sql FROM sqlite_master ORDER BY type, name")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    let records = conn
        .prepare(
            "SELECT sequence_number, created_at, quote(created_at_ms), event_id \
             FROM _stream_records ORDER BY rowid",
        )
        .unwrap()
        .query_map([], |row| {
            Ok(vec![
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?.to_string(),
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
            ])
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    (objects, recorded(path), records)
}

/// The `v` of every record one GetRecords call returns from an iterator
/// built from `body` on the table's stream.
fn read(db: &Database, body: Value) -> Vec<String> {
    let arn = db
        .describe_table(from(json!({"TableName": "Events"})))
        .unwrap()
        .table
        .latest_stream_arn
        .unwrap();
    let shard = db
        .describe_stream(from(json!({"StreamArn": arn})))
        .unwrap()
        .stream_description
        .shards[0]
        .shard_id
        .clone();
    let mut request = json!({"StreamArn": arn, "ShardId": shard});
    for (key, value) in body.as_object().unwrap() {
        request[key] = value.clone();
    }
    let iterator = db
        .get_shard_iterator(from(request))
        .unwrap()
        .shard_iterator
        .unwrap();
    db.get_records(from(json!({"ShardIterator": iterator})))
        .unwrap()
        .records
        .iter()
        .map(|record| {
            let image = record.dynamodb.new_image.as_ref().unwrap();
            serde_json::to_value(&image["v"]).unwrap()["S"]
                .as_str()
                .unwrap()
                .to_string()
        })
        .collect()
}

/// The records a file from before the step holds, read from the start.
fn assert_records(db: &Database) {
    let all = ["r0", "r1", "r2"];
    assert_eq!(read(db, json!({"ShardIteratorType": "TRIM_HORIZON"})), all);
}

#[test]
fn a_file_before_the_step_opens_with_the_index_and_the_write_time_column() {
    let (_dir, path) = temp_path();
    file_before_the_step(&path);
    assert_eq!(recorded(&path), BEFORE.to_string());
    assert_eq!(index_and_column(&path), (false, false));

    {
        let db = Database::new(&path).unwrap();
        assert_records(&db);
        put(&db, "r3");
    }
    assert_eq!(recorded(&path), SCHEMA_VERSION.to_string());
    assert_eq!(index_and_column(&path), (true, true));
    let times = write_times(&path);
    // The older records are left without a time in milliseconds, and the one
    // written since holds one, in the second it reports.
    assert_eq!(times[..3], WRITTEN.map(|second| (second, None::<i64>))[..]);
    let (second, millis) = times[3];
    let millis = millis.expect("a record written after the step holds its time");
    assert_eq!(millis.div_euclid(1000), second);

    // A second open has nothing left to do.
    let before = everything(&path);
    {
        let db = Database::new(&path).unwrap();
        assert_eq!(
            read(&db, json!({"ShardIteratorType": "TRIM_HORIZON"})),
            ["r0", "r1", "r2", "r3"]
        );
    }
    assert_eq!(everything(&path), before);
}

#[test]
fn a_new_file_has_the_index_and_the_column_from_the_start() {
    let (_dir, path) = temp_path();
    drop(Database::new(&path).unwrap());
    assert_eq!(recorded(&path), SCHEMA_VERSION.to_string());
    assert_eq!(index_and_column(&path), (true, true));
}

#[cfg(unix)]
fn set_mode(path: &str, mode: u32) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

/// A missing index changes no answer, only how fast it comes, so a read-only
/// file before the step opens as it is and reads its records.
#[cfg(unix)]
#[test]
fn a_read_only_file_before_the_step_opens_as_it_is_and_reads_its_records() {
    let (_dir, path) = temp_path();
    file_before_the_step(&path);
    set_mode(&path, 0o444);
    let bytes = std::fs::read(&path).unwrap();

    {
        let db = Database::new(&path).unwrap();
        assert_records(&db);
    }
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
    assert_eq!(recorded(&path), BEFORE.to_string());
    assert_eq!(index_and_column(&path), (false, false));

    // Once writable, the next open takes the step.
    set_mode(&path, 0o644);
    for suffix in ["-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{path}{suffix}"));
    }
    drop(Database::new(&path).unwrap());
    assert_eq!(recorded(&path), SCHEMA_VERSION.to_string());
    assert_eq!(index_and_column(&path), (true, true));
}
