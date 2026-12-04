//! How a table's streams are kept in the database file: the record of every
//! stream a table has had, what a file from a release before that record
//! existed opens as, what is left when a change to a stream fails part way,
//! and what a second process on the same file can change underneath.
//!
//! Each stream has a row in `_dynoxide::streams`, which the open that brings a
//! file to schema version 14 creates and fills from `_tables`. A stream's
//! records are the rows of `_stream_records` for its table name with a
//! sequence number after its start and, once it has ended, up to its end.

use dynoxide::storage::Storage;
use dynoxide::storage_backend::ManualClock;
use dynoxide::storage_backend::sql_builders::SCHEMA_VERSION;
use dynoxide::{Database, DynoxideError};
use serde_json::{Value, json};

const STREAMS_TABLE: &str = "\"_dynoxide::streams\"";

fn create(db: &Database, table: &str, view_type: Option<&str>) {
    let mut request = json!({
        "TableName": table,
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST",
        "Tags": [{"Key": "team", "Value": "a"}]
    });
    if let Some(view_type) = view_type {
        request["StreamSpecification"] =
            json!({"StreamEnabled": true, "StreamViewType": view_type});
    }
    db.create_table(serde_json::from_value(request).unwrap())
        .unwrap();
}

fn delete_table(db: &Database, table: &str) {
    db.delete_table(serde_json::from_value(json!({"TableName": table})).unwrap())
        .unwrap();
}

fn put(db: &Database, table: &str, pk: &str) {
    let request = json!({"TableName": table, "Item": {"pk": {"S": pk}}});
    db.put_item(serde_json::from_value(request).unwrap())
        .unwrap();
}

fn delete_item(db: &Database, table: &str, pk: &str) {
    let request = json!({"TableName": table, "Key": {"pk": {"S": pk}}});
    db.delete_item(serde_json::from_value(request).unwrap())
        .unwrap();
}

fn set_stream(db: &Database, table: &str, view_type: Option<&str>) -> Result<Value, DynoxideError> {
    let specification = match view_type {
        Some(view_type) => json!({"StreamEnabled": true, "StreamViewType": view_type}),
        None => json!({"StreamEnabled": false}),
    };
    let request = json!({"TableName": table, "StreamSpecification": specification});
    db.update_table(serde_json::from_value(request).unwrap())
        .map(|answer| serde_json::to_value(answer).unwrap()["TableDescription"].clone())
}

fn enable(db: &Database, table: &str, view_type: &str) -> String {
    set_stream(db, table, Some(view_type)).unwrap()["LatestStreamArn"]
        .as_str()
        .unwrap()
        .to_string()
}

/// What ListStreams returns for one table: each stream's ARN, newest first.
fn stream_arns(db: &Database, table: &str) -> Vec<String> {
    let request = json!({"TableName": table});
    db.list_streams(serde_json::from_value(request).unwrap())
        .unwrap()
        .streams
        .into_iter()
        .map(|stream| stream.stream_arn)
        .collect()
}

fn describe(db: &Database, arn: &str) -> Value {
    let request = json!({"StreamArn": arn});
    let answer = db
        .describe_stream(serde_json::from_value(request).unwrap())
        .unwrap();
    serde_json::to_value(answer).unwrap()["StreamDescription"].clone()
}

/// A stream's status, view type and its shard's range.
fn state(db: &Database, arn: &str) -> (String, String, Value) {
    let description = describe(db, arn);
    (
        description["StreamStatus"].as_str().unwrap().to_string(),
        description["StreamViewType"].as_str().unwrap().to_string(),
        description["Shards"][0]["SequenceNumberRange"].clone(),
    )
}

/// Every record a stream returns from TRIM_HORIZON through `shard_id`, or
/// through its described shard, as (key, sequence number), and whether the
/// read ended.
fn read_records(db: &Database, arn: &str, shard_id: Option<&str>) -> (Vec<(String, String)>, bool) {
    let described = describe(db, arn)["Shards"][0]["ShardId"].clone();
    let shard_id = shard_id.map_or(described, |id| json!(id));
    let request =
        json!({"StreamArn": arn, "ShardId": shard_id, "ShardIteratorType": "TRIM_HORIZON"});
    let mut iterator = db
        .get_shard_iterator(serde_json::from_value(request).unwrap())
        .unwrap()
        .shard_iterator
        .unwrap();
    let mut records = Vec::new();
    loop {
        let request = json!({"ShardIterator": iterator});
        let page = db
            .get_records(serde_json::from_value(request).unwrap())
            .unwrap();
        let empty = page.records.is_empty();
        for record in page.records {
            let key = serde_json::to_value(&record.dynamodb.keys).unwrap();
            records.push((
                key["pk"]["S"].as_str().unwrap().to_string(),
                record.dynamodb.sequence_number,
            ));
        }
        match page.next_shard_iterator {
            None => return (records, true),
            Some(_) if empty => return (records, false),
            Some(next) => iterator = next,
        }
    }
}

fn read_through(db: &Database, arn: &str, shard_id: Option<&str>) -> (Vec<String>, bool) {
    let (records, ended) = read_records(db, arn, shard_id);
    (records.into_iter().map(|(key, _)| key).collect(), ended)
}

fn read(db: &Database, arn: &str) -> (Vec<String>, bool) {
    read_through(db, arn, None)
}

fn keys(keys: &[&str]) -> Vec<String> {
    keys.iter().map(|key| key.to_string()).collect()
}

fn tags(db: &Database, arn: &str) -> Value {
    let request = json!({"ResourceArn": arn});
    let answer = db
        .list_tags_of_resource(serde_json::from_value(request).unwrap())
        .unwrap();
    serde_json::to_value(answer).unwrap()["Tags"].clone()
}

fn tag(db: &Database, arn: &str, key: &str) -> Result<(), DynoxideError> {
    let request = json!({"ResourceArn": arn, "Tags": [{"Key": key, "Value": "v"}]});
    db.tag_resource(serde_json::from_value(request).unwrap())
        .map(|_| ())
}

fn sql(path: &str, statements: &str) {
    rusqlite::Connection::open(path)
        .unwrap()
        .execute_batch(statements)
        .unwrap();
}

fn count(path: &str, query: &str) -> i64 {
    rusqlite::Connection::open(path)
        .unwrap()
        .query_row(query, [], |row| row.get(0))
        .unwrap()
}

fn history_exists(path: &str) -> bool {
    count(
        path,
        "SELECT count(*) FROM sqlite_master WHERE name = '_dynoxide::streams'",
    ) == 1
}

fn recorded(path: &str) -> String {
    rusqlite::Connection::open(path)
        .unwrap()
        .query_row(
            "SELECT value FROM _config WHERE key = 'schema_version'",
            [],
            |row| row.get(0),
        )
        .unwrap()
}

/// `(stream_enabled, stream_label)` as `_tables` holds them.
fn table_row(path: &str, table: &str) -> (i64, Option<String>) {
    rusqlite::Connection::open(path)
        .unwrap()
        .query_row(
            "SELECT stream_enabled, stream_label FROM _tables WHERE table_name = ?1",
            [table],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap()
}

/// One stream's row: label, view type, start, end and tags.
type HistoryRow = (String, String, i64, Option<i64>, Option<String>);

/// Each stream row of a table name, oldest first.
fn history_rows(path: &str, table: &str) -> Vec<HistoryRow> {
    let conn = rusqlite::Connection::open(path).unwrap();
    let mut statement = conn
        .prepare(&format!(
            "SELECT label, view_type, starts_after, ends_at, tags FROM {STREAMS_TABLE} \
             WHERE table_name = ?1 ORDER BY id"
        ))
        .unwrap();
    statement
        .query_map([table], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
            ))
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// Every stored stream record, every column, in the order stored.
fn record_rows(path: &str) -> Vec<Vec<rusqlite::types::Value>> {
    let conn = rusqlite::Connection::open(path).unwrap();
    let mut statement = conn
        .prepare("SELECT * FROM _stream_records ORDER BY id")
        .unwrap();
    let width = statement.column_count();
    statement
        .query_map([], |row| (0..width).map(|i| row.get(i)).collect())
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// Make the file at `path` look as a release before Dynoxide 1.9.0 left it,
/// once `changes` have been made to it: no record of a table's streams but
/// what `_tables` holds, at schema version 13.
fn as_a_file_from_before_stream_history(path: &str, changes: &str) {
    sql(
        path,
        &format!(
            "{changes}
             DROP TABLE IF EXISTS {STREAMS_TABLE};
             UPDATE _config SET value = '13' WHERE key = 'schema_version';"
        ),
    );
    assert!(!history_exists(path));
}

fn temp_path(dir: &tempfile::TempDir) -> String {
    dir.path().join("streams.db").to_str().unwrap().to_string()
}

/// Make the statement that matches `event` fail, as a full disk or a lost
/// lock would at that step.
fn fail_on(path: &str, name: &str, event: &str) {
    sql(
        path,
        &format!(
            "CREATE TRIGGER {name} BEFORE {event} BEGIN SELECT RAISE(ABORT, 'stopped here'); END"
        ),
    );
}

fn assert_stopped<T: std::fmt::Debug>(result: Result<T, DynoxideError>) {
    let error = result.unwrap_err();
    assert!(error.to_string().contains("stopped here"), "{error}");
}

/// Every record a table name holds belongs to exactly one of its streams: in
/// the file, where each record's sequence number falls in one stream's range,
/// and through the API, where reading every stream the name has had through
/// its described shard returns each record stored under that shard once.
fn assert_every_record_in_one_stream(db: &Database, path: &str, table: &str, step: &str) {
    let stored_shard = count(
        path,
        &format!(
            "SELECT count(*) FROM _stream_records WHERE table_name = '{table}' \
             AND shard_id = 'shardId-00000001-{table}'"
        ),
    );
    let owners: Vec<(String, i64)> = {
        let conn = rusqlite::Connection::open(path).unwrap();
        let mut statement = conn
            .prepare(&format!(
                "SELECT r.sequence_number, \
                 (SELECT count(*) FROM {STREAMS_TABLE} s WHERE s.table_name = r.table_name \
                  AND CAST(r.sequence_number AS INTEGER) > s.starts_after \
                  AND (s.ends_at IS NULL OR CAST(r.sequence_number AS INTEGER) <= s.ends_at)) \
                 FROM _stream_records r WHERE r.table_name = ?1"
            ))
            .unwrap();
        statement
            .query_map([table], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    };
    for (number, streams) in &owners {
        assert_eq!(
            *streams, 1,
            "after {step}: record {number} is in {streams} streams"
        );
    }
    let mut read: Vec<String> = stream_arns(db, table)
        .iter()
        .flat_map(|arn| read_records(db, arn, None).0)
        .map(|(_, number)| number)
        .collect();
    read.sort();
    let unique = read.len();
    read.dedup();
    assert_eq!(read.len(), unique, "after {step}: a record was read twice");
    assert_eq!(read.len() as i64, stored_shard, "after {step}: {read:?}");
}

// ------------------------------------------------------------------
// Sequence numbers and labels under a clock that stands still
// ------------------------------------------------------------------

#[test]
fn a_shards_range_and_its_records_never_share_a_number_when_the_clock_stands_still() {
    // Every label and every sequence number floor comes from the clock, so
    // with it stopped they all fall on one instant.
    let clock = ManualClock::new(1_700_000_000);
    let db = Database::memory_with_clock(clock.arc()).unwrap();
    create(&db, "Evt", Some("KEYS_ONLY"));
    let first = stream_arns(&db, "Evt").remove(0);
    assert!(first.ends_with("/stream/1700000000.000000000"), "{first}");

    // A table's first stream starts after every number it could be given.
    assert_eq!(
        state(&db, &first).2,
        json!({"StartingSequenceNumber": "100000000000000000000"})
    );
    put(&db, "Evt", "a");
    assert_eq!(read(&db, &first).0, ["a"]);

    // Disabled, it ends at its last record.
    set_stream(&db, "Evt", None).unwrap();
    assert_eq!(
        state(&db, &first).2,
        json!({
            "StartingSequenceNumber": "100000000000000000000",
            "EndingSequenceNumber": "100001700000000000000"
        })
    );

    // A stream enabled in the same instant takes the next label, so the two
    // have an ARN each, and starts where the first ended.
    let second = enable(&db, "Evt", "KEYS_ONLY");
    assert!(second.ends_with("/stream/1700000000.000000001"), "{second}");
    assert_eq!(stream_arns(&db, "Evt"), [second.clone(), first.clone()]);
    assert_eq!(
        state(&db, &second).2,
        json!({"StartingSequenceNumber": "100001700000000000000"})
    );
    put(&db, "Evt", "b");
    assert_eq!(read(&db, &second), (keys(&["b"]), false));
    assert_eq!(read(&db, &first), (keys(&["a"]), true));

    // A stream disabled before it took a record is closed and empty: it
    // ends where it started.
    set_stream(&db, "Evt", None).unwrap();
    let third = enable(&db, "Evt", "KEYS_ONLY");
    assert!(third.ends_with("/stream/1700000000.000000002"), "{third}");
    set_stream(&db, "Evt", None).unwrap();
    assert_eq!(
        state(&db, &third).2,
        json!({
            "StartingSequenceNumber": "100001700000000000001",
            "EndingSequenceNumber": "100001700000000000001"
        })
    );
    assert_eq!(read(&db, &third), (Vec::<String>::new(), true));
    assert_eq!(read(&db, &second), (keys(&["b"]), true));
}

#[test]
fn a_table_created_again_in_the_same_instant_gets_a_label_of_its_own() {
    let clock = ManualClock::new(1_700_000_000);
    let db = Database::memory_with_clock(clock.arc()).unwrap();
    create(&db, "Evt", Some("KEYS_ONLY"));
    put(&db, "Evt", "a");
    let first = stream_arns(&db, "Evt").remove(0);
    delete_table(&db, "Evt");
    create(&db, "Evt", Some("NEW_IMAGE"));
    let again = stream_arns(&db, "Evt").remove(0);

    assert!(first.ends_with("/stream/1700000000.000000000"), "{first}");
    assert!(again.ends_with("/stream/1700000000.000000001"), "{again}");
    assert_eq!(stream_arns(&db, "Evt"), [again.clone(), first.clone()]);
    assert_eq!(state(&db, &first).0, "DISABLED");
    assert_eq!(state(&db, &again).0, "ENABLED");
    put(&db, "Evt", "b");
    assert_eq!(read(&db, &again), (keys(&["b"]), false));
    assert_eq!(read(&db, &first), (keys(&["a"]), true));
}

#[test]
fn a_record_written_after_the_clock_goes_back_still_falls_in_its_stream() {
    let clock = ManualClock::new(1_700_000_000);
    let db = Database::memory_with_clock(clock.arc()).unwrap();
    create(&db, "Evt", Some("KEYS_ONLY"));
    let arn = stream_arns(&db, "Evt").remove(0);
    clock.set(1_600_000_000);

    put(&db, "Evt", "a");
    put(&db, "Evt", "b");
    assert_eq!(read(&db, &arn), (keys(&["a", "b"]), false));

    // The stream enabled next starts after the one before it ended whatever
    // the clock says, and its records are numbered after that.
    set_stream(&db, "Evt", None).unwrap();
    let first_end = state(&db, &arn).2["EndingSequenceNumber"].clone();
    clock.set(1_500_000_000);
    let second = enable(&db, "Evt", "KEYS_ONLY");
    assert_eq!(
        state(&db, &second).2,
        json!({"StartingSequenceNumber": first_end})
    );
    put(&db, "Evt", "c");
    assert_eq!(read(&db, &second), (keys(&["c"]), false));
    assert_eq!(read(&db, &arn), (keys(&["a", "b"]), true));
}

// ------------------------------------------------------------------
// The stream history in the file
// ------------------------------------------------------------------

#[test]
fn a_new_file_has_the_stream_history_and_is_at_the_current_schema_version() {
    let dir = tempfile::tempdir().unwrap();
    let path = temp_path(&dir);
    drop(Database::new(&path).unwrap());
    assert!(history_exists(&path));
    assert_eq!(recorded(&path), SCHEMA_VERSION.to_string());
}

#[test]
fn a_table_has_a_row_for_each_stream_it_has_had_and_never_two_open() {
    let dir = tempfile::tempdir().unwrap();
    let path = temp_path(&dir);
    let db = Database::new(&path).unwrap();

    // A table created without a stream has none; enabling one adds a row.
    create(&db, "Evt", None);
    assert_eq!(history_rows(&path, "Evt"), Vec::new());
    enable(&db, "Evt", "NEW_IMAGE");
    put(&db, "Evt", "a");
    let rows = history_rows(&path, "Evt");
    assert_eq!(rows.len(), 1);
    assert_eq!(
        (rows[0].1.as_str(), rows[0].2, rows[0].3),
        ("NEW_IMAGE", 0, None)
    );

    // Disabling ends the row at the last record; enabling again adds a row
    // that starts there, and a record written now belongs to it only.
    set_stream(&db, "Evt", None).unwrap();
    let rows = history_rows(&path, "Evt");
    let end = rows[0].3.unwrap();
    assert!(end > 0);
    enable(&db, "Evt", "KEYS_ONLY");
    put(&db, "Evt", "b");
    let rows = history_rows(&path, "Evt");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].3, Some(end));
    assert_eq!(
        (rows[1].1.as_str(), rows[1].2, rows[1].3),
        ("KEYS_ONLY", end, None)
    );
    assert_every_record_in_one_stream(&db, &path, "Evt", "enable again");

    // The file itself refuses a second open stream for a table.
    let refused = rusqlite::Connection::open(&path).unwrap().execute(
        &format!(
            "INSERT INTO {STREAMS_TABLE} (table_name, label, view_type, key_schema, \
             starts_after, created_at) VALUES ('Evt', 'another', 'KEYS_ONLY', '[]', 0, 0)"
        ),
        [],
    );
    assert!(refused.is_err(), "{refused:?}");
    // And a label a table name has already had.
    let refused = rusqlite::Connection::open(&path).unwrap().execute(
        &format!(
            "INSERT INTO {STREAMS_TABLE} (table_name, label, view_type, key_schema, \
             starts_after, ends_at, created_at) VALUES ('Evt', ?1, 'KEYS_ONLY', '[]', 0, 0, 0)"
        ),
        [&rows[0].0],
    );
    assert!(refused.is_err(), "{refused:?}");
    assert_eq!(history_rows(&path, "Evt"), rows);
}

#[test]
fn deleting_a_table_ends_its_stream_and_keeps_every_row() {
    let dir = tempfile::tempdir().unwrap();
    let path = temp_path(&dir);
    let db = Database::new(&path).unwrap();
    create(&db, "Evt", Some("NEW_IMAGE"));
    create(&db, "Other", Some("NEW_IMAGE"));
    put(&db, "Evt", "a");
    set_stream(&db, "Evt", None).unwrap();
    enable(&db, "Evt", "KEYS_ONLY");
    put(&db, "Evt", "b");
    let last = count(
        &path,
        "SELECT MAX(CAST(sequence_number AS INTEGER)) FROM _stream_records \
         WHERE table_name = 'Evt'",
    );

    delete_table(&db, "Evt");
    let rows = history_rows(&path, "Evt");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[1].3, Some(last));
    assert_eq!(history_rows(&path, "Other")[0].3, None);
    assert_every_record_in_one_stream(&db, &path, "Evt", "the delete");

    // Created again, the table starts a new stream after the deleted
    // table's last record.
    create(&db, "Evt", Some("NEW_IMAGE"));
    let rows = history_rows(&path, "Evt");
    assert_eq!(rows.len(), 3);
    assert_eq!((rows[2].2, rows[2].3), (last, None));

    // A table whose stream was already disabled leaves the history as it was
    // when it is deleted.
    set_stream(&db, "Evt", None).unwrap();
    let before = history_rows(&path, "Evt");
    delete_table(&db, "Evt");
    assert_eq!(history_rows(&path, "Evt"), before);
}

/// A long run of every change a stream can go through, with the records
/// counted after each: every record belongs to exactly one stream, and
/// reading every stream returns each record once.
#[test]
fn every_record_belongs_to_one_stream_after_every_change() {
    let dir = tempfile::tempdir().unwrap();
    let path = temp_path(&dir);
    let db = Database::new(&path).unwrap();
    let check = |step: &str| assert_every_record_in_one_stream(&db, &path, "Evt", step);

    create(&db, "Evt", Some("NEW_AND_OLD_IMAGES"));
    check("create");
    put(&db, "Evt", "a");
    put(&db, "Evt", "b");
    check("two writes");
    set_stream(&db, "Evt", None).unwrap();
    check("disable");
    put(&db, "Evt", "unstreamed");
    check("a write with no stream");
    enable(&db, "Evt", "NEW_IMAGE");
    check("enable");
    put(&db, "Evt", "a");
    delete_item(&db, "Evt", "b");
    check("a write and a delete");
    set_stream(&db, "Evt", None).unwrap();
    enable(&db, "Evt", "KEYS_ONLY");
    check("disable and enable with no writes");
    set_stream(&db, "Evt", None).unwrap();
    check("disable an empty stream");
    enable(&db, "Evt", "OLD_IMAGE");
    put(&db, "Evt", "c");
    check("enable and write");
    delete_table(&db, "Evt");
    check("delete the table");
    create(&db, "Evt", Some("NEW_IMAGE"));
    check("create it again");
    put(&db, "Evt", "d");
    set_stream(&db, "Evt", None).unwrap();
    enable(&db, "Evt", "KEYS_ONLY");
    put(&db, "Evt", "e");
    check("write, disable, enable, write");
    delete_table(&db, "Evt");
    create(&db, "Evt", None);
    check("delete and create without a stream");
    enable(&db, "Evt", "NEW_IMAGE");
    put(&db, "Evt", "f");
    check("enable on the new table and write");
    drop(db);

    let db = Database::new(&path).unwrap();
    assert_every_record_in_one_stream(&db, &path, "Evt", "reopening");
    assert_eq!(stream_arns(&db, "Evt").len(), 7);
    let total = count(
        &path,
        "SELECT count(*) FROM _stream_records WHERE table_name = 'Evt'",
    );
    assert_eq!(total, 8);
}

// ------------------------------------------------------------------
// A file from a release before the stream history
// ------------------------------------------------------------------

/// Write the file such a release leaves: no stream history, a table with an
/// enabled stream, three records and a tag, a table whose stream was
/// disabled with its label still in `_tables`, a table with no stream, a user
/// table called `_streams`, and a record under the shard ID an import before
/// 1.5.0 used. Returns the ARNs of the first two tables' streams.
fn write_file_from_before_stream_history(path: &str) -> (String, String) {
    let db = Database::new(path).unwrap();
    create(&db, "Live", Some("NEW_IMAGE"));
    put(&db, "Live", "k0");
    put(&db, "Live", "k1");
    put(&db, "Live", "k2");
    create(&db, "Off", Some("KEYS_ONLY"));
    put(&db, "Off", "x0");
    let live = stream_arns(&db, "Live").remove(0);
    let off = stream_arns(&db, "Off").remove(0);
    create(&db, "Plain", None);
    create(&db, "_streams", None);
    put(&db, "_streams", "mine");
    drop(db);
    as_a_file_from_before_stream_history(
        path,
        "UPDATE _tables SET stream_enabled = 0 WHERE table_name = 'Off';
         INSERT INTO _stream_records (table_name, event_name, keys_json, sequence_number,
             shard_id, created_at, event_id)
         VALUES ('Live', 'INSERT', '{\"pk\":{\"S\":\"imported\"}}', '5',
             'shardId-Live-000000', 0, '5');",
    );
    (live, off)
}

/// The answers such a file gives once it is open.
fn assert_file_from_before_stream_history_reads(db: &Database, live: &str, off: &str) {
    assert_eq!(stream_arns(db, "Live"), [live]);
    assert_eq!(stream_arns(db, "Off"), [off]);
    assert_eq!(stream_arns(db, "Plain"), Vec::<String>::new());
    assert_eq!(stream_arns(db, "_streams"), Vec::<String>::new());

    // The enabled stream owns every record stored before, under both shard
    // IDs, and starts after 0.
    let (status, view_type, range) = state(db, live);
    assert_eq!(
        (status.as_str(), view_type.as_str()),
        ("ENABLED", "NEW_IMAGE")
    );
    assert_eq!(
        range,
        json!({"StartingSequenceNumber": "100000000000000000000"})
    );
    assert_eq!(read(db, live), (keys(&["k0", "k1", "k2"]), false));
    assert_eq!(
        read_through(db, live, Some("shardId-Live-000000")),
        (keys(&["imported"]), false)
    );
    assert_eq!(tags(db, live), json!([]));
    let table_arn = live.split_once("/stream/").unwrap().0;
    assert_eq!(tags(db, table_arn), json!([{"Key": "team", "Value": "a"}]));

    // The stream that release disabled, which it then answered as missing,
    // is a disabled stream under the label `_tables` kept: listed, described
    // as closed at its last record, and read to its end.
    let (status, view_type, range) = state(db, off);
    assert_eq!(
        (status.as_str(), view_type.as_str()),
        ("DISABLED", "KEYS_ONLY")
    );
    assert!(range["EndingSequenceNumber"].as_str() > range["StartingSequenceNumber"].as_str());
    assert_eq!(read(db, off), (keys(&["x0"]), true));
    let described = db
        .describe_table(serde_json::from_value(json!({"TableName": "Off"})).unwrap())
        .unwrap()
        .table;
    assert_eq!(described.latest_stream_arn.as_deref(), Some(off));
    assert!(described.stream_specification.is_none());

    // The user table named like the history table is a table like any other.
    let item = db
        .get_item(
            serde_json::from_value(json!({"TableName": "_streams", "Key": {"pk": {"S": "mine"}}}))
                .unwrap(),
        )
        .unwrap();
    assert!(item.item.is_some());
}

#[test]
fn a_file_from_before_the_stream_history_opens_with_each_streams_row() {
    let dir = tempfile::tempdir().unwrap();
    let path = temp_path(&dir);
    let (live, off) = write_file_from_before_stream_history(&path);
    let records = record_rows(&path);

    let db = Database::new(&path).unwrap();
    assert_eq!(recorded(&path), SCHEMA_VERSION.to_string());
    let live_rows = history_rows(&path, "Live");
    let off_rows = history_rows(&path, "Off");
    assert_eq!(live_rows.len(), 1);
    assert_eq!(off_rows.len(), 1);
    assert_eq!(
        (live_rows[0].1.as_str(), live_rows[0].2, live_rows[0].3),
        ("NEW_IMAGE", 0, None)
    );
    let off_last = count(
        &path,
        "SELECT MAX(CAST(sequence_number AS INTEGER)) FROM _stream_records \
         WHERE table_name = 'Off'",
    );
    assert_eq!(
        (off_rows[0].1.as_str(), off_rows[0].2, off_rows[0].3),
        ("KEYS_ONLY", 0, Some(off_last))
    );
    assert_eq!(history_rows(&path, "Plain"), Vec::new());
    assert_eq!(history_rows(&path, "_streams"), Vec::new());
    assert_file_from_before_stream_history_reads(&db, &live, &off);
    for table in ["Live", "Off"] {
        assert_every_record_in_one_stream(&db, &path, table, "the open");
    }
    assert_eq!(record_rows(&path), records);
    drop(db);

    // Opening it again changes nothing.
    let history = count(&path, &format!("SELECT count(*) FROM {STREAMS_TABLE}"));
    let db = Database::new(&path).unwrap();
    assert_eq!(
        count(&path, &format!("SELECT count(*) FROM {STREAMS_TABLE}")),
        history
    );
    assert_eq!(history_rows(&path, "Live"), live_rows);
    assert_eq!(history_rows(&path, "Off"), off_rows);
    assert_eq!(record_rows(&path), records);
    assert_file_from_before_stream_history_reads(&db, &live, &off);

    // From here the file is used as any other: the stream takes a tag, is
    // disabled with what it held, and the one enabled after it starts empty.
    tag(&db, &live, "kept").unwrap();
    put(&db, "Live", "k3");
    set_stream(&db, "Live", None).unwrap();
    assert_eq!(read(&db, &live), (keys(&["k0", "k1", "k2", "k3"]), true));
    let second = enable(&db, "Live", "KEYS_ONLY");
    put(&db, "Live", "k4");
    assert_eq!(stream_arns(&db, "Live"), [second.clone(), live.clone()]);
    assert_eq!(read(&db, &second), (keys(&["k4"]), false));
    assert_eq!(tags(&db, &live), json!([{"Key": "kept", "Value": "v"}]));
    assert_eq!(tags(&db, &second), json!([]));
    // The import's ShardId names no stream, so it is read through either
    // stream's ARN, each holding the read to its own records: the earlier
    // stream keeps the imported record, and the current one has none.
    assert_eq!(
        read_through(&db, &second, Some("shardId-Live-000000")),
        (Vec::<String>::new(), false)
    );
    assert_eq!(
        read_through(&db, &live, Some("shardId-Live-000000")),
        (keys(&["imported"]), true)
    );
}

/// A release that stored no stream label leaves an enabled stream with none.
/// Its ARN ends `/stream/`, which it keeps once it is disabled.
#[test]
fn a_stream_with_no_stored_label_is_recorded_under_the_empty_one() {
    let dir = tempfile::tempdir().unwrap();
    let path = temp_path(&dir);
    {
        let db = Database::new(&path).unwrap();
        create(&db, "Evt", Some("NEW_IMAGE"));
        put(&db, "Evt", "a");
    }
    as_a_file_from_before_stream_history(
        &path,
        "UPDATE _tables SET stream_label = NULL WHERE table_name = 'Evt';",
    );

    let db = Database::new(&path).unwrap();
    assert_eq!(history_rows(&path, "Evt")[0].0, "");
    let arn = stream_arns(&db, "Evt").remove(0);
    assert!(arn.ends_with(":table/Evt/stream/"), "{arn}");
    let shard_id = describe(&db, &arn)["Shards"][0]["ShardId"].clone();
    assert_eq!(read(&db, &arn), (keys(&["a"]), false));

    let updated = set_stream(&db, "Evt", None).unwrap();
    assert_eq!(updated["LatestStreamArn"], arn.as_str());
    assert_eq!(state(&db, &arn).0, "DISABLED");
    assert_eq!(describe(&db, &arn)["Shards"][0]["ShardId"], shard_id);
    assert_eq!(read(&db, &arn), (keys(&["a"]), true));

    let second = enable(&db, "Evt", "KEYS_ONLY");
    put(&db, "Evt", "b");
    assert_eq!(stream_arns(&db, "Evt"), [second.clone(), arn.clone()]);
    assert_eq!(read(&db, &arn), (keys(&["a"]), true));
    assert_eq!(read(&db, &second), (keys(&["b"]), false));
}

/// An unreleased build between 1.8.1 and this one kept a table of the same
/// name in another shape, created on open with no step of its own. The step
/// to schema version 14 replaces it and records each stream from `_tables`.
#[test]
fn a_stream_table_in_another_shape_is_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let path = temp_path(&dir);
    let arn = {
        let db = Database::new(&path).unwrap();
        create(&db, "Evt", Some("NEW_IMAGE"));
        put(&db, "Evt", "a");
        stream_arns(&db, "Evt").remove(0)
    };
    as_a_file_from_before_stream_history(&path, "");
    sql(
        &path,
        &format!(
            "CREATE TABLE {STREAMS_TABLE} (
                 id INTEGER PRIMARY KEY, table_name TEXT NOT NULL, table_id TEXT,
                 label TEXT NOT NULL, view_type TEXT NOT NULL,
                 starting_sequence_number INTEGER NOT NULL, ending_sequence_number INTEGER,
                 tags TEXT, UNIQUE (table_name, table_id, label));
             INSERT INTO {STREAMS_TABLE} (table_name, table_id, label, view_type,
                 starting_sequence_number) VALUES ('Evt', 'x', 'stale', 'KEYS_ONLY', 99);"
        ),
    );

    let db = Database::new(&path).unwrap();
    assert_eq!(recorded(&path), SCHEMA_VERSION.to_string());
    let rows = history_rows(&path, "Evt");
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(
        (rows[0].1.as_str(), rows[0].2, rows[0].3),
        ("NEW_IMAGE", 0, None)
    );
    assert_eq!(read(&db, &arn), (keys(&["a"]), false));
    assert_eq!(stream_arns(&db, "Evt"), [arn]);
}

/// A release before this one forgot a deleted table's stream, and its
/// records stayed in the file. A table created again under the name then
/// had one stream as far as `_tables` says, and the step records just that
/// one, which holds the deleted table's records as well as its own. That
/// is what the file holds, as it read before the upgrade; the records can't
/// be told apart.
#[test]
fn a_table_an_earlier_release_deleted_and_created_again_has_one_stream_with_every_record() {
    let dir = tempfile::tempdir().unwrap();
    let path = temp_path(&dir);
    {
        let db = Database::new(&path).unwrap();
        create(&db, "Evt", Some("NEW_IMAGE"));
        put(&db, "Evt", "old");
    }
    // What such a release leaves: the first table's records, and the new
    // table's row with its own label and a record of its own.
    as_a_file_from_before_stream_history(
        &path,
        "UPDATE _tables SET stream_label = '5000000000.000000000', table_id = 'again'
             WHERE table_name = 'Evt';",
    );
    {
        let db = Database::new(&path).unwrap();
        put(&db, "Evt", "new");
    }
    as_a_file_from_before_stream_history(&path, "");

    let db = Database::new(&path).unwrap();
    let arns = stream_arns(&db, "Evt");
    assert_eq!(arns.len(), 1);
    assert!(
        arns[0].ends_with("/stream/5000000000.000000000"),
        "{arns:?}"
    );
    assert_eq!(read(&db, &arns[0]), (keys(&["old", "new"]), false));
    assert_every_record_in_one_stream(&db, &path, "Evt", "the open");
}

#[cfg(unix)]
#[test]
fn a_read_only_file_from_before_the_stream_history_is_refused_only_when_it_has_a_stream() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let path = temp_path(&dir);
    write_file_from_before_stream_history(&path);
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o444)).unwrap();
    let before = std::fs::read(&path).unwrap();

    let message = match Database::new(&path) {
        Ok(_) => panic!("a read-only file with a stream to record opened"),
        Err(e) => e.to_string(),
    };
    assert!(message.contains("open it once"), "{message}");
    assert!(message.contains("schema version 14"), "{message}");
    assert_eq!(std::fs::read(&path).unwrap(), before);
    tidy_read_only(&path);
    assert!(!history_exists(&path));
    assert_eq!(recorded(&path), "13");

    // One with no stream anywhere opens as it is, and has none to list.
    let dir = tempfile::tempdir().unwrap();
    let path = temp_path(&dir);
    {
        let db = Database::new(&path).unwrap();
        create(&db, "Plain", None);
        put(&db, "Plain", "a");
    }
    as_a_file_from_before_stream_history(&path, "");
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o444)).unwrap();
    let before = std::fs::read(&path).unwrap();
    {
        let db = Database::new(&path).unwrap();
        assert_eq!(stream_arns(&db, "Plain"), Vec::<String>::new());
        let all = db
            .list_streams(serde_json::from_value(json!({})).unwrap())
            .unwrap();
        assert!(all.streams.is_empty());
        let request =
            json!({"StreamArn": "arn:aws:dynamodb:dynoxide:000000000000:table/Plain/stream/1"});
        assert!(matches!(
            db.describe_stream(serde_json::from_value(request).unwrap()),
            Err(DynoxideError::ResourceNotFoundException(_))
        ));

        // Its table has no stream to tag: TagResource answers as
        // ListTagsOfResource does, and UntagResource as it does for a
        // stream the table hasn't had.
        let arn = "arn:aws:dynamodb:dynoxide:000000000000:table/Plain/stream/1";
        let listed = db
            .list_tags_of_resource(serde_json::from_value(json!({"ResourceArn": arn})).unwrap())
            .unwrap_err();
        let tagged = tag(&db, arn, "k").unwrap_err();
        assert!(
            matches!(tagged, DynoxideError::ResourceNotFoundException(_)),
            "{tagged:?}"
        );
        assert_eq!(tagged.to_string(), listed.to_string());
        let request = json!({"ResourceArn": arn, "TagKeys": ["k"]});
        match db.untag_resource(serde_json::from_value(request).unwrap()) {
            Err(DynoxideError::ResourceNotFoundException(message)) => {
                assert_eq!(message, "Requested resource not found")
            }
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(std::fs::read(&path).unwrap(), before);
    tidy_read_only(&path);
    assert!(!history_exists(&path));
}

/// A stream that was disabled before the upgrade is a stream to record as
/// much as an enabled one, so a read-only file whose only stream is disabled
/// is refused too, rather than opened with that stream missing.
#[cfg(unix)]
#[test]
fn a_read_only_file_from_before_the_stream_history_whose_only_stream_is_disabled_is_refused() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let path = temp_path(&dir);
    {
        let db = Database::new(&path).unwrap();
        create(&db, "Off", Some("KEYS_ONLY"));
        put(&db, "Off", "x0");
        create(&db, "Plain", None);
    }
    as_a_file_from_before_stream_history(
        &path,
        "UPDATE _tables SET stream_enabled = 0 WHERE table_name = 'Off';",
    );
    assert_eq!(
        count(
            &path,
            "SELECT count(*) FROM _tables WHERE COALESCE(stream_enabled, 0) = 1"
        ),
        0
    );
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o444)).unwrap();
    let before = std::fs::read(&path).unwrap();

    let message = match Database::new(&path) {
        Ok(_) => panic!("a read-only file with a disabled stream to record opened"),
        Err(e) => e.to_string(),
    };
    assert!(message.contains("open it once"), "{message}");
    assert_eq!(std::fs::read(&path).unwrap(), before);
    tidy_read_only(&path);
    assert!(!history_exists(&path));

    // Opened writable, the stream is there, disabled, with its record.
    let db = Database::new(&path).unwrap();
    let arn = stream_arns(&db, "Off").remove(0);
    assert_eq!(state(&db, &arn).0, "DISABLED");
    assert_eq!(read(&db, &arn), (keys(&["x0"]), true));
}

#[cfg(unix)]
fn tidy_read_only(path: &str) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o644)).unwrap();
    for suffix in ["-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{path}{suffix}"));
    }
}

/// The step runs in one transaction with the version it records. Stopped
/// there, it leaves the file as it was, and the next open runs it again.
#[test]
fn a_step_to_the_stream_history_that_stops_part_way_leaves_the_file_as_it_was() {
    let dir = tempfile::tempdir().unwrap();
    let path = temp_path(&dir);
    let (live, off) = write_file_from_before_stream_history(&path);
    fail_on(
        &path,
        "stop_version",
        "INSERT ON _config WHEN NEW.key = 'schema_version' AND NEW.value = '14'",
    );
    let records = record_rows(&path);
    let tables = count(&path, "SELECT count(*) FROM _tables");

    assert_stopped(Database::new(&path).map(|_| ()));
    assert!(!history_exists(&path));
    assert_eq!(recorded(&path), "13");
    assert_eq!(record_rows(&path), records);
    assert_eq!(count(&path, "SELECT count(*) FROM _tables"), tables);

    sql(&path, "DROP TRIGGER stop_version");
    let db = Database::new(&path).unwrap();
    assert_eq!(recorded(&path), SCHEMA_VERSION.to_string());
    assert_file_from_before_stream_history_reads(&db, &live, &off);
}

#[test]
fn a_restored_snapshot_from_before_the_stream_history_describes_its_streams() {
    let dir = tempfile::tempdir().unwrap();
    let snapshot = temp_path(&dir);
    let (live, off) = write_file_from_before_stream_history(&snapshot);
    let before = std::fs::read(&snapshot).unwrap();

    let other = tempfile::tempdir().unwrap();
    let path = temp_path(&other);
    let db = Database::new(&path).unwrap();
    create(&db, "Live", Some("KEYS_ONLY"));
    put(&db, "Live", "replaced");
    db.restore_from(&snapshot).unwrap();

    assert_file_from_before_stream_history_reads(&db, &live, &off);
    assert_eq!(recorded(&path), SCHEMA_VERSION.to_string());
    assert_eq!(history_rows(&path, "Live").len(), 1);
    assert_eq!(std::fs::read(&snapshot).unwrap(), before);
}

// ------------------------------------------------------------------
// A second process on the same file
// ------------------------------------------------------------------

#[test]
fn a_stream_another_process_enabled_is_not_replaced_and_one_it_disabled_is_not_disabled_again() {
    let dir = tempfile::tempdir().unwrap();
    let path = temp_path(&dir);
    let here = Database::new(&path).unwrap();
    let there = Database::new(&path).unwrap();

    // This handle reads the table while it has no stream, and keeps what it
    // read. The other then enables one.
    create(&here, "Evt", None);
    here.describe_table(serde_json::from_value(json!({"TableName": "Evt"})).unwrap())
        .unwrap();
    set_stream(&there, "Evt", Some("KEYS_ONLY")).unwrap();
    let arn = stream_arns(&there, "Evt").remove(0);

    match set_stream(&here, "Evt", Some("NEW_IMAGE")) {
        Err(DynoxideError::ValidationException(message)) => {
            assert_eq!(
                message,
                "Table already has an enabled stream: TableName: Evt"
            )
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(stream_arns(&here, "Evt"), std::slice::from_ref(&arn));
    assert_eq!(state(&here, &arn).1, "KEYS_ONLY");

    // And the other way about: this handle last saw the stream enabled, and
    // the other disables it.
    set_stream(&there, "Evt", None).unwrap();
    match set_stream(&here, "Evt", None) {
        Err(DynoxideError::ValidationException(message)) => {
            assert_eq!(message, "Table has no stream to disable: TableName: Evt")
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(state(&here, &arn).0, "DISABLED");
    assert_eq!(history_rows(&path, "Evt").len(), 1);

    // A record the other writes after it enables a stream again falls in
    // that stream, though this handle still holds the table as it read it.
    put(&here, "Evt", "unstreamed");
    let second = enable(&there, "Evt", "NEW_IMAGE");
    put(&there, "Evt", "a");
    assert_eq!(read(&here, &second), (keys(&["a"]), false));
    assert_eq!(read(&here, &arn), (Vec::<String>::new(), true));
    assert_every_record_in_one_stream(&here, &path, "Evt", "the other process");
}

/// Each record a stream returns from TRIM_HORIZON, as its key, event name,
/// view type, and whether it carries a new and an old image.
fn record_images(db: &Database, arn: &str) -> Vec<(String, String, String, bool, bool)> {
    let shard_id = describe(db, arn)["Shards"][0]["ShardId"].clone();
    let request =
        json!({"StreamArn": arn, "ShardId": shard_id, "ShardIteratorType": "TRIM_HORIZON"});
    let iterator = db
        .get_shard_iterator(serde_json::from_value(request).unwrap())
        .unwrap()
        .shard_iterator
        .unwrap();
    let request = json!({"ShardIterator": iterator});
    db.get_records(serde_json::from_value(request).unwrap())
        .unwrap()
        .records
        .into_iter()
        .map(|record| {
            let keys = serde_json::to_value(&record.dynamodb.keys).unwrap();
            (
                keys["pk"]["S"].as_str().unwrap().to_string(),
                record.event_name,
                record.dynamodb.stream_view_type,
                record.dynamodb.new_image.is_some(),
                record.dynamodb.old_image.is_some(),
            )
        })
        .collect()
}

fn record(
    key: &str,
    event: &str,
    view_type: &str,
    new: bool,
    old: bool,
) -> (String, String, String, bool, bool) {
    (
        key.to_string(),
        event.to_string(),
        view_type.to_string(),
        new,
        old,
    )
}

fn stored_records(path: &str) -> i64 {
    count(path, "SELECT count(*) FROM _stream_records")
}

/// This handle reads the table while its stream has both images, and keeps
/// what it read. The other process disables the stream, then enables one
/// with keys only. Whether a write records, and what, is decided from the
/// stream the file has when the write is made.
#[test]
fn a_write_through_a_handle_that_missed_a_change_to_keys_only_records_keys_only() {
    let dir = tempfile::tempdir().unwrap();
    let path = temp_path(&dir);
    let here = Database::new(&path).unwrap();
    let there = Database::new(&path).unwrap();
    create(&here, "Evt", Some("NEW_AND_OLD_IMAGES"));
    put(&here, "Evt", "a");
    let first = stream_arns(&here, "Evt").remove(0);

    // With the stream disabled, a write records nothing.
    set_stream(&there, "Evt", None).unwrap();
    put(&here, "Evt", "unstreamed");
    assert_eq!(stored_records(&path), 1);

    let second = enable(&there, "Evt", "KEYS_ONLY");
    put(&here, "Evt", "b");
    delete_item(&here, "Evt", "a");
    assert_eq!(
        record_images(&there, &second),
        [
            record("b", "INSERT", "KEYS_ONLY", false, false),
            record("a", "REMOVE", "KEYS_ONLY", false, false),
        ]
    );
    assert_eq!(
        record_images(&there, &first),
        [record("a", "INSERT", "NEW_AND_OLD_IMAGES", true, false)]
    );
    assert_every_record_in_one_stream(&here, &path, "Evt", "the other process");
}

/// This handle reads the table while it has no stream. The other process
/// enables one, and the write made through this handle after that is
/// recorded in it.
#[test]
fn a_write_through_a_handle_that_missed_a_new_stream_is_recorded_in_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = temp_path(&dir);
    let here = Database::new(&path).unwrap();
    let there = Database::new(&path).unwrap();
    create(&here, "Evt", None);
    put(&here, "Evt", "a");

    let arn = enable(&there, "Evt", "NEW_IMAGE");
    put(&here, "Evt", "b");
    put(&here, "Evt", "a");
    assert_eq!(
        record_images(&there, &arn),
        [
            record("b", "INSERT", "NEW_IMAGE", true, false),
            record("a", "MODIFY", "NEW_IMAGE", true, false),
        ]
    );
    assert_every_record_in_one_stream(&here, &path, "Evt", "the other process");
}

/// Writes item "a" to `table` through `operation`, setting `v` to 1, or
/// deleting it for DeleteItem.
fn write_through(db: &Database, operation: &str, table: &str) {
    let item = json!({"pk": {"S": "a"}, "v": {"N": "1"}});
    let key = json!({"pk": {"S": "a"}});
    match operation {
        "PutItem" => {
            let request = json!({"TableName": table, "Item": item});
            db.put_item(serde_json::from_value(request).unwrap())
                .unwrap();
        }
        "UpdateItem" => {
            let request = json!({
                "TableName": table,
                "Key": key,
                "UpdateExpression": "SET v = :v",
                "ExpressionAttributeValues": {":v": {"N": "1"}}
            });
            db.update_item(serde_json::from_value(request).unwrap())
                .unwrap();
        }
        "DeleteItem" => {
            let request = json!({"TableName": table, "Key": key});
            db.delete_item(serde_json::from_value(request).unwrap())
                .unwrap();
        }
        "BatchWriteItem" => {
            let request = json!({"RequestItems": {table: [{"PutRequest": {"Item": item}}]}});
            db.batch_write_item(serde_json::from_value(request).unwrap())
                .unwrap();
        }
        "TransactWriteItems" => {
            let request = json!({"TransactItems": [{"Put": {"TableName": table, "Item": item}}]});
            db.transact_write_items(serde_json::from_value(request).unwrap())
                .unwrap();
        }
        "ExecuteStatement" => {
            let statement = format!("UPDATE \"{table}\" SET v = 1 WHERE pk = 'a'");
            let request = json!({"Statement": statement});
            db.execute_statement(serde_json::from_value(request).unwrap())
                .unwrap();
        }
        other => panic!("no write through {other}"),
    }
}

/// This handle reads each table while it has no stream. The other process
/// then enables one with both images, and a write through this handle over
/// the stored item is recorded with the item it replaced, whichever
/// operation makes it.
#[test]
fn every_kind_of_write_through_a_handle_that_missed_a_new_stream_records_the_item_it_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let path = temp_path(&dir);
    let here = Database::new(&path).unwrap();
    let there = Database::new(&path).unwrap();
    for (operation, event, new_image) in [
        ("PutItem", "MODIFY", true),
        ("UpdateItem", "MODIFY", true),
        ("DeleteItem", "REMOVE", false),
        ("BatchWriteItem", "MODIFY", true),
        ("TransactWriteItems", "MODIFY", true),
        ("ExecuteStatement", "MODIFY", true),
    ] {
        create(&here, operation, None);
        put(&here, operation, "a");
        let arn = enable(&there, operation, "NEW_AND_OLD_IMAGES");
        write_through(&here, operation, operation);
        assert_eq!(
            record_images(&there, &arn),
            [record("a", event, "NEW_AND_OLD_IMAGES", new_image, true)],
            "{operation}"
        );
    }
}

/// This handle reads a table, the other process changes that table's
/// stream, and this handle then reads a table it hadn't read before. The
/// next write to the first table is still recorded as its stream now is.
#[test]
fn a_handle_that_reads_another_table_after_missing_a_stream_change_still_sees_the_change() {
    let dir = tempfile::tempdir().unwrap();
    let path = temp_path(&dir);
    let here = Database::new(&path).unwrap();
    let there = Database::new(&path).unwrap();
    let get = |table: &str| {
        let request = json!({"TableName": table, "Key": {"pk": {"S": "a"}}});
        here.get_item(serde_json::from_value(request).unwrap())
            .unwrap();
    };
    create(&here, "Evt", Some("NEW_AND_OLD_IMAGES"));
    create(&there, "Other", None);
    put(&here, "Evt", "a");
    // This handle holds the table's details from before the change below.
    get("Evt");

    set_stream(&there, "Evt", None).unwrap();
    let second = enable(&there, "Evt", "KEYS_ONLY");
    get("Other");
    put(&here, "Evt", "a");
    assert_eq!(
        record_images(&there, &second),
        [record("a", "MODIFY", "KEYS_ONLY", false, false)]
    );
}

/// BatchWriteItem reads each table's details before it writes. Both tables'
/// streams changed after this handle read them, and each write is recorded
/// as its table's stream now is.
#[test]
fn a_batch_through_a_handle_that_missed_changes_to_two_streams_records_each_as_it_now_is() {
    let dir = tempfile::tempdir().unwrap();
    let path = temp_path(&dir);
    let here = Database::new(&path).unwrap();
    let there = Database::new(&path).unwrap();
    let mut arns = Vec::new();
    for table in ["One", "Two"] {
        create(&here, table, Some("NEW_AND_OLD_IMAGES"));
        put(&here, table, "a");
    }
    for table in ["One", "Two"] {
        set_stream(&there, table, None).unwrap();
        arns.push(enable(&there, table, "KEYS_ONLY"));
    }

    let request = json!({"RequestItems": {
        "One": [{"PutRequest": {"Item": {"pk": {"S": "a"}}}}],
        "Two": [{"PutRequest": {"Item": {"pk": {"S": "a"}}}}]
    }});
    here.batch_write_item(serde_json::from_value(request).unwrap())
        .unwrap();
    for (table, arn) in ["One", "Two"].into_iter().zip(&arns) {
        assert_eq!(
            record_images(&there, arn),
            [record("a", "MODIFY", "KEYS_ONLY", false, false)],
            "{table}"
        );
        assert_every_record_in_one_stream(&here, &path, table, "the batch");
    }
}

/// The TTL sweep keeps the table's details it read. A deletion it makes after
/// another process changed the stream is recorded as the stream now is.
#[test]
fn a_ttl_deletion_through_a_handle_that_missed_a_stream_change_records_as_the_stream_now_is() {
    let dir = tempfile::tempdir().unwrap();
    let path = temp_path(&dir);
    let here = Database::new(&path).unwrap();
    let there = Database::new(&path).unwrap();
    create(&here, "Evt", Some("NEW_AND_OLD_IMAGES"));
    let request = json!({
        "TableName": "Evt",
        "TimeToLiveSpecification": {"AttributeName": "ttl", "Enabled": true}
    });
    here.update_time_to_live(serde_json::from_value(request).unwrap())
        .unwrap();
    for key in ["gone", "gone too"] {
        let request = json!({"TableName": "Evt", "Item": {"pk": {"S": key}, "ttl": {"N": "1000"}}});
        here.put_item(serde_json::from_value(request).unwrap())
            .unwrap();
    }

    // Each expired item is deleted in a transaction of its own, the second
    // after the first has seen the change.
    set_stream(&there, "Evt", None).unwrap();
    let second = enable(&there, "Evt", "KEYS_ONLY");
    assert_eq!(here.sweep_ttl().unwrap(), 2);
    let mut removed = record_images(&there, &second);
    removed.sort();
    assert_eq!(
        removed,
        [
            record("gone", "REMOVE", "KEYS_ONLY", false, false),
            record("gone too", "REMOVE", "KEYS_ONLY", false, false),
        ]
    );
    assert_every_record_in_one_stream(&here, &path, "Evt", "the sweep");
}

/// An import that records stream records reads the stream the file has, as a
/// single write does.
#[test]
fn an_import_through_a_handle_that_missed_a_new_stream_is_recorded_in_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = temp_path(&dir);
    let here = Database::new(&path).unwrap();
    let there = Database::new(&path).unwrap();
    create(&here, "Evt", None);
    put(&here, "Evt", "a");

    let arn = enable(&there, "Evt", "KEYS_ONLY");
    let items = vec![
        dynoxide::item! { "pk" => "b" },
        dynoxide::item! { "pk" => "a" },
    ];
    let options = dynoxide::ImportOptions {
        record_streams: true,
        ..Default::default()
    };
    here.import_items("Evt", items, options).unwrap();
    assert_eq!(
        record_images(&there, &arn),
        [
            record("b", "INSERT", "KEYS_ONLY", false, false),
            record("a", "MODIFY", "KEYS_ONLY", false, false),
        ]
    );
    assert_every_record_in_one_stream(&here, &path, "Evt", "the import");
}

/// UpdateTable reads whether the table has a stream once before it takes the
/// write lock and again once it holds it. A trigger stands in for another
/// process that changes the stream between the two, writing both the history
/// and `_tables` as this build does: it fires on the table class change the
/// same request makes first.
#[test]
fn a_stream_that_changes_after_the_first_check_is_caught_by_the_one_under_the_write_lock() {
    let dir = tempfile::tempdir().unwrap();
    let path = temp_path(&dir);
    let db = Database::new(&path).unwrap();
    create(&db, "Evt", None);
    sql(
        &path,
        &format!(
            "CREATE TRIGGER enabled_meanwhile AFTER UPDATE OF table_class ON _tables BEGIN
                 INSERT INTO {STREAMS_TABLE} (table_name, label, view_type, key_schema,
                     starts_after, created_at)
                 VALUES (NEW.table_name, '7000000000.000000000', 'KEYS_ONLY', '[]', 0, 0);
                 UPDATE _tables SET stream_enabled = 1, stream_view_type = 'KEYS_ONLY',
                     stream_label = '7000000000.000000000' WHERE table_name = NEW.table_name;
             END"
        ),
    );
    let request = json!({
        "TableName": "Evt",
        "TableClass": "STANDARD_INFREQUENT_ACCESS",
        "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"}
    });
    match db.update_table(serde_json::from_value(request).unwrap()) {
        Err(DynoxideError::ValidationException(message)) => {
            assert_eq!(
                message,
                "Table already has an enabled stream: TableName: Evt"
            )
        }
        other => panic!("{other:?}"),
    }
    // The request changed nothing, the table class included.
    assert_eq!(table_row(&path, "Evt"), (0, None));
    assert_eq!(history_rows(&path, "Evt"), Vec::new());
    assert_eq!(
        count(
            &path,
            "SELECT count(*) FROM _tables WHERE table_name = 'Evt' \
             AND table_class = 'STANDARD_INFREQUENT_ACCESS'"
        ),
        0
    );

    // The same for a stream that is disabled meanwhile.
    sql(
        &path,
        &format!(
            "DROP TRIGGER enabled_meanwhile;
             CREATE TRIGGER disabled_meanwhile AFTER UPDATE OF table_class ON _tables BEGIN
                 UPDATE {STREAMS_TABLE} SET ends_at = starts_after
                     WHERE table_name = NEW.table_name AND ends_at IS NULL;
                 UPDATE _tables SET stream_enabled = 0 WHERE table_name = NEW.table_name;
             END"
        ),
    );
    enable(&db, "Evt", "NEW_IMAGE");
    let request = json!({
        "TableName": "Evt",
        "TableClass": "STANDARD_INFREQUENT_ACCESS",
        "StreamSpecification": {"StreamEnabled": false}
    });
    match db.update_table(serde_json::from_value(request).unwrap()) {
        Err(DynoxideError::ValidationException(message)) => {
            assert_eq!(message, "Table has no stream to disable: TableName: Evt")
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(table_row(&path, "Evt").0, 1);
    assert_eq!(history_rows(&path, "Evt")[0].3, None);
}

// ------------------------------------------------------------------
// A change that fails part way
// ------------------------------------------------------------------

#[test]
fn a_disable_that_fails_part_way_leaves_the_stream_enabled() {
    let dir = tempfile::tempdir().unwrap();
    let path = temp_path(&dir);
    let arn = {
        let db = Database::new(&path).unwrap();
        create(&db, "Evt", Some("NEW_IMAGE"));
        put(&db, "Evt", "a");
        stream_arns(&db, "Evt").remove(0)
    };
    // Disabling ends the stream's row and then switches the stream off in
    // `_tables`. Fail the second.
    fail_on(&path, "stop_off", "UPDATE OF stream_enabled ON _tables");
    let before = (table_row(&path, "Evt"), history_rows(&path, "Evt"));
    assert_eq!(before.0.0, 1);

    // Called on the store with no transaction around it, and then through
    // UpdateTable, which has one.
    assert_stopped(Storage::new(&path).unwrap().disable_stream("Evt"));
    assert_eq!(
        (table_row(&path, "Evt"), history_rows(&path, "Evt")),
        before
    );
    {
        let db = Database::new(&path).unwrap();
        assert_stopped(set_stream(&db, "Evt", None));
    }
    assert_eq!(
        (table_row(&path, "Evt"), history_rows(&path, "Evt")),
        before
    );

    let db = Database::new(&path).unwrap();
    assert_eq!(state(&db, &arn).0, "ENABLED");
    put(&db, "Evt", "b");
    assert_eq!(read(&db, &arn), (keys(&["a", "b"]), false));

    // With the fault gone the same request goes through.
    sql(&path, "DROP TRIGGER stop_off");
    set_stream(&db, "Evt", None).unwrap();
    assert_eq!(read(&db, &arn), (keys(&["a", "b"]), true));
}

#[test]
fn an_enable_that_fails_part_way_leaves_no_new_stream() {
    let dir = tempfile::tempdir().unwrap();
    let path = temp_path(&dir);
    let arn = {
        let db = Database::new(&path).unwrap();
        create(&db, "Evt", Some("NEW_IMAGE"));
        put(&db, "Evt", "a");
        set_stream(&db, "Evt", None).unwrap();
        stream_arns(&db, "Evt").remove(0)
    };
    // Enabling adds the new stream's row and then switches the stream on in
    // `_tables` under its label. Fail the second.
    fail_on(
        &path,
        "stop_label",
        "UPDATE OF stream_label ON _tables WHEN NEW.stream_enabled = 1",
    );
    let before = (table_row(&path, "Evt"), history_rows(&path, "Evt"));
    assert_eq!(before.0.0, 0);
    assert_eq!(before.1.len(), 1);

    assert_stopped(Storage::new(&path).unwrap().enable_stream(
        "Evt",
        "KEYS_ONLY",
        "6000000000.000000000",
    ));
    assert_eq!(
        (table_row(&path, "Evt"), history_rows(&path, "Evt")),
        before
    );
    {
        let db = Database::new(&path).unwrap();
        assert_stopped(set_stream(&db, "Evt", Some("KEYS_ONLY")));
    }
    assert_eq!(
        (table_row(&path, "Evt"), history_rows(&path, "Evt")),
        before
    );

    let db = Database::new(&path).unwrap();
    assert_eq!(stream_arns(&db, "Evt"), std::slice::from_ref(&arn));
    assert_eq!(state(&db, &arn).0, "DISABLED");

    sql(&path, "DROP TRIGGER stop_label");
    enable(&db, "Evt", "KEYS_ONLY");
    assert_eq!(stream_arns(&db, "Evt").len(), 2);
}

/// A caller of the store's own methods can hold a transaction of its own
/// around a stream change. A change that fails part way then undoes what it
/// did before the caller commits, so the caller's commit keeps nothing of it.
#[test]
fn a_stream_change_that_fails_inside_a_callers_transaction_leaves_nothing_to_commit() {
    let dir = tempfile::tempdir().unwrap();
    let path = temp_path(&dir);
    let arn = {
        let db = Database::new(&path).unwrap();
        create(&db, "Evt", Some("NEW_IMAGE"));
        put(&db, "Evt", "a");
        stream_arns(&db, "Evt").remove(0)
    };
    // Enabling ends the open stream, adds the new one's row and then switches
    // the stream on in `_tables` under its label. Fail the last.
    fail_on(
        &path,
        "stop_label",
        "UPDATE OF stream_label ON _tables WHEN NEW.stream_enabled = 1",
    );
    let before = (table_row(&path, "Evt"), history_rows(&path, "Evt"));

    let storage = Storage::new(&path).unwrap();
    storage.begin_transaction().unwrap();
    assert_stopped(storage.enable_stream("Evt", "KEYS_ONLY", "6000000000.000000000"));
    storage.commit().unwrap();
    assert_eq!(
        (table_row(&path, "Evt"), history_rows(&path, "Evt")),
        before
    );

    // And a disable, which ends the stream's row and then switches the
    // stream off in `_tables`.
    fail_on(&path, "stop_off", "UPDATE OF stream_enabled ON _tables");
    storage.begin_transaction().unwrap();
    assert_stopped(storage.disable_stream("Evt"));
    storage.commit().unwrap();
    assert_eq!(
        (table_row(&path, "Evt"), history_rows(&path, "Evt")),
        before
    );
    drop(storage);

    let db = Database::new(&path).unwrap();
    assert_eq!(state(&db, &arn).0, "ENABLED");
    put(&db, "Evt", "b");
    assert_eq!(read(&db, &arn), (keys(&["a", "b"]), false));
}

/// DeleteTable ends the table's stream and removes its row in one write
/// transaction, after every drop. Stopped at the last step, the table and
/// its open stream are as they were.
#[test]
fn a_delete_that_fails_part_way_leaves_the_table_and_its_stream() {
    let dir = tempfile::tempdir().unwrap();
    let path = temp_path(&dir);
    let db = Database::new(&path).unwrap();
    create(&db, "Evt", Some("NEW_IMAGE"));
    put(&db, "Evt", "a");
    let arn = stream_arns(&db, "Evt").remove(0);
    fail_on(&path, "stop_delete", "DELETE ON _tables");
    let before = (table_row(&path, "Evt"), history_rows(&path, "Evt"));

    assert_stopped(db.delete_table(serde_json::from_value(json!({"TableName": "Evt"})).unwrap()));
    assert_eq!(
        (table_row(&path, "Evt"), history_rows(&path, "Evt")),
        before
    );
    assert_eq!(state(&db, &arn).0, "ENABLED");
    put(&db, "Evt", "b");
    assert_eq!(read(&db, &arn), (keys(&["a", "b"]), false));

    sql(&path, "DROP TRIGGER stop_delete");
    delete_table(&db, "Evt");
    assert_eq!(state(&db, &arn).0, "DISABLED");
    assert_eq!(read(&db, &arn), (keys(&["a", "b"]), true));
}

#[test]
fn a_tag_change_that_fails_leaves_the_streams_tags_as_they_were() {
    let dir = tempfile::tempdir().unwrap();
    let path = temp_path(&dir);
    let arn = {
        let db = Database::new(&path).unwrap();
        create(&db, "Evt", Some("NEW_IMAGE"));
        let arn = stream_arns(&db, "Evt").remove(0);
        tag(&db, &arn, "kept").unwrap();
        arn
    };
    fail_on(
        &path,
        "stop_tags",
        &format!("UPDATE OF tags ON {STREAMS_TABLE}"),
    );
    let before = history_rows(&path, "Evt");

    let db = Database::new(&path).unwrap();
    assert_stopped(tag(&db, &arn, "lost"));
    let request = json!({"ResourceArn": arn, "TagKeys": ["kept"]});
    assert_stopped(db.untag_resource(serde_json::from_value(request).unwrap()));
    assert_eq!(history_rows(&path, "Evt"), before);
    assert_eq!(tags(&db, &arn), json!([{"Key": "kept", "Value": "v"}]));
}
