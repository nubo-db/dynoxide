//! How a table's streams are kept in the database file: what a file from a
//! release that kept only the latest stream reads as, what is left when a
//! change to a stream fails part way, and what a second process or an
//! earlier release working on the same file can change underneath.
//!
//! A stream's row lives in a table of its own, `_dynoxide::streams`, which
//! an open creates where it is missing. `_tables` still says which stream is
//! enabled, so nothing here needed a migration step.

use dynoxide::storage::Storage;
use dynoxide::storage_backend::ManualClock;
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

fn put(db: &Database, table: &str, pk: &str) {
    let request = json!({"TableName": table, "Item": {"pk": {"S": pk}}});
    db.put_item(serde_json::from_value(request).unwrap())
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

/// What ListStreams returns for one table: each stream's ARN.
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

/// A stream's status, view type and its shard's range, the three things a
/// stream's row decides.
fn state(db: &Database, arn: &str) -> (String, String, Value) {
    let description = describe(db, arn);
    (
        description["StreamStatus"].as_str().unwrap().to_string(),
        description["StreamViewType"].as_str().unwrap().to_string(),
        description["Shards"][0]["SequenceNumberRange"].clone(),
    )
}

/// The keys of every record a stream returns from TRIM_HORIZON through
/// `shard_id`, or through its described shard, and whether the read ended.
fn read_through(db: &Database, arn: &str, shard_id: Option<&str>) -> (Vec<String>, bool) {
    let described = describe(db, arn)["Shards"][0]["ShardId"].clone();
    let shard_id = shard_id.map_or(described, |id| json!(id));
    let request =
        json!({"StreamArn": arn, "ShardId": shard_id, "ShardIteratorType": "TRIM_HORIZON"});
    let mut iterator = db
        .get_shard_iterator(serde_json::from_value(request).unwrap())
        .unwrap()
        .shard_iterator
        .unwrap();
    let mut keys = Vec::new();
    loop {
        let request = json!({"ShardIterator": iterator});
        let page = db
            .get_records(serde_json::from_value(request).unwrap())
            .unwrap();
        let empty = page.records.is_empty();
        for record in page.records {
            let key = serde_json::to_value(&record.dynamodb.keys).unwrap();
            keys.push(key["pk"]["S"].as_str().unwrap().to_string());
        }
        match page.next_shard_iterator {
            None => return (keys, true),
            Some(_) if empty => return (keys, false),
            Some(next) => iterator = next,
        }
    }
}

fn read(db: &Database, arn: &str) -> (Vec<String>, bool) {
    read_through(db, arn, None)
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

fn table_exists(path: &str) -> bool {
    count(
        path,
        "SELECT count(*) FROM sqlite_master WHERE name = '_dynoxide::streams'",
    ) == 1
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

/// Each stored stream row of a table: `(label, end, tags)`, oldest first.
fn stream_rows(path: &str, table: &str) -> Vec<(String, Option<i64>, Option<String>)> {
    let conn = rusqlite::Connection::open(path).unwrap();
    let mut statement = conn
        .prepare(&format!(
            "SELECT label, ending_sequence_number, tags FROM {STREAMS_TABLE} \
             WHERE table_name = ?1 ORDER BY starting_sequence_number, id"
        ))
        .unwrap();
    statement
        .query_map([table], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

fn temp_path(dir: &tempfile::TempDir) -> String {
    dir.path().join("streams.db").to_str().unwrap().to_string()
}

// ------------------------------------------------------------------
// Sequence numbers under a clock that stands still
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

    // The shard starts one below the first number a record can take.
    assert_eq!(
        state(&db, &first).2,
        json!({"StartingSequenceNumber": "100001699999999999999"})
    );
    put(&db, "Evt", "a");
    assert_eq!(read(&db, &first).0, ["a"]);

    // Disabled, it ends at its last record.
    set_stream(&db, "Evt", None).unwrap();
    assert_eq!(
        state(&db, &first).2,
        json!({
            "StartingSequenceNumber": "100001699999999999999",
            "EndingSequenceNumber": "100001700000000000000"
        })
    );

    // A stream enabled in the same instant takes the next label, so the two
    // have an ARN each, and starts where the first ended.
    let second = set_stream(&db, "Evt", Some("KEYS_ONLY")).unwrap()["LatestStreamArn"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(second.ends_with("/stream/1700000000.000000001"), "{second}");
    assert_eq!(stream_arns(&db, "Evt"), [first.clone(), second.clone()]);
    assert_eq!(
        state(&db, &second).2,
        json!({"StartingSequenceNumber": "100001700000000000000"})
    );
    put(&db, "Evt", "b");
    assert_eq!(read(&db, &second), (vec!["b".to_string()], false));
    assert_eq!(read(&db, &first), (vec!["a".to_string()], true));

    // A stream disabled before it took a record is closed and empty: it
    // ends where it started.
    set_stream(&db, "Evt", None).unwrap();
    let third = set_stream(&db, "Evt", Some("KEYS_ONLY")).unwrap()["LatestStreamArn"]
        .as_str()
        .unwrap()
        .to_string();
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
    assert_eq!(read(&db, &second), (vec!["b".to_string()], true));
}

#[test]
fn a_record_written_after_the_clock_goes_back_still_falls_in_its_stream() {
    // A stream starts at the clock's floor when it is enabled. A record
    // numbered from an earlier clock alone would fall before that start,
    // and the stream would never return it.
    let clock = ManualClock::new(1_700_000_000);
    let db = Database::memory_with_clock(clock.arc()).unwrap();
    create(&db, "Evt", Some("KEYS_ONLY"));
    let arn = stream_arns(&db, "Evt").remove(0);
    clock.set(1_600_000_000);

    put(&db, "Evt", "a");
    put(&db, "Evt", "b");
    assert_eq!(
        read(&db, &arn),
        (vec!["a".to_string(), "b".to_string()], false)
    );

    // The same holds for the stream enabled next, which starts after the
    // one before it ended whatever the clock says.
    set_stream(&db, "Evt", None).unwrap();
    let first_end = state(&db, &arn).2["EndingSequenceNumber"].clone();
    let second = set_stream(&db, "Evt", Some("KEYS_ONLY")).unwrap()["LatestStreamArn"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(
        state(&db, &second).2,
        json!({"StartingSequenceNumber": first_end})
    );
    put(&db, "Evt", "c");
    assert_eq!(read(&db, &second), (vec!["c".to_string()], false));
    assert_eq!(
        read(&db, &arn),
        (vec!["a".to_string(), "b".to_string()], true)
    );
}

// ------------------------------------------------------------------
// A file from a release that kept only a table's latest stream
// ------------------------------------------------------------------

/// Write the file such a release leaves: no `_dynoxide::streams`, a table
/// with an enabled stream, two records and a tag, a table whose stream was
/// disabled with its label still in `_tables`, a table with no stream, and a
/// record under the shard ID an import before 1.5.0 used. Returns the ARNs of
/// the first two tables' streams.
fn write_previous_layout(path: &str) -> (String, String) {
    let db = Database::new(path).unwrap();
    create(&db, "Live", Some("NEW_IMAGE"));
    put(&db, "Live", "k0");
    put(&db, "Live", "k1");
    create(&db, "Off", Some("KEYS_ONLY"));
    put(&db, "Off", "x0");
    let live = stream_arns(&db, "Live").remove(0);
    let off = stream_arns(&db, "Off").remove(0);
    create(&db, "Plain", None);
    drop(db);
    sql(
        path,
        &format!(
            "UPDATE _tables SET stream_enabled = 0 WHERE table_name = 'Off';
             INSERT INTO _stream_records (table_name, event_name, keys_json, sequence_number,
                 shard_id, created_at, event_id)
             VALUES ('Live', 'INSERT', '{{\"pk\":{{\"S\":\"imported\"}}}}', '5',
                 'shardId-Live-000000', 0, '5');
             DROP TABLE {STREAMS_TABLE};"
        ),
    );
    assert!(!table_exists(path));
    (live, off)
}

/// The answers a previous-layout file gives, whether or not the open could
/// add the stream table to it.
fn assert_previous_layout_reads(db: &Database, live: &str, off: &str) {
    assert_eq!(stream_arns(db, "Live"), [live]);
    assert_eq!(stream_arns(db, "Off"), [off]);
    assert_eq!(stream_arns(db, "Plain"), Vec::<String>::new());

    // The enabled stream is as it was, and still returns every record its
    // table name holds, under both shard IDs.
    let (status, view_type, range) = state(db, live);
    assert_eq!(
        (status.as_str(), view_type.as_str()),
        ("ENABLED", "NEW_IMAGE")
    );
    // It starts just before the oldest record it has ever returned.
    assert_eq!(
        range,
        json!({"StartingSequenceNumber": "100000000000000000004"})
    );
    assert_eq!(
        read(db, live),
        (vec!["k0".to_string(), "k1".to_string()], false)
    );
    assert_eq!(
        read_through(db, live, Some("shardId-Live-000000")),
        (vec!["imported".to_string()], false)
    );
    assert_eq!(tags(db, live), json!([]));
    let table_arn = live.split_once("/stream/").unwrap().0;
    assert_eq!(tags(db, table_arn), json!([{"Key": "team", "Value": "a"}]));

    // The stream that release disabled, which it then answered as missing,
    // is a disabled stream: listed, described as closed at its last record,
    // and read to its end.
    let (status, view_type, range) = state(db, off);
    assert_eq!(
        (status.as_str(), view_type.as_str()),
        ("DISABLED", "KEYS_ONLY")
    );
    assert!(range["EndingSequenceNumber"].as_str() > range["StartingSequenceNumber"].as_str());
    assert_eq!(read(db, off), (vec!["x0".to_string()], true));
    let described = db
        .describe_table(serde_json::from_value(json!({"TableName": "Off"})).unwrap())
        .unwrap()
        .table;
    assert_eq!(described.latest_stream_arn.as_deref(), Some(off));
    assert!(described.stream_specification.is_none());
}

#[test]
fn a_file_from_a_release_with_one_stream_to_a_table_reads_as_it_did() {
    let dir = tempfile::tempdir().unwrap();
    let path = temp_path(&dir);
    let (live, off) = write_previous_layout(&path);

    // The open adds the table, empty: every stream is still worked out from
    // `_tables` and the records, on this open and on the next.
    for _ in 0..2 {
        let db = Database::new(&path).unwrap();
        assert!(table_exists(&path));
        assert_eq!(
            count(&path, &format!("SELECT count(*) FROM {STREAMS_TABLE}")),
            0
        );
        assert_previous_layout_reads(&db, &live, &off);
    }

    // From here the file is used as any other: the stream takes a tag, is
    // disabled with what it held, and the one enabled after it starts empty.
    let db = Database::new(&path).unwrap();
    tag(&db, &live, "kept").unwrap();
    put(&db, "Live", "k2");
    set_stream(&db, "Live", None).unwrap();
    let keys = vec!["k0".to_string(), "k1".to_string(), "k2".to_string()];
    assert_eq!(read(&db, &live), (keys.clone(), true));
    let second = set_stream(&db, "Live", Some("KEYS_ONLY")).unwrap()["LatestStreamArn"]
        .as_str()
        .unwrap()
        .to_string();
    put(&db, "Live", "k3");
    drop(db);

    let db = Database::new(&path).unwrap();
    assert_eq!(stream_arns(&db, "Live"), [live.clone(), second.clone()]);
    assert_eq!(read(&db, &live), (keys, true));
    assert_eq!(
        read_through(&db, &live, Some("shardId-Live-000000")),
        (vec!["imported".to_string()], true)
    );
    assert_eq!(read(&db, &second), (vec!["k3".to_string()], false));
    assert_eq!(tags(&db, &live), json!([{"Key": "kept", "Value": "v"}]));
    assert_eq!(tags(&db, &second), json!([]));
    assert_previous_layout_reads_off(&db, &off);
}

fn assert_previous_layout_reads_off(db: &Database, off: &str) {
    assert_eq!(stream_arns(db, "Off"), [off]);
    assert_eq!(state(db, off).0, "DISABLED");
    assert_eq!(read(db, off), (vec!["x0".to_string()], true));
}

/// The first change to a stream in such a file writes the rows for the
/// streams the file already had and makes the change, together. Stopped part
/// way, the file is as the earlier release left it, and the same change goes
/// through once the fault has gone.
#[test]
fn a_first_change_to_such_a_file_that_stops_part_way_leaves_it_as_it_was() {
    let dir = tempfile::tempdir().unwrap();
    let path = temp_path(&dir);
    let (live, off) = write_previous_layout(&path);
    // The open adds the table, empty. Every write to it now fails.
    drop(Database::new(&path).unwrap());
    fail_on(&path, "stop_row", &format!("INSERT ON {STREAMS_TABLE}"));
    let rows = format!("SELECT count(*) FROM {STREAMS_TABLE}");
    let before = (table_row(&path, "Live"), table_row(&path, "Off"));

    // Disabling the stream the file has enabled, and enabling one beside the
    // stream it has disabled: on the store with no transaction around the
    // call, and then through UpdateTable, which has one.
    {
        let store = Storage::new(&path).unwrap();
        let stopped = [
            store.disable_stream("Live"),
            store.enable_stream("Off", "NEW_IMAGE", "4000000000.000000001"),
        ];
        for result in stopped {
            let error = result.unwrap_err();
            assert!(error.to_string().contains("stopped here"), "{error}");
            assert_eq!(count(&path, &rows), 0);
            assert_eq!((table_row(&path, "Live"), table_row(&path, "Off")), before);
        }
    }
    {
        let db = Database::new(&path).unwrap();
        for (table, view_type) in [("Live", None), ("Off", Some("NEW_IMAGE"))] {
            let error = set_stream(&db, table, view_type).unwrap_err();
            assert!(error.to_string().contains("stopped here"), "{error}");
            assert_eq!(count(&path, &rows), 0);
            assert_eq!((table_row(&path, "Live"), table_row(&path, "Off")), before);
        }
        assert_previous_layout_reads(&db, &live, &off);
    }
    let db = Database::new(&path).unwrap();
    assert_previous_layout_reads(&db, &live, &off);

    sql(&path, "DROP TRIGGER stop_row");
    set_stream(&db, "Live", None).unwrap();
    assert_eq!(
        read(&db, &live),
        (vec!["k0".to_string(), "k1".to_string()], true)
    );
    let second = set_stream(&db, "Off", Some("NEW_IMAGE")).unwrap()["LatestStreamArn"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(stream_arns(&db, "Off"), [off.clone(), second.clone()]);
    assert_eq!(read(&db, &off), (vec!["x0".to_string()], true));
    assert_eq!(read(&db, &second), (Vec::<String>::new(), false));
}

/// A release from before stream labels were stored leaves an enabled stream
/// with none. Its ARN ends `/stream/`, and that stays its ARN once it is
/// disabled.
#[test]
fn a_stream_with_no_stored_label_is_still_there_once_it_is_disabled() {
    let dir = tempfile::tempdir().unwrap();
    let path = temp_path(&dir);
    {
        let db = Database::new(&path).unwrap();
        create(&db, "Evt", Some("NEW_IMAGE"));
        put(&db, "Evt", "a");
    }
    sql(
        &path,
        &format!(
            "UPDATE _tables SET stream_label = NULL WHERE table_name = 'Evt';
             DROP TABLE {STREAMS_TABLE};"
        ),
    );

    let db = Database::new(&path).unwrap();
    let arn = stream_arns(&db, "Evt").remove(0);
    assert!(arn.ends_with(":table/Evt/stream/"), "{arn}");
    let shard_id = describe(&db, &arn)["Shards"][0]["ShardId"].clone();
    assert_eq!(read(&db, &arn), (vec!["a".to_string()], false));

    let updated = set_stream(&db, "Evt", None).unwrap();
    assert_eq!(updated["LatestStreamArn"], arn.as_str());
    assert_eq!(stream_arns(&db, "Evt"), std::slice::from_ref(&arn));
    assert_eq!(state(&db, &arn).0, "DISABLED");
    assert_eq!(describe(&db, &arn)["Shards"][0]["ShardId"], shard_id);
    assert_eq!(read(&db, &arn), (vec!["a".to_string()], true));

    let second = set_stream(&db, "Evt", Some("KEYS_ONLY")).unwrap()["LatestStreamArn"]
        .as_str()
        .unwrap()
        .to_string();
    put(&db, "Evt", "b");
    assert_eq!(stream_arns(&db, "Evt"), [arn.clone(), second.clone()]);
    assert_eq!(read(&db, &arn), (vec!["a".to_string()], true));
    assert_eq!(read(&db, &second), (vec!["b".to_string()], false));
}

#[cfg(unix)]
#[test]
fn a_read_only_file_from_such_a_release_is_read_without_the_table_it_cannot_be_given() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let path = temp_path(&dir);
    let (live, off) = write_previous_layout(&path);
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o444)).unwrap();
    let before = std::fs::read(&path).unwrap();

    {
        let db = Database::new(&path).unwrap();
        assert_previous_layout_reads(&db, &live, &off);

        // A change to a stream is refused as any write to the file is, not
        // with a complaint about a table the file doesn't have.
        for refused in [
            set_stream(&db, "Live", None).map(|_| ()),
            set_stream(&db, "Off", Some("KEYS_ONLY")).map(|_| ()),
            tag(&db, &live, "kept"),
        ] {
            let message = refused.unwrap_err().to_string();
            assert!(message.contains("readonly database"), "{message}");
        }
        assert_previous_layout_reads(&db, &live, &off);
    }
    assert_eq!(std::fs::read(&path).unwrap(), before);

    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
    for suffix in ["-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{path}{suffix}"));
    }
    assert!(!table_exists(&path));
}

// ------------------------------------------------------------------
// An earlier release working on a file this one has written
// ------------------------------------------------------------------

/// An earlier release reads and writes `_tables` and `_stream_records` and
/// knows nothing of the stream table. Whatever it does to a table's stream,
/// this release reads the result from `_tables` and is not misled by the
/// rows it wrote before.
#[test]
fn what_an_earlier_release_does_to_a_stream_is_read_from_its_own_tables() {
    let dir = tempfile::tempdir().unwrap();
    let path = temp_path(&dir);
    let first = {
        let db = Database::new(&path).unwrap();
        create(&db, "Evt", Some("NEW_IMAGE"));
        put(&db, "Evt", "a");
        tag(&db, &stream_arns(&db, "Evt")[0], "kept").unwrap();
        stream_arns(&db, "Evt").remove(0)
    };
    assert_eq!(stream_rows(&path, "Evt").len(), 1);

    // It disables the stream: the row still says nothing of an end.
    sql(
        &path,
        "UPDATE _tables SET stream_enabled = 0 WHERE table_name = 'Evt'",
    );
    {
        let db = Database::new(&path).unwrap();
        assert_eq!(state(&db, &first).0, "DISABLED");
        assert_eq!(read(&db, &first), (vec!["a".to_string()], true));
        assert_eq!(stream_rows(&path, "Evt")[0].1, None);
    }

    // It enables a stream again, under a label of its own, and writes to it.
    sql(
        &path,
        "UPDATE _tables SET stream_enabled = 1, stream_view_type = 'KEYS_ONLY',
             stream_label = '4000000000.000000000' WHERE table_name = 'Evt';
         INSERT INTO _stream_records (table_name, event_name, keys_json, sequence_number,
             shard_id, created_at, event_id)
         VALUES ('Evt', 'INSERT', '{\"pk\":{\"S\":\"b\"}}', '4000000000000005',
             'shardId-00000001-Evt', 0, 'e');",
    );
    let second = {
        let db = Database::new(&path).unwrap();
        let arns = stream_arns(&db, "Evt");
        assert_eq!(arns.len(), 2, "{arns:?}");
        assert_eq!(arns[0], first);
        let second = arns[1].clone();
        assert!(second.ends_with("/stream/4000000000.000000000"), "{second}");

        let (status, view_type, old_range) = state(&db, &first);
        assert_eq!(
            (status.as_str(), view_type.as_str()),
            ("DISABLED", "NEW_IMAGE")
        );
        assert_eq!(read(&db, &first), (vec!["a".to_string()], true));
        assert_eq!(tags(&db, &first), json!([{"Key": "kept", "Value": "v"}]));

        let (status, view_type, new_range) = state(&db, &second);
        assert_eq!(
            (status.as_str(), view_type.as_str()),
            ("ENABLED", "KEYS_ONLY")
        );
        assert_eq!(
            new_range,
            json!({"StartingSequenceNumber": old_range["EndingSequenceNumber"]})
        );
        assert_eq!(read(&db, &second), (vec!["b".to_string()], false));
        assert_eq!(tags(&db, &second), json!([]));

        // This release's next change starts from that, and stores it.
        set_stream(&db, "Evt", None).unwrap();
        assert_eq!(read(&db, &second), (vec!["b".to_string()], true));
        second
    };
    let rows = stream_rows(&path, "Evt");
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert!(rows.iter().all(|(_, end, _)| end.is_some()), "{rows:?}");

    // It deletes the table and creates it again: a new table id under the
    // same name, with the old table's rows and records left behind. The new
    // table has the one stream `_tables` gives it and none of the old rows.
    sql(
        &path,
        "UPDATE _tables SET table_id = 'a-new-table', stream_enabled = 1,
             stream_view_type = 'NEW_IMAGE', stream_label = '5000000000.000000000'
         WHERE table_name = 'Evt'",
    );
    let db = Database::new(&path).unwrap();
    let arns = stream_arns(&db, "Evt");
    assert_eq!(arns.len(), 1, "{arns:?}");
    assert!(
        arns[0].ends_with("/stream/5000000000.000000000"),
        "{arns:?}"
    );
    assert_eq!(state(&db, &arns[0]).0, "ENABLED");
    assert_eq!(tags(&db, &arns[0]), json!([]));
    for gone in [&first, &second] {
        let request = json!({"StreamArn": gone});
        match db.describe_stream(serde_json::from_value(request).unwrap()) {
            Err(DynoxideError::ResourceNotFoundException(message)) => assert_eq!(
                message,
                format!("Requested resource not found: Stream: {gone} not found")
            ),
            other => panic!("{other:?}"),
        }
    }
    // The rows left behind go at this release's next change to the table's
    // streams.
    assert_eq!(stream_rows(&path, "Evt").len(), 2);
    set_stream(&db, "Evt", None).unwrap();
    let rows = stream_rows(&path, "Evt");
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].0, "5000000000.000000000");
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
    assert_eq!(stream_rows(&path, "Evt").len(), 1);
}

/// UpdateTable reads whether the table has a stream once before it takes the
/// write lock and again once it holds it. A trigger stands in for a process
/// that changes the stream between the two: it fires on the table class
/// change the same request makes first.
#[test]
fn a_stream_that_changes_after_the_first_check_is_caught_by_the_one_under_the_write_lock() {
    let dir = tempfile::tempdir().unwrap();
    let path = temp_path(&dir);
    let db = Database::new(&path).unwrap();
    create(&db, "Evt", None);
    sql(
        &path,
        "CREATE TRIGGER enabled_meanwhile AFTER UPDATE OF table_class ON _tables BEGIN
             UPDATE _tables SET stream_enabled = 1, stream_view_type = 'KEYS_ONLY',
                 stream_label = '7000000000.000000000' WHERE table_name = NEW.table_name;
         END",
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
    assert_eq!(stream_rows(&path, "Evt"), Vec::new());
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
        "DROP TRIGGER enabled_meanwhile;
         CREATE TRIGGER disabled_meanwhile AFTER UPDATE OF table_class ON _tables BEGIN
             UPDATE _tables SET stream_enabled = 0 WHERE table_name = NEW.table_name;
         END",
    );
    set_stream(&db, "Evt", Some("NEW_IMAGE")).unwrap();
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
    assert_eq!(stream_rows(&path, "Evt")[0].1, None);
}

// ------------------------------------------------------------------
// A change that fails part way
// ------------------------------------------------------------------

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
    // Disabling switches the stream off in `_tables` and then records where
    // its row ends. Fail the second.
    fail_on(
        &path,
        "stop_end",
        &format!("UPDATE OF ending_sequence_number ON {STREAMS_TABLE}"),
    );
    let before = (table_row(&path, "Evt"), stream_rows(&path, "Evt"));
    assert_eq!(before.0.0, 1);

    // Called on the store with no transaction around it, and then through
    // UpdateTable, which has one.
    let error = Storage::new(&path)
        .unwrap()
        .disable_stream("Evt")
        .unwrap_err();
    assert!(error.to_string().contains("stopped here"), "{error}");
    assert_eq!((table_row(&path, "Evt"), stream_rows(&path, "Evt")), before);
    {
        let db = Database::new(&path).unwrap();
        let error = set_stream(&db, "Evt", None).unwrap_err();
        assert!(error.to_string().contains("stopped here"), "{error}");
    }
    assert_eq!((table_row(&path, "Evt"), stream_rows(&path, "Evt")), before);

    let db = Database::new(&path).unwrap();
    assert_eq!(state(&db, &arn).0, "ENABLED");
    put(&db, "Evt", "b");
    assert_eq!(
        read(&db, &arn),
        (vec!["a".to_string(), "b".to_string()], false)
    );

    // With the fault gone the same request goes through.
    sql(&path, "DROP TRIGGER stop_end");
    set_stream(&db, "Evt", None).unwrap();
    assert_eq!(
        read(&db, &arn),
        (vec!["a".to_string(), "b".to_string()], true)
    );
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
    // Enabling inserts the new stream's row and then switches the stream on
    // in `_tables` under its label. Fail the second.
    fail_on(
        &path,
        "stop_label",
        "UPDATE OF stream_label ON _tables WHEN NEW.stream_enabled = 1",
    );
    let before = (table_row(&path, "Evt"), stream_rows(&path, "Evt"));
    assert_eq!(before.0.0, 0);
    assert_eq!(before.1.len(), 1);

    let error = Storage::new(&path)
        .unwrap()
        .enable_stream("Evt", "KEYS_ONLY", "6000000000.000000000")
        .unwrap_err();
    assert!(error.to_string().contains("stopped here"), "{error}");
    assert_eq!((table_row(&path, "Evt"), stream_rows(&path, "Evt")), before);
    {
        let db = Database::new(&path).unwrap();
        let error = set_stream(&db, "Evt", Some("KEYS_ONLY")).unwrap_err();
        assert!(error.to_string().contains("stopped here"), "{error}");
    }
    assert_eq!((table_row(&path, "Evt"), stream_rows(&path, "Evt")), before);

    let db = Database::new(&path).unwrap();
    assert_eq!(stream_arns(&db, "Evt"), std::slice::from_ref(&arn));
    assert_eq!(state(&db, &arn).0, "DISABLED");

    sql(&path, "DROP TRIGGER stop_label");
    set_stream(&db, "Evt", Some("KEYS_ONLY")).unwrap();
    assert_eq!(stream_arns(&db, "Evt").len(), 2);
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
    let before = stream_rows(&path, "Evt");

    let db = Database::new(&path).unwrap();
    let error = tag(&db, &arn, "lost").unwrap_err();
    assert!(error.to_string().contains("stopped here"), "{error}");
    let request = json!({"ResourceArn": arn, "TagKeys": ["kept"]});
    let error = db
        .untag_resource(serde_json::from_value(request).unwrap())
        .unwrap_err();
    assert!(error.to_string().contains("stopped here"), "{error}");
    assert_eq!(stream_rows(&path, "Evt"), before);
    assert_eq!(tags(&db, &arn), json!([{"Key": "kept", "Value": "v"}]));

    // A stream with no row yet is given one before its tags are written.
    // When the tags then fail, the row goes too.
    sql(&path, &format!("DELETE FROM {STREAMS_TABLE}"));
    let error = tag(&db, &arn, "lost").unwrap_err();
    assert!(error.to_string().contains("stopped here"), "{error}");
    assert_eq!(stream_rows(&path, "Evt"), Vec::new());
}

/// DeleteTable drops a table's parts one by one, with no transaction around
/// them. If it stops once the stream rows are gone and the table is still
/// listed, the table reads as one from a release that kept no rows, and
/// deleting it again finishes the job.
#[test]
fn a_delete_that_stops_after_the_stream_rows_leaves_a_table_that_still_reads_and_deletes() {
    let dir = tempfile::tempdir().unwrap();
    let path = temp_path(&dir);
    let db = Database::new(&path).unwrap();
    create(&db, "Evt", Some("NEW_IMAGE"));
    put(&db, "Evt", "a");
    set_stream(&db, "Evt", None).unwrap();
    let second = set_stream(&db, "Evt", Some("KEYS_ONLY")).unwrap()["LatestStreamArn"]
        .as_str()
        .unwrap()
        .to_string();
    put(&db, "Evt", "b");
    sql(
        &path,
        &format!("DELETE FROM {STREAMS_TABLE} WHERE table_name = 'Evt'"),
    );

    // The stream `_tables` names is still there, and is the only one.
    assert_eq!(stream_arns(&db, "Evt"), std::slice::from_ref(&second));
    assert_eq!(state(&db, &second).0, "ENABLED");

    db.delete_table(serde_json::from_value(json!({"TableName": "Evt"})).unwrap())
        .unwrap();
    assert_eq!(stream_arns(&db, "Evt"), Vec::<String>::new());
    assert_eq!(stream_rows(&path, "Evt"), Vec::new());
}

#[test]
fn deleting_a_table_removes_the_rows_of_every_stream_it_had() {
    let dir = tempfile::tempdir().unwrap();
    let path = temp_path(&dir);
    let db = Database::new(&path).unwrap();
    create(&db, "Evt", Some("NEW_IMAGE"));
    create(&db, "Other", Some("NEW_IMAGE"));
    set_stream(&db, "Evt", None).unwrap();
    set_stream(&db, "Evt", Some("KEYS_ONLY")).unwrap();
    assert_eq!(stream_rows(&path, "Evt").len(), 2);

    db.delete_table(serde_json::from_value(json!({"TableName": "Evt"})).unwrap())
        .unwrap();
    assert_eq!(stream_rows(&path, "Evt"), Vec::new());
    assert_eq!(stream_rows(&path, "Other").len(), 1);

    create(&db, "Evt", Some("NEW_IMAGE"));
    assert_eq!(stream_rows(&path, "Evt").len(), 1);
}
