//! The stored record of when a table's settings last changed: what happens
//! to it when the table is deleted, and what a value that can't be read as a
//! record does to the operations that read it.
//!
//! None of this is DynamoDB's behaviour. The record is Dynoxide's own, one
//! value per table in the database's `_config` table, and the point of these
//! tests is that a file whose value has been damaged or written by another
//! tool behaves as a file with no value at all.
//!
//! The limits the record holds apply only with strict timing on, so the
//! databases here switch it on.

use dynoxide::Database;
use serde_json::{Value, json};

const TABLE: &str = "Recorded";

const KEY: &str = "setting_changes:Recorded";

/// Values that are not a record of this table's changes, as SQL expressions.
/// `{id}` stands for the table's own `TableId`.
const NOT_A_RECORD: &[(&str, &str)] = &[
    ("text that is not JSON", "'not json'"),
    ("an empty string", "''"),
    ("a JSON array", "'[]'"),
    ("JSON null", "'null'"),
    ("a TableId that is a number", r#"'{"TableId": 5}'"#),
    (
        "the right id with class changes that are not a list",
        r#"'{"TableId": "{id}", "TableClassChanges": "x"}'"#,
    ),
    (
        "the right id with a time to live change that is not a number",
        r#"'{"TableId": "{id}", "TimeToLiveChange": "soon"}'"#,
    ),
    (
        "another table's record with both limits reached",
        r#"'{"TableId": "another", "TableClassChanges": [9e9, 9e9], "TimeToLiveChange": 9e9}'"#,
    ),
    ("a BLOB", "X'00FF10'"),
    (
        "a BLOB holding a record with both limits reached",
        r#"CAST('{"TableId": "{id}", "TableClassChanges": [9e9, 9e9], "TimeToLiveChange": 9e9}' AS BLOB)"#,
    ),
    ("text that is not UTF-8", "CAST(X'FFFE7B' AS TEXT)"),
];

fn create(db: &Database) {
    db.create_table(
        serde_json::from_value(json!({
            "TableName": TABLE,
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "BillingMode": "PAY_PER_REQUEST"
        }))
        .unwrap(),
    )
    .unwrap();
    // With strict timing on, the table is ready once it has been described
    // twice.
    describe(db);
    describe(db);
    db.put_item(
        serde_json::from_value(json!({"TableName": TABLE, "Item": {"pk": {"S": "kept"}}})).unwrap(),
    )
    .unwrap();
}

fn describe(db: &Database) -> Value {
    let response = db
        .describe_table(serde_json::from_value(json!({"TableName": TABLE})).unwrap())
        .unwrap();
    serde_json::to_value(response).unwrap()["Table"].clone()
}

fn change_class(db: &Database, class: &str) -> Result<Value, String> {
    db.update_table(
        serde_json::from_value(json!({"TableName": TABLE, "TableClass": class})).unwrap(),
    )
    .map(|response| serde_json::to_value(response).unwrap()["TableDescription"].clone())
    .map_err(|e| e.to_string())
}

fn set_time_to_live(db: &Database, enabled: bool) -> Result<(), String> {
    db.update_time_to_live(
        serde_json::from_value(json!({
            "TableName": TABLE,
            "TimeToLiveSpecification": {"AttributeName": "expires", "Enabled": enabled}
        }))
        .unwrap(),
    )
    .map(|_| ())
    .map_err(|e| e.to_string())
}

fn item_is_there(db: &Database) -> bool {
    db.get_item(
        serde_json::from_value(json!({"TableName": TABLE, "Key": {"pk": {"S": "kept"}}})).unwrap(),
    )
    .unwrap()
    .item
    .is_some()
}

fn tables(db: &Database) -> Vec<String> {
    db.list_tables(serde_json::from_value(json!({})).unwrap())
        .unwrap()
        .table_names
}

/// How the value under the table's key is stored, as SQLite's type name, or
/// `None` when there is no row.
fn stored_as(path: &std::path::Path) -> Option<String> {
    use rusqlite::OptionalExtension;
    rusqlite::Connection::open(path)
        .unwrap()
        .query_row(
            "SELECT typeof(value) FROM _config WHERE key = ?1",
            [KEY],
            |row| row.get(0),
        )
        .optional()
        .unwrap()
}

/// Put `value`, a SQL expression, under the table's key.
fn store(path: &std::path::Path, value: &str, table_id: &str) {
    let value = value.replace("{id}", table_id);
    rusqlite::Connection::open(path)
        .unwrap()
        .execute(
            &format!("INSERT OR REPLACE INTO _config (key, value) VALUES (?1, {value})"),
            [KEY],
        )
        .unwrap();
}

#[test]
fn deleting_a_table_removes_its_record() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("recorded.db");
    let db = Database::new(path.to_str().unwrap())
        .unwrap()
        .with_strict_timing(true);
    create(&db);
    assert_eq!(stored_as(&path), None);

    change_class(&db, "STANDARD_INFREQUENT_ACCESS").unwrap();
    assert_eq!(stored_as(&path).as_deref(), Some("text"));

    db.delete_table(serde_json::from_value(json!({"TableName": TABLE})).unwrap())
        .unwrap();
    assert_eq!(stored_as(&path), None);
}

#[test]
fn a_value_that_is_not_a_record_is_read_as_no_record() {
    for (case, value) in NOT_A_RECORD {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("damaged.db");
        let db = Database::new(path.to_str().unwrap())
            .unwrap()
            .with_strict_timing(true);
        create(&db);
        let before = describe(&db);
        let table_id = before["TableId"].as_str().unwrap().to_string();

        // The description is the one the table had with no record.
        store(&path, value, &table_id);
        assert_eq!(describe(&db), before, "{case}");

        // Time to live can be enabled: no change is held against the table.
        assert_eq!(set_time_to_live(&db, true), Ok(()), "{case}");

        // So can the class be changed, twice, and the time is reported.
        store(&path, value, &table_id);
        for class in ["STANDARD_INFREQUENT_ACCESS", "STANDARD"] {
            let changed = change_class(&db, class).unwrap_or_else(|e| panic!("{case}: {e}"));
            let summary = &changed["TableClassSummary"];
            assert_eq!(summary["TableClass"], class, "{case}");
            assert!(summary["LastUpdateDateTime"].is_f64(), "{case}: {summary}");
            store(&path, value, &table_id);
        }
        assert!(item_is_there(&db), "{case}");

        // And the table can be deleted, taking the value with it, and
        // created again.
        store(&path, value, &table_id);
        let deleted = db
            .delete_table(serde_json::from_value(json!({"TableName": TABLE})).unwrap())
            .unwrap_or_else(|e| panic!("{case}: {e}"));
        assert_eq!(deleted.table_description.table_status, "DELETING");
        assert_eq!(tables(&db), Vec::<String>::new(), "{case}");
        assert_eq!(stored_as(&path), None, "{case}");
        create(&db);
        assert!(item_is_there(&db), "{case}");
    }
}

/// The cases above are only worth anything if a real record is read: the
/// same value as text, rather than as a BLOB, holds both limits against the
/// table.
#[test]
fn the_same_record_as_text_is_read() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("recorded.db");
    let db = Database::new(path.to_str().unwrap())
        .unwrap()
        .with_strict_timing(true);
    create(&db);
    let table_id = describe(&db)["TableId"].as_str().unwrap().to_string();

    store(
        &path,
        r#"'{"TableId": "{id}", "TableClassChanges": [9e9, 9e9], "TimeToLiveChange": 9e9}'"#,
        &table_id,
    );
    assert_eq!(stored_as(&path).as_deref(), Some("text"));
    assert_eq!(
        set_time_to_live(&db, true),
        Err("Time to live has been modified multiple times within a fixed interval".to_string())
    );
    assert_eq!(
        change_class(&db, "STANDARD_INFREQUENT_ACCESS"),
        Err(
            "Subscriber limit exceeded: Updates to TableClass are limited to 2 times in 30 day(s)."
                .to_string()
        )
    );
}
