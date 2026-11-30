//! A DeleteTable that fails part way leaves the table as it was.
//!
//! This is Dynoxide's own guarantee and not something observed on DynamoDB.
//! The table's SQLite tables are dropped and its rows deleted in one
//! transaction, so a failure at the last step puts back what the earlier
//! steps dropped. The failure here is a trigger that refuses the delete of
//! the table's metadata row, which runs after every drop.

use dynoxide::Database;
use serde_json::json;

const TABLE: &str = "Kept";

fn create(db: &Database) {
    db.create_table(
        serde_json::from_value(json!({
            "TableName": TABLE,
            "BillingMode": "PAY_PER_REQUEST",
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"},
                {"AttributeName": "g", "AttributeType": "S"},
                {"AttributeName": "l", "AttributeType": "S"}
            ],
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"}
            ],
            "GlobalSecondaryIndexes": [{
                "IndexName": "byG",
                "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            }],
            "LocalSecondaryIndexes": [{
                "IndexName": "byL",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "l", "KeyType": "RANGE"}
                ],
                "Projection": {"ProjectionType": "ALL"}
            }]
        }))
        .unwrap(),
    )
    .unwrap();
    db.put_item(
        serde_json::from_value(json!({
            "TableName": TABLE,
            "Item": {"pk": {"S": "a"}, "sk": {"S": "1"}, "g": {"S": "x"}, "l": {"S": "y"}}
        }))
        .unwrap(),
    )
    .unwrap();
}

fn delete(db: &Database) -> Result<(), String> {
    db.delete_table(serde_json::from_value(json!({"TableName": TABLE})).unwrap())
        .map(|_| ())
        .map_err(|e| e.to_string())
}

fn tables(db: &Database) -> Vec<String> {
    db.list_tables(serde_json::from_value(json!({})).unwrap())
        .unwrap()
        .table_names
}

/// How many items a query of the table, or of one of its indexes, finds.
fn found(db: &Database, index: Option<&str>, key: &str, value: &str) -> usize {
    let mut request = json!({
        "TableName": TABLE,
        "KeyConditionExpression": "#k = :v",
        "ExpressionAttributeNames": {"#k": key},
        "ExpressionAttributeValues": {":v": {"S": value}}
    });
    if let Some(index) = index {
        request["IndexName"] = json!(index);
    }
    db.query(serde_json::from_value(request).unwrap())
        .unwrap()
        .items
        .map_or(0, |items| items.len())
}

/// The SQLite tables whose names start with the one the table is stored
/// under: `t::` and its name in hex. Its index tables' names start the same
/// way.
fn sqlite_tables(path: &std::path::Path) -> Vec<String> {
    let hex: String = TABLE.bytes().map(|b| format!("{b:02x}")).collect();
    let conn = rusqlite::Connection::open(path).unwrap();
    let mut statement = conn
        .prepare(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE ?1 \
             ORDER BY name",
        )
        .unwrap();
    statement
        .query_map([format!("t::{hex}%")], |row| row.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

#[test]
fn a_delete_that_fails_at_its_last_step_leaves_the_table_and_its_data() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kept.db");
    let db = Database::new(path.to_str().unwrap()).unwrap();
    create(&db);
    // A stored record of setting changes, to see that it stays too.
    db.update_table(
        serde_json::from_value(
            json!({"TableName": TABLE, "TableClass": "STANDARD_INFREQUENT_ACCESS"}),
        )
        .unwrap(),
    )
    .unwrap();
    // The data table and the two index tables.
    let all = sqlite_tables(&path);
    assert_eq!(all.len(), 3, "{all:?}");

    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER refuse_delete BEFORE DELETE ON _tables \
             BEGIN SELECT RAISE(ABORT, 'refused by the test'); END",
        )
        .unwrap();

    let error = delete(&db).unwrap_err();
    assert!(error.contains("refused by the test"), "{error}");

    // The table is still listed, and still has its data and both indexes.
    assert_eq!(tables(&db), [TABLE]);
    assert_eq!(sqlite_tables(&path), all);
    assert_eq!(found(&db, None, "pk", "a"), 1);
    assert_eq!(found(&db, Some("byG"), "g", "x"), 1);
    assert_eq!(found(&db, Some("byL"), "pk", "a"), 1);
    let described = db
        .describe_table(serde_json::from_value(json!({"TableName": TABLE})).unwrap())
        .unwrap();
    let described = serde_json::to_value(described).unwrap();
    assert_eq!(described["Table"]["TableStatus"], "ACTIVE");
    assert!(
        described["Table"]["TableClassSummary"]["LastUpdateDateTime"].is_f64(),
        "{described}"
    );
    // A second attempt fails the same way and changes nothing either.
    assert!(delete(&db).is_err());
    assert_eq!(sqlite_tables(&path), all);

    // With the fault gone the same delete goes through, and the name is free.
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch("DROP TRIGGER refuse_delete")
        .unwrap();
    assert_eq!(delete(&db), Ok(()));
    assert_eq!(tables(&db), Vec::<String>::new());
    assert_eq!(sqlite_tables(&path), Vec::<String>::new());
    create(&db);
    assert_eq!(found(&db, None, "pk", "a"), 1);
}
