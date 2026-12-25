//! A write looks its table up before its transaction begins, and another
//! process sharing the file can change the table in between (#380). Each test
//! pauses a write on one connection at that point, has a second connection to
//! the same file change the table, and lets the write go on.

use crate::Database;
use crate::actions::helpers::BEFORE_BEGIN;
use serde_json::{Value, json};

fn from<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

/// Two connections to one file, holding table `Tbl`, keyed on `pk`, with the
/// items given and no secondary index.
fn two_connections(items: &[Value]) -> (tempfile::TempDir, Database, Database) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db").to_str().unwrap().to_string();
    let writer = Database::new(&path).unwrap();
    let other = Database::new(&path).unwrap();
    writer
        .create_table(from(json!({
            "TableName": "Tbl",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST"
        })))
        .unwrap();
    for item in items {
        writer
            .put_item(from(json!({"TableName": "Tbl", "Item": item})))
            .unwrap();
    }
    (dir, writer, other)
}

/// Add the GSI `byG` on `g`.
fn add_index(db: &Database) {
    db.update_table(from(json!({
        "TableName": "Tbl",
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "g", "AttributeType": "S"}
        ],
        "GlobalSecondaryIndexUpdates": [{"Create": {
            "IndexName": "byG",
            "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"}
        }}]
    })))
    .unwrap();
}

/// Have `other` run `change` once the next write on this thread has looked
/// the table up, before it begins its transaction.
fn before_begin(other: Database, change: fn(&Database)) {
    BEFORE_BEGIN.with(|pause| *pause.borrow_mut() = Some(Box::new(move || change(&other))));
}

fn add_index_before_begin(other: Database) {
    before_begin(other, add_index);
}

/// The `pk` of every item `byG` holds under `g`, in key order.
fn in_index(db: &Database, g: &str) -> Vec<String> {
    let res = db
        .query(from(json!({
            "TableName": "Tbl",
            "IndexName": "byG",
            "KeyConditionExpression": "g = :g",
            "ExpressionAttributeValues": {":g": {"S": g}}
        })))
        .unwrap();
    let mut keys: Vec<String> = serde_json::to_value(res).unwrap()["Items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["pk"]["S"].as_str().unwrap().to_string())
        .collect();
    keys.sort();
    keys
}

#[test]
fn put_item_reaches_an_index_added_before_its_transaction() {
    let (_dir, writer, other) = two_connections(&[]);
    add_index_before_begin(other);
    writer
        .put_item(from(json!({
            "TableName": "Tbl",
            "Item": {"pk": {"S": "late"}, "g": {"S": "x"}}
        })))
        .unwrap();
    assert_eq!(in_index(&writer, "x"), ["late"]);
}

#[test]
fn put_item_skips_an_index_dropped_before_its_transaction() {
    let (_dir, writer, other) = two_connections(&[]);
    add_index(&other);
    before_begin(other, |db| {
        db.update_table(from(json!({
            "TableName": "Tbl",
            "GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": "byG"}}]
        })))
        .unwrap();
    });
    writer
        .put_item(from(json!({
            "TableName": "Tbl",
            "Item": {"pk": {"S": "late"}, "g": {"S": "x"}}
        })))
        .unwrap();
    let got = writer
        .get_item(from(
            json!({"TableName": "Tbl", "Key": {"pk": {"S": "late"}}}),
        ))
        .unwrap();
    assert!(got.item.is_some());
}

#[test]
fn update_item_moves_its_entry_in_an_index_added_before_its_transaction() {
    let (_dir, writer, other) = two_connections(&[json!({"pk": {"S": "u"}, "g": {"S": "old"}})]);
    add_index_before_begin(other);
    writer
        .update_item(from(json!({
            "TableName": "Tbl",
            "Key": {"pk": {"S": "u"}},
            "UpdateExpression": "SET g = :g",
            "ExpressionAttributeValues": {":g": {"S": "new"}}
        })))
        .unwrap();
    assert_eq!(in_index(&writer, "new"), ["u"]);
    assert!(in_index(&writer, "old").is_empty());
}

#[test]
fn delete_item_leaves_nothing_in_an_index_added_before_its_transaction() {
    let (_dir, writer, other) = two_connections(&[json!({"pk": {"S": "d"}, "g": {"S": "x"}})]);
    add_index_before_begin(other);
    writer
        .delete_item(from(json!({"TableName": "Tbl", "Key": {"pk": {"S": "d"}}})))
        .unwrap();
    assert!(in_index(&writer, "x").is_empty());
}

#[test]
fn batch_write_item_keeps_an_index_added_before_its_first_transaction() {
    let (_dir, writer, other) = two_connections(&[json!({"pk": {"S": "d"}, "g": {"S": "x"}})]);
    add_index_before_begin(other);
    writer
        .batch_write_item(from(json!({"RequestItems": {"Tbl": [
            {"PutRequest": {"Item": {"pk": {"S": "p1"}, "g": {"S": "x"}}}},
            {"DeleteRequest": {"Key": {"pk": {"S": "d"}}}},
            {"PutRequest": {"Item": {"pk": {"S": "p2"}, "g": {"S": "x"}}}}
        ]}})))
        .unwrap();
    assert_eq!(in_index(&writer, "x"), ["p1", "p2"]);
}

#[test]
fn batch_write_item_holds_later_puts_to_an_index_added_before_its_first_transaction() {
    let (_dir, writer, other) = two_connections(&[]);
    add_index_before_begin(other);
    let err = writer
        .batch_write_item(from(json!({"RequestItems": {"Tbl": [
            {"PutRequest": {"Item": {"pk": {"S": "p1"}, "g": {"S": "x"}}}},
            {"PutRequest": {"Item": {"pk": {"S": "p2"}, "g": {"S": "y".repeat(2049)}}}}
        ]}})))
        .unwrap_err();
    assert!(
        matches!(err, crate::DynoxideError::ValidationException(_)),
        "{err:?}"
    );
    assert_eq!(in_index(&writer, "x"), ["p1"]);
}

#[test]
fn update_time_to_live_checks_the_setting_another_connection_made_before_its_transaction() {
    let (_dir, writer, other) = two_connections(&[]);
    before_begin(other, |db| {
        db.update_time_to_live(from(json!({
            "TableName": "Tbl",
            "TimeToLiveSpecification": {"Enabled": true, "AttributeName": "other"}
        })))
        .unwrap();
    });
    let err = writer
        .update_time_to_live(from(json!({
            "TableName": "Tbl",
            "TimeToLiveSpecification": {"Enabled": true, "AttributeName": "exp"}
        })))
        .unwrap_err();
    assert!(
        err.to_string().contains(
            "TimeToLive is active on a different AttributeName: current AttributeName is other"
        ),
        "{err}"
    );
}
