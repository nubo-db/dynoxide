//! A second handle on the same file answers with the table as the first one
//! left it, though it read the table before the first one changed it.

use dynoxide::Database;
use serde_json::{Value, json};

const TABLE: &str = "Shared";

fn open(path: &std::path::Path) -> Database {
    Database::new(path.to_str().unwrap()).unwrap()
}

fn create_table(db: &Database) {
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
}

fn described(db: &Database) -> Value {
    let response = db
        .describe_table(serde_json::from_value(json!({"TableName": TABLE})).unwrap())
        .unwrap();
    serde_json::to_value(response).unwrap()["Table"].clone()
}

fn class(db: &Database) -> Value {
    described(db)["TableClassSummary"]["TableClass"].clone()
}

fn change_class(db: &Database, class: &str) {
    db.update_table(
        serde_json::from_value(json!({"TableName": TABLE, "TableClass": class})).unwrap(),
    )
    .unwrap();
}

#[test]
fn a_second_handle_describes_a_class_the_first_one_changed_and_can_change_it_back() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("shared.db");
    let first = open(&path);
    create_table(&first);
    let second = open(&path);
    assert_eq!(described(&second)["TableClassSummary"], Value::Null);

    change_class(&first, "STANDARD_INFREQUENT_ACCESS");
    assert_eq!(class(&second), "STANDARD_INFREQUENT_ACCESS");

    change_class(&second, "STANDARD");
    assert_eq!(class(&first), "STANDARD");
    assert_eq!(class(&second), "STANDARD");
}

#[test]
fn a_second_handle_answers_for_the_table_the_first_one_created_again() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("shared.db");
    let first = open(&path);
    create_table(&first);
    let second = open(&path);
    let old_id = described(&second)["TableId"].clone();

    first
        .delete_table(serde_json::from_value(json!({"TableName": TABLE})).unwrap())
        .unwrap();
    create_table(&first);
    let new_id = described(&first)["TableId"].clone();
    assert_ne!(new_id, old_id);
    assert_eq!(described(&second)["TableId"], new_id);

    second
        .put_item(
            serde_json::from_value(json!({"TableName": TABLE, "Item": {"pk": {"S": "a"}}}))
                .unwrap(),
        )
        .unwrap();
    let found = first
        .get_item(
            serde_json::from_value(json!({"TableName": TABLE, "Key": {"pk": {"S": "a"}}})).unwrap(),
        )
        .unwrap();
    assert!(found.item.is_some());
}
