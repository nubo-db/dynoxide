//! What DeleteTable says about the table it has just dropped.
//!
//! DynamoDB describes the table as DELETING and leaves its global secondary
//! indexes out of the description altogether, observed in eu-west-2 on
//! 29 November 2026 on an on-demand table with one active index.

use dynoxide::Database;
use serde_json::{Value, json};

fn table_with_an_index(db: &Database, name: &str) {
    db.create_table(
        serde_json::from_value(json!({
            "TableName": name,
            "BillingMode": "PAY_PER_REQUEST",
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "gsi_pk", "AttributeType": "S"}
            ],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "GlobalSecondaryIndexes": [{
                "IndexName": "gsi1",
                "KeySchema": [{"AttributeName": "gsi_pk", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            }]
        }))
        .unwrap(),
    )
    .unwrap();
}

fn describe(db: &Database, name: &str) -> Value {
    let response = db
        .describe_table(serde_json::from_value(json!({"TableName": name})).unwrap())
        .unwrap();
    serde_json::to_value(response).unwrap()["Table"].clone()
}

fn delete(db: &Database, name: &str) -> Value {
    let response = db
        .delete_table(serde_json::from_value(json!({"TableName": name})).unwrap())
        .unwrap();
    serde_json::to_value(response).unwrap()["TableDescription"].clone()
}

#[test]
fn the_deleted_table_is_described_without_its_global_secondary_indexes() {
    let db = Database::memory().unwrap();
    table_with_an_index(&db, "Indexed");

    // The index is there to be left out: the table lists it until it is gone.
    let before = describe(&db, "Indexed");
    assert_eq!(before["GlobalSecondaryIndexes"][0]["IndexName"], "gsi1");
    assert_eq!(before["GlobalSecondaryIndexes"][0]["IndexStatus"], "ACTIVE");

    let deleted = delete(&db, "Indexed");
    assert_eq!(deleted["TableStatus"], "DELETING");
    assert_eq!(deleted["TableName"], "Indexed");
    assert!(deleted.get("GlobalSecondaryIndexes").is_none(), "{deleted}");
}

/// Only the index list was observed to be missing, so nothing else in the
/// description is taken out with it.
#[test]
fn the_rest_of_the_description_is_still_there() {
    let db = Database::memory().unwrap();
    table_with_an_index(&db, "Indexed");

    let deleted = delete(&db, "Indexed");
    assert_eq!(
        deleted["KeySchema"],
        json!([{"AttributeName": "pk", "KeyType": "HASH"}])
    );
    assert_eq!(
        deleted["BillingModeSummary"]["BillingMode"],
        "PAY_PER_REQUEST"
    );
    assert!(
        deleted["TableArn"]
            .as_str()
            .unwrap()
            .ends_with("table/Indexed")
    );
}
