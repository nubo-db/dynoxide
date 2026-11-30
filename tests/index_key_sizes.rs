//! The size limit on a secondary index key value, on every write path.
//!
//! DynamoDB holds an index key to the size it holds a table key of the same
//! kind: 2,048 bytes for a partition key attribute. Captured on DynamoDB in
//! eu-west-2 on 2026-11-29 for a 2,049-byte partition key of a global secondary
//! index: BatchWriteItem refuses the whole batch and UpdateItem refuses the
//! update, both in the words of `over_limit` below, and neither writes
//! anything. A 2,048-byte value is accepted and can be queried on the index.
//!
//! The capture covers a global secondary index's partition key on those two
//! operations. The other write paths share the one check, so they are held to
//! the same answer here; a sort key attribute's limit of 1,024 bytes follows
//! the table's own sort key and is not captured for an index.

use dynoxide::Database;
use dynoxide::DynoxideError;
use dynoxide::actions::execute_statement::ExecuteStatementRequest;
use serde_json::{Value, json};

const TABLE: &str = "IdxSizes";

/// A table with a global index on `gpk`, another sorted by `gsk`, and a local
/// index sorted by `lsk`.
fn make_db() -> Database {
    let db = Database::memory().unwrap();
    db.create_table(
        serde_json::from_value(json!({
            "TableName": TABLE,
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"}
            ],
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"},
                {"AttributeName": "gpk", "AttributeType": "S"},
                {"AttributeName": "gsk", "AttributeType": "B"},
                {"AttributeName": "lsk", "AttributeType": "S"}
            ],
            "GlobalSecondaryIndexes": [{
                "IndexName": "gsi1",
                "KeySchema": [{"AttributeName": "gpk", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            }, {
                "IndexName": "gsi2",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "gsk", "KeyType": "RANGE"}
                ],
                "Projection": {"ProjectionType": "KEYS_ONLY"}
            }],
            "LocalSecondaryIndexes": [{
                "IndexName": "lsi1",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "lsk", "KeyType": "RANGE"}
                ],
                "Projection": {"ProjectionType": "KEYS_ONLY"}
            }],
            "BillingMode": "PAY_PER_REQUEST"
        }))
        .unwrap(),
    )
    .unwrap();
    db
}

fn over_limit(attr: &str, actual: usize, max: usize, index: &str) -> String {
    format!(
        "One or more parameter values were invalid: Size limit exceeded for Index Key {attr} \
         Actual Size: {actual} bytes Max Size: {max} bytes IndexName: {index}"
    )
}

fn key(pk: &str) -> Value {
    json!({"pk": {"S": pk}, "sk": {"S": "s"}})
}

fn item(pk: &str, gpk_len: usize) -> Value {
    json!({"pk": {"S": pk}, "sk": {"S": "s"}, "gpk": {"S": "g".repeat(gpk_len)}})
}

fn put(db: &Database, item: Value) -> Result<(), String> {
    db.put_item(serde_json::from_value(json!({"TableName": TABLE, "Item": item})).unwrap())
        .map(|_| ())
        .map_err(|e| e.to_string())
}

fn update(db: &Database, pk: &str, attr: &str, value: Value) -> Result<(), String> {
    db.update_item(
        serde_json::from_value(json!({
            "TableName": TABLE,
            "Key": key(pk),
            "UpdateExpression": format!("SET {attr} = :v"),
            "ExpressionAttributeValues": {":v": value}
        }))
        .unwrap(),
    )
    .map(|_| ())
    .map_err(|e| e.to_string())
}

fn stored(db: &Database, pk: &str) -> Option<Value> {
    db.get_item(
        serde_json::from_value(json!({"TableName": TABLE, "Key": key(pk), "ConsistentRead": true}))
            .unwrap(),
    )
    .unwrap()
    .item
    .map(|item| serde_json::to_value(item).unwrap())
}

fn index_count(db: &Database, gpk: &str) -> usize {
    db.query(
        serde_json::from_value(json!({
            "TableName": TABLE,
            "IndexName": "gsi1",
            "KeyConditionExpression": "gpk = :g",
            "ExpressionAttributeValues": {":g": {"S": gpk}}
        }))
        .unwrap(),
    )
    .unwrap()
    .count
}

#[test]
fn put_item_refuses_an_index_partition_key_over_2048_bytes_and_stores_one_at_it() {
    let db = make_db();
    assert_eq!(
        put(&db, item("over", 2049)).unwrap_err(),
        over_limit("gpk", 2049, 2048, "gsi1")
    );
    assert_eq!(stored(&db, "over"), None);

    put(&db, item("at", 2048)).unwrap();
    assert_eq!(index_count(&db, &"g".repeat(2048)), 1);
}

#[test]
fn update_item_refuses_an_index_partition_key_over_2048_bytes_and_creates_nothing() {
    // The captured shape: the update would create the item.
    let db = make_db();
    assert_eq!(
        update(&db, "over", "gpk", json!({"S": "g".repeat(2049)})).unwrap_err(),
        over_limit("gpk", 2049, 2048, "gsi1")
    );
    assert_eq!(stored(&db, "over"), None);

    update(&db, "at", "gpk", json!({"S": "g".repeat(2048)})).unwrap();
    assert_eq!(index_count(&db, &"g".repeat(2048)), 1);
}

#[test]
fn update_item_leaves_a_stored_item_and_its_index_entry_alone_when_refused() {
    let db = make_db();
    put(
        &db,
        json!({"pk": {"S": "p"}, "sk": {"S": "s"}, "gpk": {"S": "small"}}),
    )
    .unwrap();
    let before = stored(&db, "p");

    assert_eq!(
        update(&db, "p", "gpk", json!({"S": "g".repeat(3000)})).unwrap_err(),
        over_limit("gpk", 3000, 2048, "gsi1")
    );
    assert_eq!(stored(&db, "p"), before);
    assert_eq!(index_count(&db, "small"), 1);

    // The legacy parameter goes through the same check.
    let err = db
        .update_item(
            serde_json::from_value(json!({
                "TableName": TABLE,
                "Key": key("p"),
                "AttributeUpdates": {
                    "gpk": {"Action": "PUT", "Value": {"S": "g".repeat(2049)}}
                }
            }))
            .unwrap(),
        )
        .unwrap_err();
    assert_eq!(err.to_string(), over_limit("gpk", 2049, 2048, "gsi1"));
    assert_eq!(stored(&db, "p"), before);
}

#[test]
fn an_update_that_leaves_an_oversized_index_key_alone_is_not_refused_for_it() {
    // A value stored before the index existed is only checked when an update
    // changes it, as a wrong-typed one is.
    let db = Database::memory().unwrap();
    db.create_table(
        serde_json::from_value(json!({
            "TableName": TABLE,
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"}
            ],
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"}
            ],
            "BillingMode": "PAY_PER_REQUEST"
        }))
        .unwrap(),
    )
    .unwrap();
    put(&db, item("p", 2049)).unwrap();
    db.update_table(
        serde_json::from_value(json!({
            "TableName": TABLE,
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"},
                {"AttributeName": "gpk", "AttributeType": "S"}
            ],
            "GlobalSecondaryIndexUpdates": [{"Create": {
                "IndexName": "gsi1",
                "KeySchema": [{"AttributeName": "gpk", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            }}]
        }))
        .unwrap(),
    )
    .unwrap();

    update(&db, "p", "untouched", json!({"S": "x"})).unwrap();
    assert_eq!(
        update(&db, "p", "gpk", json!({"S": "g".repeat(2050)})).unwrap_err(),
        over_limit("gpk", 2050, 2048, "gsi1")
    );
}

#[test]
fn batch_write_item_refuses_the_whole_batch_and_writes_neither_item() {
    // The captured shape: a sound item ahead of the oversized one.
    let db = make_db();
    let err = db
        .batch_write_item(
            serde_json::from_value(json!({
                "RequestItems": {TABLE: [
                    {"PutRequest": {"Item": json!({
                        "pk": {"S": "valid"}, "sk": {"S": "s"}, "gpk": {"S": "g-valid"}
                    })}},
                    {"PutRequest": {"Item": item("bad", 2049)}}
                ]}
            }))
            .unwrap(),
        )
        .unwrap_err();
    assert_eq!(err.to_string(), over_limit("gpk", 2049, 2048, "gsi1"));
    assert_eq!(stored(&db, "valid"), None);
    assert_eq!(stored(&db, "bad"), None);
    assert_eq!(index_count(&db, "g-valid"), 0);
}

#[test]
fn a_transaction_cancels_on_an_oversized_index_key_and_writes_nothing() {
    let db = make_db();
    put(
        &db,
        json!({"pk": {"S": "p"}, "sk": {"S": "s"}, "gpk": {"S": "small"}}),
    )
    .unwrap();

    let actions = [
        json!({"Put": {"TableName": TABLE, "Item": item("new", 2049)}}),
        json!({"Update": {
            "TableName": TABLE,
            "Key": key("p"),
            "UpdateExpression": "SET gpk = :v",
            "ExpressionAttributeValues": {":v": {"S": "g".repeat(2049)}}
        }}),
    ];
    for action in actions {
        let sibling = json!({"Put": {"TableName": TABLE, "Item": {
            "pk": {"S": "sibling"}, "sk": {"S": "s"}
        }}});
        let err = db
            .transact_write_items(
                serde_json::from_value(json!({"TransactItems": [sibling, action]})).unwrap(),
            )
            .unwrap_err();
        match err {
            DynoxideError::TransactionCanceledException(_, reasons) => {
                assert_eq!(reasons[0].code, "None");
                assert_eq!(reasons[1].code, "ValidationError");
                assert_eq!(
                    reasons[1].message.as_deref(),
                    Some(over_limit("gpk", 2049, 2048, "gsi1").as_str())
                );
            }
            other => panic!("expected a cancellation, got {other:?}"),
        }
        assert_eq!(stored(&db, "sibling"), None);
        assert_eq!(stored(&db, "new"), None);
        assert_eq!(index_count(&db, "small"), 1);
    }
}

#[test]
fn partiql_insert_and_update_refuse_an_oversized_index_key() {
    let db = make_db();
    let statement = |statement: &str| {
        db.execute_statement(ExecuteStatementRequest {
            statement: statement.to_string(),
            parameters: Some(vec![dynoxide::AttributeValue::S("g".repeat(2049))]),
            ..Default::default()
        })
        .map(|_| ())
        .map_err(|e| e.to_string())
    };

    assert_eq!(
        statement(&format!(
            "INSERT INTO \"{TABLE}\" VALUE {{'pk': 'new', 'sk': 's', 'gpk': ?}}"
        ))
        .unwrap_err(),
        over_limit("gpk", 2049, 2048, "gsi1")
    );
    assert_eq!(stored(&db, "new"), None);

    put(
        &db,
        json!({"pk": {"S": "p"}, "sk": {"S": "s"}, "gpk": {"S": "small"}}),
    )
    .unwrap();
    let before = stored(&db, "p");
    assert_eq!(
        statement(&format!(
            "UPDATE \"{TABLE}\" SET gpk = ? WHERE pk = 'p' AND sk = 's'"
        ))
        .unwrap_err(),
        over_limit("gpk", 2049, 2048, "gsi1")
    );
    assert_eq!(stored(&db, "p"), before);
    assert_eq!(index_count(&db, "small"), 1);
}

#[test]
fn an_import_refuses_an_oversized_index_key() {
    let db = make_db();
    let items = vec![dynoxide::item! { "pk" => "p", "sk" => "s", "gpk" => "g".repeat(2049) }];
    let err = db
        .import_items(TABLE, items, dynoxide::ImportOptions::default())
        .unwrap_err();
    assert!(
        err.to_string()
            .contains(&over_limit("gpk", 2049, 2048, "gsi1")),
        "{err}"
    );
    assert_eq!(stored(&db, "p"), None);
}

#[test]
fn a_sort_key_attribute_of_an_index_is_held_to_1024_bytes() {
    // Not captured for an index: the limit and the words follow the partition
    // key's, with the table's own sort key limit as the figure.
    let db = make_db();
    let binary = |len: usize| {
        use std::fmt::Write;
        // Base64 of `len` zero bytes.
        let mut out = String::new();
        let full = len / 3;
        for _ in 0..full {
            out.push_str("AAAA");
        }
        match len % 3 {
            1 => write!(out, "AA==").unwrap(),
            2 => write!(out, "AAA=").unwrap(),
            _ => {}
        }
        out
    };

    let with = |pk: &str, attr: &str, value: Value| {
        let mut item = key(pk);
        item[attr] = value;
        item
    };
    assert_eq!(
        put(&db, with("gsk-over", "gsk", json!({"B": binary(1025)}))).unwrap_err(),
        over_limit("gsk", 1025, 1024, "gsi2")
    );
    put(&db, with("gsk-at", "gsk", json!({"B": binary(1024)}))).unwrap();

    assert_eq!(
        put(&db, with("lsk-over", "lsk", json!({"S": "l".repeat(1025)}))).unwrap_err(),
        over_limit("lsk", 1025, 1024, "lsi1")
    );
    put(&db, with("lsk-at", "lsk", json!({"S": "l".repeat(1024)}))).unwrap();
}

#[test]
fn a_table_key_fault_and_a_wrong_typed_index_key_are_reported_first() {
    let db = make_db();
    // The table's own partition key over its limit, beside an oversized index key.
    let mut both = item("p", 2049);
    both["pk"] = json!({"S": "p".repeat(2049)});
    assert_eq!(
        put(&db, both).unwrap_err(),
        "One or more parameter values were invalid: Size of hashkey has exceeded the maximum \
         size limit of2048 bytes"
    );
    // A value of the wrong type is a type fault, whatever its length.
    let mut wrong = key("p");
    wrong["gpk"] = json!({"B": "AAAA"});
    assert!(
        put(&db, wrong)
            .unwrap_err()
            .contains("Type mismatch for Index Key gpk")
    );
}

#[cfg(feature = "http-server")]
mod over_http {
    use super::*;

    async fn start_server() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let db = make_db();
        tokio::spawn(async move {
            dynoxide::server::serve_on(listener, db).await;
        });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        url
    }

    async fn send(url: &str, operation: &str, body: Value) -> (u16, Value) {
        let response = reqwest::Client::new()
            .post(url)
            .header("x-amz-target", format!("DynamoDB_20120810.{operation}"))
            .header("content-type", "application/x-amz-json-1.0")
            .header(
                "authorization",
                "AWS4-HMAC-SHA256 Credential=fakekey/20260101/eu-west-2/dynamodb/aws4_request, \
                 SignedHeaders=host;x-amz-date;x-amz-target, Signature=fakesig",
            )
            .header("x-amz-date", "20260101T000000Z")
            .body(body.to_string())
            .send()
            .await
            .unwrap();
        let status = response.status().as_u16();
        (status, response.json().await.unwrap_or(Value::Null))
    }

    #[tokio::test]
    async fn the_three_item_writes_answer_400_with_the_captured_message() {
        let url = start_server().await;
        let requests = [
            (
                "PutItem",
                json!({"TableName": TABLE, "Item": item("a", 2049)}),
            ),
            (
                "UpdateItem",
                json!({
                    "TableName": TABLE,
                    "Key": key("b"),
                    "UpdateExpression": "SET gpk = :g",
                    "ExpressionAttributeValues": {":g": {"S": "g".repeat(2049)}}
                }),
            ),
            (
                "BatchWriteItem",
                json!({"RequestItems": {TABLE: [{"PutRequest": {"Item": item("c", 2049)}}]}}),
            ),
        ];
        for (operation, body) in requests {
            let (status, answer) = send(&url, operation, body).await;
            assert_eq!(status, 400, "{operation}");
            assert_eq!(
                answer["__type"], "com.amazon.coral.validate#ValidationException",
                "{operation}"
            );
            assert_eq!(
                answer["message"],
                over_limit("gpk", 2049, 2048, "gsi1"),
                "{operation}"
            );
        }
        let (status, scan) = send(&url, "Scan", json!({"TableName": TABLE})).await;
        assert_eq!((status, &scan["Count"]), (200, &json!(0)));
    }
}
