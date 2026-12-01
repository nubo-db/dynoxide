//! The Update of a TransactWriteItems on a key that holds no item follows the
//! rule UpdateItem follows there: the item is created only when the update has
//! a value to store. An Update made only of REMOVE and DELETE clauses commits
//! with the rest of the transaction and leaves its key empty, with no index
//! entry and no stream record.
//!
//! Captured in eu-west-2 and us-west-2 on 30 November 2026, with the same
//! answers in both, the charge and the item collection metrics included.

use dynoxide::Database;
use serde_json::{Value, json};

fn request<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

/// A hash-only table `Tbl` with a stream and a global secondary index on `g`.
fn db() -> Database {
    let db = Database::memory().unwrap();
    db.create_table(request(json!({
        "TableName": "Tbl",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "g", "AttributeType": "S"}
        ],
        "GlobalSecondaryIndexes": [{
            "IndexName": "by-g",
            "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"}
        }],
        "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_AND_OLD_IMAGES"},
        "BillingMode": "PAY_PER_REQUEST"
    })))
    .unwrap();
    db
}

/// A composite-key table `Keyed` with a stream, and a local and a global
/// secondary index both keyed on the table's own key attributes, so an item
/// holding only its key would have an entry in each.
fn keyed_db() -> Database {
    let db = Database::memory().unwrap();
    db.create_table(request(json!({
        "TableName": "Keyed",
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"}
        ],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"}
        ],
        "LocalSecondaryIndexes": [{
            "IndexName": "local",
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"}
            ],
            "Projection": {"ProjectionType": "ALL"}
        }],
        "GlobalSecondaryIndexes": [{
            "IndexName": "global",
            "KeySchema": [
                {"AttributeName": "sk", "KeyType": "HASH"},
                {"AttributeName": "pk", "KeyType": "RANGE"}
            ],
            "Projection": {"ProjectionType": "ALL"}
        }],
        "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_AND_OLD_IMAGES"},
        "BillingMode": "PAY_PER_REQUEST"
    })))
    .unwrap();
    db
}

fn stored(db: &Database, pk: &str) -> Option<Value> {
    db.get_item(request(json!({
        "TableName": "Tbl", "Key": {"pk": {"S": pk}}, "ConsistentRead": true
    })))
    .unwrap()
    .item
    .map(|item| serde_json::to_value(item).unwrap())
}

fn scan_count(db: &Database, table: &str, index: Option<&str>) -> usize {
    let mut body = json!({"TableName": table});
    match index {
        Some(index) => body["IndexName"] = json!(index),
        None => body["ConsistentRead"] = json!(true),
    }
    db.scan(request(body)).unwrap().count
}

fn stream_records(db: &Database, table: &str) -> usize {
    let arn = db
        .list_streams(request(json!({"TableName": table})))
        .unwrap()
        .streams[0]
        .stream_arn
        .clone();
    let described = db
        .describe_stream(request(json!({"StreamArn": arn})))
        .unwrap();
    let shard = &described.stream_description.shards[0].shard_id;
    let iterator = db
        .get_shard_iterator(request(json!({
            "StreamArn": arn, "ShardId": shard, "ShardIteratorType": "TRIM_HORIZON"
        })))
        .unwrap()
        .shard_iterator
        .unwrap();
    db.get_records(request(json!({"ShardIterator": iterator})))
        .unwrap()
        .records
        .len()
}

/// Run a transaction, returning its response as JSON.
fn transact(db: &Database, body: Value) -> Value {
    serde_json::to_value(db.transact_write_items(request(body)).unwrap()).unwrap()
}

/// One Update on `pk` beside a Put of `witness`, which is stored only if the
/// transaction committed.
fn with_witness(pk: &str, update: Value, witness: &str) -> Value {
    let mut action = json!({"TableName": "Tbl", "Key": {"pk": {"S": pk}}});
    for (name, value) in update.as_object().unwrap() {
        action[name] = value.clone();
    }
    json!({"TransactItems": [
        {"Update": action},
        {"Put": {"TableName": "Tbl", "Item": {"pk": {"S": witness}, "marker": {"S": "committed"}}}}
    ]})
}

/// Only the witness was written: one item, no index entry, one stream record.
fn assert_only_the_witness(db: &Database, pk: &str, witness: &str) {
    assert_eq!(
        stored(db, witness),
        Some(json!({"pk": {"S": witness}, "marker": {"S": "committed"}})),
        "{pk}: the transaction did not commit"
    );
    assert_eq!(stored(db, pk), None, "{pk}: an item was created");
    assert_eq!(scan_count(db, "Tbl", None), 1, "{pk}");
    assert_eq!(
        scan_count(db, "Tbl", Some("by-g")),
        0,
        "{pk}: an index entry"
    );
    assert_eq!(stream_records(db, "Tbl"), 1, "{pk}: a stream record");
}

#[test]
fn a_remove_or_a_delete_from_a_set_commits_and_creates_nothing() {
    const UPDATES: &[(&str, &str)] = &[
        ("remove", r#"{"UpdateExpression": "REMOVE a"}"#),
        (
            "delete",
            r#"{"UpdateExpression": "DELETE a :m", "ExpressionAttributeValues": {":m": {"SS": ["x"]}}}"#,
        ),
        (
            "several",
            r#"{"UpdateExpression": "REMOVE a, b.c DELETE d :m", "ExpressionAttributeValues": {":m": {"NS": ["1"]}}}"#,
        ),
        (
            "under-a-condition-that-holds",
            r#"{"UpdateExpression": "REMOVE a", "ConditionExpression": "attribute_not_exists(pk)"}"#,
        ),
        ("an-index-key", r#"{"UpdateExpression": "REMOVE g"}"#),
    ];
    for (name, update) in UPDATES {
        let db = db();
        let update: Value = serde_json::from_str(update).unwrap();
        transact(&db, with_witness(name, update, "witness"));
        assert_only_the_witness(&db, name, "witness");
    }
}

#[test]
fn an_update_alone_in_the_transaction_creates_nothing() {
    let db = db();
    for (pk, update) in [
        ("remove", json!({"UpdateExpression": "REMOVE a"})),
        (
            "delete",
            json!({"UpdateExpression": "DELETE a :m", "ExpressionAttributeValues": {":m": {"SS": ["x"]}}}),
        ),
    ] {
        let mut action = json!({"TableName": "Tbl", "Key": {"pk": {"S": pk}}});
        for (name, value) in update.as_object().unwrap() {
            action[name] = value.clone();
        }
        transact(&db, json!({"TransactItems": [{"Update": action}]}));
        assert_eq!(stored(&db, pk), None, "{pk}");
    }
    assert_eq!(scan_count(&db, "Tbl", None), 0);
    assert_eq!(stream_records(&db, "Tbl"), 0);
}

/// Storing nothing does not excuse a reference the request leaves undefined:
/// the Update is still cancelled for it, as it is when the item exists, and
/// nothing is written. Not captured; this is the answer Dynoxide gave before.
#[test]
fn an_undefined_name_or_value_still_cancels_the_update() {
    let db = db();
    let cases = [
        (
            "undefined-value",
            json!({"UpdateExpression": "DELETE a :m"}),
            "An expression attribute value used in expression is not defined; attribute value: :m",
        ),
        (
            "undefined-nested-name",
            json!({"UpdateExpression": "REMOVE b.#c"}),
            "An expression attribute name used in the document path is not defined; attribute name: #c",
        ),
    ];
    for (pk, update, message) in cases {
        let witness = format!("{pk}-witness");
        match db.transact_write_items(request(with_witness(pk, update, &witness))) {
            Err(dynoxide::DynoxideError::TransactionCanceledException(_, reasons)) => {
                assert_eq!(reasons[0].code, "ValidationError", "{pk}");
                assert_eq!(reasons[0].message.as_deref(), Some(message), "{pk}");
                assert_eq!(reasons[1].code, "None", "{pk}");
            }
            other => panic!("{pk}: expected a cancellation, got {other:?}"),
        }
        assert_eq!(stored(&db, pk), None, "{pk}");
        assert_eq!(stored(&db, &witness), None, "{pk}");
    }
}

#[test]
fn set_or_add_still_creates_the_item_with_or_without_a_remove_beside_it() {
    let db = db();
    transact(
        &db,
        json!({"TransactItems": [
            {"Update": {
                "TableName": "Tbl", "Key": {"pk": {"S": "set"}},
                "UpdateExpression": "SET a = :v REMOVE b",
                "ExpressionAttributeValues": {":v": {"S": "v"}}
            }},
            {"Update": {
                "TableName": "Tbl", "Key": {"pk": {"S": "add"}},
                "UpdateExpression": "ADD a :m",
                "ExpressionAttributeValues": {":m": {"SS": ["x"]}}
            }}
        ]}),
    );
    assert_eq!(
        stored(&db, "set"),
        Some(json!({"pk": {"S": "set"}, "a": {"S": "v"}}))
    );
    assert_eq!(
        stored(&db, "add"),
        Some(json!({"pk": {"S": "add"}, "a": {"SS": ["x"]}}))
    );
}

#[test]
fn a_remove_on_an_item_that_exists_still_applies() {
    let db = db();
    db.put_item(request(json!({
        "TableName": "Tbl", "Item": {"pk": {"S": "k"}, "a": {"S": "x"}, "g": {"S": "i"}}
    })))
    .unwrap();
    transact(
        &db,
        json!({"TransactItems": [{"Update": {
            "TableName": "Tbl", "Key": {"pk": {"S": "k"}}, "UpdateExpression": "REMOVE a"
        }}]}),
    );
    assert_eq!(
        stored(&db, "k"),
        Some(json!({"pk": {"S": "k"}, "g": {"S": "i"}}))
    );
    assert_eq!(stream_records(&db, "Tbl"), 2);
}

#[test]
fn an_update_that_stores_nothing_is_charged_one_doubled_write_and_no_index() {
    let db = keyed_db();
    let response = transact(
        &db,
        json!({
            "TransactItems": [{"Update": {
                "TableName": "Keyed",
                "Key": {"pk": {"S": "k"}, "sk": {"S": "s"}},
                "UpdateExpression": "REMOVE a"
            }}],
            "ReturnConsumedCapacity": "INDEXES",
            "ReturnItemCollectionMetrics": "SIZE"
        }),
    );
    assert_eq!(
        response["ConsumedCapacity"],
        json!([{
            "TableName": "Keyed",
            "CapacityUnits": 2.0,
            "WriteCapacityUnits": 2.0,
            "Table": {"CapacityUnits": 2.0, "WriteCapacityUnits": 2.0}
        }])
    );
    assert_eq!(
        response["ItemCollectionMetrics"],
        json!({"Keyed": [{
            "ItemCollectionKey": {"pk": {"S": "k"}},
            "SizeEstimateRangeGB": [0.0, 1.0]
        }]})
    );
    assert_eq!(scan_count(&db, "Keyed", None), 0);
    assert_eq!(scan_count(&db, "Keyed", Some("local")), 0);
    assert_eq!(scan_count(&db, "Keyed", Some("global")), 0);
    assert_eq!(stream_records(&db, "Keyed"), 0);
}

#[test]
fn beside_a_put_the_charge_is_the_two_actions_doubled() {
    let db = db();
    let mut body = with_witness("k", json!({"UpdateExpression": "REMOVE a"}), "witness");
    body["ReturnConsumedCapacity"] = json!("TOTAL");
    let response = transact(&db, body);
    assert_eq!(
        response["ConsumedCapacity"],
        json!([{"TableName": "Tbl", "CapacityUnits": 4.0, "WriteCapacityUnits": 4.0}])
    );
}

#[cfg(feature = "http-server")]
#[tokio::test]
async fn over_http_a_remove_on_a_key_with_no_item_commits_and_creates_nothing() {
    let db = db();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { dynoxide::server::serve_on(listener, db).await });
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let call = |operation: &'static str, body: Value| {
        let url = url.clone();
        async move {
            let resp = reqwest::Client::new()
                .post(&url)
                .header("x-amz-target", format!("DynamoDB_20120810.{operation}"))
                .header("content-type", "application/x-amz-json-1.0")
                .header(
                    "authorization",
                    "AWS4-HMAC-SHA256 Credential=fakekey/20260101/us-east-1/dynamodb/aws4_request, \
                     SignedHeaders=host;x-amz-date;x-amz-target, Signature=fakesig",
                )
                .header("x-amz-date", "20260101T000000Z")
                .body(body.to_string())
                .send()
                .await
                .unwrap();
            let status = resp.status().as_u16();
            (status, resp.json::<Value>().await.unwrap_or(Value::Null))
        }
    };

    let (status, body) = call(
        "TransactWriteItems",
        with_witness("k", json!({"UpdateExpression": "REMOVE a, b.c"}), "witness"),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    for (pk, expected) in [
        ("k", json!({})),
        (
            "witness",
            json!({"Item": {"pk": {"S": "witness"}, "marker": {"S": "committed"}}}),
        ),
    ] {
        let (_, got) = call(
            "GetItem",
            json!({"TableName": "Tbl", "Key": {"pk": {"S": pk}}, "ConsistentRead": true}),
        )
        .await;
        assert_eq!(got, expected, "{pk}");
    }
}
