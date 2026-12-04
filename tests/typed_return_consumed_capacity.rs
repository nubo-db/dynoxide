//! An unrecognised `ReturnConsumedCapacity` on a request built in Rust is
//! refused as the same request sent over HTTP is, in the same words, by every
//! operation that takes the parameter on one item or a batch of them.
//!
//! The request decoder refuses the value as it reads a body, so the typed
//! `Database` methods, which take a request already built, check it again in
//! the operation itself. GetItem, PutItem, UpdateItem, DeleteItem and Query
//! used to skip that check and served the request.

#![cfg(feature = "http-server")]

use dynoxide::Database;
use serde_json::{Value, json};

const BAD: &str = "TOTALS";

fn request<T: serde::de::DeserializeOwned>(value: &Value) -> T {
    serde_json::from_value(value.clone()).unwrap()
}

fn create_table() -> Value {
    json!({
        "TableName": "Tbl",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST"
    })
}

fn setup() -> Database {
    let db = Database::memory().unwrap();
    db.create_table(request(&create_table())).unwrap();
    db.put_item(request(
        &json!({"TableName": "Tbl", "Item": {"pk": {"S": "a"}}}),
    ))
    .unwrap();
    db
}

/// Each operation, and its request with a valid `ReturnConsumedCapacity` to
/// set to `BAD`.
fn requests() -> Vec<(&'static str, Value)> {
    let key = json!({"pk": {"S": "a"}});
    vec![
        ("GetItem", json!({"TableName": "Tbl", "Key": key})),
        (
            "PutItem",
            json!({"TableName": "Tbl", "Item": {"pk": {"S": "b"}}}),
        ),
        (
            "UpdateItem",
            json!({
                "TableName": "Tbl", "Key": key,
                "UpdateExpression": "SET n = :v",
                "ExpressionAttributeValues": {":v": {"N": "1"}}
            }),
        ),
        ("DeleteItem", json!({"TableName": "Tbl", "Key": key})),
        (
            "Query",
            json!({
                "TableName": "Tbl",
                "KeyConditionExpression": "pk = :p",
                "ExpressionAttributeValues": {":p": {"S": "a"}}
            }),
        ),
        ("Scan", json!({"TableName": "Tbl"})),
        // A legacy `Expected` puts PutItem and DeleteItem on the older
        // validation layer.
        (
            "PutItem",
            json!({
                "TableName": "Tbl", "Item": {"pk": {"S": "e"}},
                "Expected": {"pk": {"Exists": false}}
            }),
        ),
        (
            "DeleteItem",
            json!({
                "TableName": "Tbl", "Key": {"pk": {"S": "e"}},
                "Expected": {"n": {"Exists": false}}
            }),
        ),
        (
            "BatchGetItem",
            json!({"RequestItems": {"Tbl": {"Keys": [key]}}}),
        ),
        (
            "BatchWriteItem",
            json!({"RequestItems": {"Tbl": [{"PutRequest": {"Item": {"pk": {"S": "c"}}}}]}}),
        ),
        (
            "TransactGetItems",
            json!({"TransactItems": [{"Get": {"TableName": "Tbl", "Key": key}}]}),
        ),
        (
            "TransactWriteItems",
            json!({"TransactItems": [{"Put": {"TableName": "Tbl", "Item": {"pk": {"S": "d"}}}}]}),
        ),
    ]
}

/// What the typed `Database` method answers for `body` with
/// `ReturnConsumedCapacity` set to `mode`: the error's message, or `None`
/// when it is served.
fn typed(db: &Database, operation: &str, body: &Value, mode: &str) -> Option<String> {
    let mode = Some(mode.to_string());
    macro_rules! call {
        ($method:ident, $ty:ty) => {{
            let mut req: $ty = request(body);
            req.return_consumed_capacity = mode;
            db.$method(req).err().map(|e| e.to_string())
        }};
    }
    use dynoxide::actions::*;
    match operation {
        "GetItem" => call!(get_item, get_item::GetItemRequest),
        "PutItem" => call!(put_item, put_item::PutItemRequest),
        "UpdateItem" => call!(update_item, update_item::UpdateItemRequest),
        "DeleteItem" => call!(delete_item, delete_item::DeleteItemRequest),
        "Query" => call!(query, query::QueryRequest),
        "Scan" => call!(scan, scan::ScanRequest),
        "BatchGetItem" => call!(batch_get_item, batch_get_item::BatchGetItemRequest),
        "BatchWriteItem" => call!(batch_write_item, batch_write_item::BatchWriteItemRequest),
        "TransactGetItems" => call!(
            transact_get_items,
            transact_get_items::TransactGetItemsRequest
        ),
        "TransactWriteItems" => {
            call!(
                transact_write_items,
                transact_write_items::TransactWriteItemsRequest
            )
        }
        other => panic!("no typed call for {other}"),
    }
}

/// [`typed`] for the five operations on one table, with the table name set to
/// `name` after the request is built, since the decoder would refuse it.
fn typed_named(db: &Database, operation: &str, body: &Value, name: &str) -> Option<String> {
    let mode = Some(BAD.to_string());
    macro_rules! call {
        ($method:ident, $ty:ty) => {{
            let mut req: $ty = request(body);
            req.table_name = name.to_string();
            req.return_consumed_capacity = mode;
            db.$method(req).err().map(|e| e.to_string())
        }};
    }
    use dynoxide::actions::*;
    match operation {
        "GetItem" => call!(get_item, get_item::GetItemRequest),
        "PutItem" => call!(put_item, put_item::PutItemRequest),
        "UpdateItem" => call!(update_item, update_item::UpdateItemRequest),
        "DeleteItem" => call!(delete_item, delete_item::DeleteItemRequest),
        "Query" => call!(query, query::QueryRequest),
        other => panic!("no named typed call for {other}"),
    }
}

async fn start() -> String {
    let db = setup();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        dynoxide::server::serve_on(listener, db).await;
    });
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    format!("http://{addr}")
}

async fn over_http(url: &str, operation: &str, body: &Value) -> (u16, Value) {
    let resp = reqwest::Client::new()
        .post(url)
        .header("x-amz-target", format!("DynamoDB_20120810.{operation}"))
        .header("content-type", "application/x-amz-json-1.0")
        .header(
            "authorization",
            "AWS4-HMAC-SHA256 Credential=fakekey/20260101/us-east-1/dynamodb/aws4_request, SignedHeaders=host;x-amz-date;x-amz-target, Signature=fakesig",
        )
        .header("x-amz-date", "20260101T000000Z")
        .body(body.to_string())
        .send()
        .await
        .unwrap();
    let status = resp.status().as_u16();
    let text = resp.text().await.unwrap();
    (status, serde_json::from_str(&text).unwrap_or(Value::Null))
}

#[tokio::test]
async fn a_typed_request_is_refused_as_the_same_request_over_http() {
    let url = start().await;
    let db = setup();
    let cases = requests();
    assert_eq!(cases.len(), 12);
    let mut differ = Vec::new();
    for (operation, body) in &cases {
        let mut sent = body.clone();
        sent["ReturnConsumedCapacity"] = BAD.into();
        let (status, wire) = over_http(&url, operation, &sent).await;
        assert_eq!(status, 400, "{operation}: {wire}");
        assert_eq!(
            wire["__type"], "com.amazon.coral.validate#ValidationException",
            "{operation}"
        );
        let wire = wire["message"].as_str().unwrap().to_owned();
        assert!(
            wire.contains("at 'returnConsumedCapacity' failed to satisfy constraint"),
            "{operation}: {wire}"
        );

        let typed = typed(&db, operation, body, BAD);
        if typed.as_deref() != Some(wire.as_str()) {
            differ.push(format!("{operation}: typed {typed:?}, over HTTP {wire:?}"));
        }
    }
    assert!(differ.is_empty(), "{}", differ.join("\n"));
}

/// A table name that breaks a constraint is reported beside the mode, or
/// instead of it, in the same order and words as over HTTP.
#[tokio::test]
async fn a_bad_table_name_beside_the_mode_reads_the_same_both_ways() {
    let url = start().await;
    let db = setup();
    let mut differ = Vec::new();
    let mut checked = 0;
    for (operation, body) in requests().into_iter().take(5) {
        for name in ["a!", "", "Missing"] {
            let mut sent = body.clone();
            sent["TableName"] = name.into();
            sent["ReturnConsumedCapacity"] = BAD.into();
            let (status, wire) = over_http(&url, operation, &sent).await;
            assert_eq!(status, 400, "{operation} {name:?}: {wire}");
            let wire = wire["message"].as_str().unwrap().to_owned();
            let typed = typed_named(&db, operation, &body, name);
            checked += 1;
            if typed.as_deref() != Some(wire.as_str()) {
                differ.push(format!(
                    "{operation} {name:?}: typed {typed:?}, over HTTP {wire:?}"
                ));
            }
        }
    }
    assert_eq!(checked, 15);
    assert!(differ.is_empty(), "{}", differ.join("\n"));
}

/// A Query whose index name breaks a constraint lists that fault ahead of
/// the mode, after any table name fault, as over HTTP.
#[tokio::test]
async fn a_query_index_name_fault_beside_the_mode_reads_the_same_both_ways() {
    let url = start().await;
    let db = setup();
    let query = requests()
        .into_iter()
        .find(|(operation, _)| *operation == "Query")
        .unwrap()
        .1;
    let mut differ = Vec::new();
    let mut checked = 0;
    for name in ["Tbl", "a!"] {
        let mut sent = query.clone();
        sent["IndexName"] = "ab".into();
        sent["TableName"] = name.into();
        sent["ReturnConsumedCapacity"] = BAD.into();
        let (status, wire) = over_http(&url, "Query", &sent).await;
        assert_eq!(status, 400, "{name}: {wire}");
        let wire = wire["message"].as_str().unwrap().to_owned();
        assert!(
            wire.contains("'indexName'") || wire.contains("'IndexName'"),
            "{name}: {wire}"
        );
        // Built with a valid request, then given the names the decoder
        // would refuse.
        let mut req: dynoxide::actions::query::QueryRequest = request(&query);
        req.table_name = name.to_string();
        req.index_name = Some("ab".to_string());
        req.return_consumed_capacity = Some(BAD.to_string());
        let typed = db.query(req).err().map(|e| e.to_string());
        checked += 1;
        if typed.as_deref() != Some(wire.as_str()) {
            differ.push(format!("{name}: typed {typed:?}, over HTTP {wire:?}"));
        }
    }
    assert_eq!(checked, 2);
    assert!(differ.is_empty(), "{}", differ.join("\n"));
}

#[test]
fn the_modes_dynamodb_accepts_are_still_served() {
    let db = setup();
    for mode in ["INDEXES", "TOTAL", "NONE"] {
        for (operation, body) in requests() {
            assert_eq!(
                typed(&db, operation, &body, mode),
                None,
                "{operation} {mode}"
            );
        }
    }
}
