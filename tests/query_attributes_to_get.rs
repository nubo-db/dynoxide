//! A Query's legacy `AttributesToGet` list must name at least one attribute.
//!
//! Captured on a Query of a global secondary index through `KeyConditions` on
//! DynamoDB in eu-west-2, 2026-11-29. Dynoxide accepted an empty list and
//! returned each item with no attributes.

#![cfg(feature = "http-server")]

use dynoxide::Database;
use dynoxide::actions::query::QueryRequest;
use serde_json::{Value, json};

const EMPTY_LIST: &str = "1 validation error detected: Value at 'AttributesToGet' failed to \
    satisfy constraint: Member must have length greater than or equal to 1";

fn request<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

/// Table `Tbl` keyed on `pk` and `sk`, with a global secondary index `gsi1`
/// on `gsipk` that projects `kept`, holding one item.
fn db() -> Database {
    let db = Database::memory().unwrap();
    db.create_table(request(json!({
        "TableName": "Tbl",
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"}
        ],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
            {"AttributeName": "gsipk", "AttributeType": "S"}
        ],
        "GlobalSecondaryIndexes": [{
            "IndexName": "gsi1",
            "KeySchema": [{"AttributeName": "gsipk", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": ["kept"]}
        }],
        "BillingMode": "PAY_PER_REQUEST"
    })))
    .unwrap();
    db.put_item(request(json!({
        "TableName": "Tbl",
        "Item": {
            "pk": {"S": "ITEM#1"}, "sk": {"S": "S1"}, "gsipk": {"S": "BUCKET#A"},
            "kept": {"S": "kept-value"}, "dropped": {"S": "excluded-value"}
        }
    })))
    .unwrap();
    db
}

/// A Query of the index, or of the table, through `KeyConditions`.
fn query(index: bool, attributes_to_get: Value) -> Value {
    let mut query = if index {
        json!({
            "TableName": "Tbl", "IndexName": "gsi1",
            "KeyConditions": {"gsipk": {
                "ComparisonOperator": "EQ", "AttributeValueList": [{"S": "BUCKET#A"}]
            }}
        })
    } else {
        json!({
            "TableName": "Tbl",
            "KeyConditions": {"pk": {
                "ComparisonOperator": "EQ", "AttributeValueList": [{"S": "ITEM#1"}]
            }}
        })
    };
    query["AttributesToGet"] = attributes_to_get;
    query
}

#[test]
fn a_query_built_in_code_with_an_empty_attributes_to_get_is_refused() {
    let db = db();
    for index in [true, false] {
        // Built field by field, so nothing but `execute` has looked at it.
        let mut built: QueryRequest = request(query(index, json!(["kept"])));
        built.attributes_to_get = Some(Vec::new());
        let err = db.query(built).unwrap_err();
        assert_eq!(
            err.error_type(),
            "com.amazon.coral.validate#ValidationException"
        );
        assert_eq!(err.to_string(), EMPTY_LIST, "index: {index}");
    }
}

#[test]
fn a_query_with_attributes_to_get_returns_those_attributes() {
    let db = db();
    let got = db.query(request(query(true, json!(["kept"])))).unwrap();
    assert_eq!(
        serde_json::to_value(got.items.unwrap()).unwrap(),
        json!([{"kept": {"S": "kept-value"}}])
    );
    let err = db
        .query(request(query(true, json!(["kept", "kept"]))))
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "One or more parameter values were invalid: Duplicate value in attribute name: kept"
    );
}

async fn start_server() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let db = db();
    tokio::spawn(async move {
        dynoxide::server::serve_on(listener, db).await;
    });
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    url
}

/// The status and body a Query answers with.
async fn send(url: &str, body: &Value) -> (u16, Value) {
    let resp = reqwest::Client::new()
        .post(url)
        .header("x-amz-target", "DynamoDB_20120810.Query")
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
    (status, resp.json().await.unwrap())
}

#[tokio::test]
async fn a_query_sent_with_an_empty_attributes_to_get_is_refused() {
    let url = start_server().await;
    for index in [true, false] {
        let (status, body) = send(&url, &query(index, json!([]))).await;
        assert_eq!(status, 400, "{body}");
        assert_eq!(
            body["__type"],
            "com.amazon.coral.validate#ValidationException"
        );
        assert_eq!(body["message"], EMPTY_LIST, "index: {index}");
    }
    let (status, body) = send(&url, &query(true, json!(["kept"]))).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["Items"], json!([{"kept": {"S": "kept-value"}}]));
}
