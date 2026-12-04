//! The statement limit on the routes besides UpdateItem's update expression,
//! over HTTP.
//!
//! An Update inside TransactWriteItems and UpdateItem's legacy AttributeUpdates
//! are held to the limit UpdateItem holds an update expression to: what the
//! SET and ADD clauses (or the PUT and ADD actions) are given, names included,
//! may add up to 409,600 bytes. Measured in eu-west-2 and us-west-2 on
//! 30 November and 1 December 2026, where the two regions agreed.

#![cfg(feature = "http-server")]

use dynoxide::Database;
use serde_json::{Value, json};

const REFUSAL: &str = "Item size to update has exceeded the maximum allowed size";
const LIMIT: usize = 409_600;

async fn start() -> String {
    let db = Database::memory().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        dynoxide::server::serve_on(listener, db).await;
    });
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    format!("http://{addr}")
}

async fn send(url: &str, operation: &str, body: Value) -> (u16, Value) {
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

async fn table(url: &str) {
    let (status, body) = send(
        url,
        "CreateTable",
        json!({
            "TableName": "Items",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST"
        }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
}

async fn put(url: &str, item: Value) {
    let (status, body) = send(url, "PutItem", json!({"TableName": "Items", "Item": item})).await;
    assert_eq!(status, 200, "{body}");
}

async fn get(url: &str, pk: &str) -> Value {
    let (status, body) = send(
        url,
        "GetItem",
        json!({"TableName": "Items", "Key": {"pk": {"S": pk}}, "ConsistentRead": true}),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    body["Item"].clone()
}

fn assert_refused(status: u16, body: &Value) {
    assert_eq!(status, 400, "{body}");
    assert_eq!(
        body["__type"], "com.amazon.coral.validate#ValidationException",
        "{body}"
    );
    assert_eq!(body["message"], REFUSAL, "{body}");
}

#[tokio::test]
async fn a_transacted_update_is_refused_for_its_statement_and_nothing_is_written() {
    let url = start().await;
    table(&url).await;

    let transact = |pk: &'static str, padding: usize| {
        json!({"TransactItems": [
            {"Put": {"TableName": "Items", "Item": {"pk": {"S": format!("{pk}-beside")}}}},
            {"Update": {
                "TableName": "Items",
                "Key": {"pk": {"S": pk}},
                "UpdateExpression": "SET c = if_not_exists(c, :v)",
                "ExpressionAttributeValues": {":v": {"S": "p".repeat(padding)}}
            }}
        ]})
    };

    for pk in ["at", "over"] {
        put(&url, json!({"pk": {"S": pk}, "c": {"S": "x"}})).await;
    }
    // "c" (1) + padding
    let (status, body) = send(&url, "TransactWriteItems", transact("at", LIMIT - 1)).await;
    assert_eq!(status, 200, "{body}");
    assert!(get(&url, "at-beside").await.is_object());

    let (status, body) = send(&url, "TransactWriteItems", transact("over", LIMIT)).await;
    assert_refused(status, &body);
    assert!(
        get(&url, "over-beside").await.is_null(),
        "the Put beside it is not written"
    );
    assert_eq!(
        get(&url, "over").await,
        json!({"pk": {"S": "over"}, "c": {"S": "x"}})
    );
}

#[tokio::test]
async fn attribute_updates_are_refused_for_what_they_are_given() {
    let url = start().await;
    table(&url).await;

    let given = "12345678901234567890123456789012345678";
    // "b" (1) + padding + "n" (1) + the number given (20)
    let limit = LIMIT - 22;
    let update = |pk: &str, padding: usize| {
        json!({
            "TableName": "Items",
            "Key": {"pk": {"S": pk}},
            "AttributeUpdates": {
                "b": {"Action": "PUT", "Value": {"S": "p".repeat(padding)}},
                "n": {"Action": "ADD", "Value": {"N": given}}
            }
        })
    };

    for pk in ["at", "over"] {
        put(
            &url,
            json!({"pk": {"S": pk}, "n": {"N": format!("-{given}")}}),
        )
        .await;
    }
    let (status, body) = send(&url, "UpdateItem", update("at", limit)).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(get(&url, "at").await["n"], json!({"N": "0"}));

    let (status, body) = send(&url, "UpdateItem", update("over", limit + 1)).await;
    assert_refused(status, &body);
    assert_eq!(
        get(&url, "over").await,
        json!({"pk": {"S": "over"}, "n": {"N": format!("-{given}")}})
    );
}
