//! The condition and filter checks, as a request sent over HTTP meets them.
//!
//! `condition_operand_checks.rs`, `legacy_filter_conditions.rs` and
//! `key_condition_refusals.rs` cover each rule through the typed API. A wire
//! request is read by a different path, values included, so one request of
//! each kind is sent here to see it answered the same way. Each refused
//! request is on an operation its rule was captured on, on DynamoDB in
//! eu-west-2, 2026-11-29.

#![cfg(feature = "http-server")]

use dynoxide::Database;
use serde_json::{Value, json};

fn request<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

/// Table `Tbl` keyed on `pk` and `sk`, holding one item.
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
            {"AttributeName": "sk", "AttributeType": "S"}
        ],
        "BillingMode": "PAY_PER_REQUEST"
    })))
    .unwrap();
    db.put_item(request(json!({
        "TableName": "Tbl",
        "Item": {"pk": {"S": "p"}, "sk": {"S": "1"}, "score": {"N": "15"}, "tag": {"S": "t"}}
    })))
    .unwrap();
    db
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

/// The status and body an operation answers with.
async fn send(url: &str, operation: &str, body: &Value) -> (u16, Value) {
    let resp = reqwest::Client::new()
        .post(url)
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
    (status, resp.json().await.unwrap())
}

/// One refused request of each kind, with the message DynamoDB gives it.
fn refused() -> Vec<(&'static str, Value, String)> {
    let operand_type = "Incorrect operand type for operator or function; operator or function: <, \
                        operand type: BOOL";
    let key = json!({"pk": {"S": "p"}, "sk": {"S": "1"}});
    let on_pk = json!({"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "p"}]});
    let hundred_and_one: Vec<String> = (0..101).map(|i| format!(":v{i}")).collect();
    let mut in_values: serde_json::Map<String, Value> = hundred_and_one
        .iter()
        .map(|name| (name.clone(), json!({"N": "1"})))
        .collect();
    in_values.insert(":p".to_string(), json!({"S": "p"}));
    vec![
        (
            "PutItem",
            json!({
                "TableName": "Tbl", "Item": key, "ConditionExpression": "score < :v",
                "ExpressionAttributeValues": {":v": {"BOOL": true}}
            }),
            format!("1 validation error detected: Invalid ConditionExpression: {operand_type}"),
        ),
        (
            "Scan",
            json!({
                "TableName": "Tbl", "FilterExpression": "score < :v",
                "ExpressionAttributeValues": {":v": {"BOOL": true}}
            }),
            format!("Invalid FilterExpression: {operand_type}"),
        ),
        (
            "TransactWriteItems",
            json!({"TransactItems": [{"ConditionCheck": {
                "TableName": "Tbl", "Key": key, "ConditionExpression": "score > :v",
                "ExpressionAttributeValues": {":v": {"BOOL": true}}
            }}]}),
            "Invalid ConditionExpression: Incorrect operand type for operator or function; \
             operator or function: >, operand type: BOOL"
                .to_string(),
        ),
        (
            "DeleteItem",
            json!({"TableName": "Tbl", "Key": key, "ConditionExpression": "tag = tag"}),
            "1 validation error detected: Invalid ConditionExpression: The first operand must be \
             distinct from the remaining operands for this operator or function; operator: =, \
             first operand: [tag]"
                .to_string(),
        ),
        (
            "Query",
            json!({
                "TableName": "Tbl", "KeyConditionExpression": "pk = :p",
                "FilterExpression": "attribute_type(tag, :t)",
                "ExpressionAttributeValues": {":p": {"S": "p"}, ":t": {"S": "STRING"}}
            }),
            "Invalid FilterExpression: Invalid attribute type name found; type: STRING, valid \
             types: {S,SS,N,NS,B,BS,BOOL,NULL,L,M}"
                .to_string(),
        ),
        (
            "Query",
            json!({
                "TableName": "Tbl", "KeyConditionExpression": "pk = :p",
                "FilterExpression": format!("score IN ({})", hundred_and_one.join(", ")),
                "ExpressionAttributeValues": in_values
            }),
            "Invalid FilterExpression: The IN operator is provided with too many operands; \
             number of operands: 101"
                .to_string(),
        ),
        (
            "Scan",
            json!({"TableName": "Tbl", "ScanFilter": {"payload": {
                "ComparisonOperator": "BETWEEN",
                "AttributeValueList": [{"B": "gA=="}, {"B": "AQ=="}]
            }}}),
            "One or more parameter values were invalid: The BETWEEN condition was provided a \
             range where the lower bound is greater than the upper bound"
                .to_string(),
        ),
        (
            "Query",
            json!({
                "TableName": "Tbl", "KeyConditionExpression": "pk = :p AND sk <> :s",
                "ExpressionAttributeValues": {":p": {"S": "p"}, ":s": {"S": "1"}}
            }),
            "Invalid KeyConditionExpression: Invalid operator used in KeyConditionExpression"
                .to_string(),
        ),
        (
            "Query",
            json!({
                "TableName": "Tbl", "KeyConditionExpression": "pk = :p",
                "ExpressionAttributeValues": {":p": {"S": ""}}
            }),
            "One or more parameter values are not valid. The AttributeValue for a key attribute \
             cannot contain an empty string value. Key: pk"
                .to_string(),
        ),
        (
            "Query",
            json!({"TableName": "Tbl", "KeyConditions": {
                "pk": on_pk,
                "sk": {"ComparisonOperator": "NE", "AttributeValueList": [{"S": "1"}]}
            }}),
            "One or more parameter values were invalid: Attempted conditional constraint is not \
             an indexable operation"
                .to_string(),
        ),
    ]
}

#[tokio::test]
async fn a_refused_condition_is_refused_over_http_in_the_same_words() {
    let url = start_server().await;
    let cases = refused();
    assert_eq!(cases.len(), 10);
    for (operation, body, want) in cases {
        let (status, answer) = send(&url, operation, &body).await;
        assert_eq!(status, 400, "{operation} {body}: {answer}");
        assert_eq!(
            answer["__type"], "com.amazon.coral.validate#ValidationException",
            "{operation} {body}"
        );
        assert_eq!(answer["message"], want, "{operation} {body}");
    }
    let (_, all) = send(&url, "Scan", &json!({"TableName": "Tbl"})).await;
    assert_eq!(all["Count"], 1);
    assert_eq!(all["Items"][0]["score"], json!({"N": "15"}));
}

#[tokio::test]
async fn a_legacy_filter_in_with_27500_values_runs_over_http() {
    let url = start_server().await;
    let mut values: Vec<Value> = (0..27_499)
        .map(|i| json!({"N": (1_000 + i).to_string()}))
        .collect();
    values.push(json!({"N": "15"}));
    let (status, answer) = send(
        &url,
        "Scan",
        &json!({"TableName": "Tbl", "ScanFilter": {"score": {
            "ComparisonOperator": "IN", "AttributeValueList": values
        }}}),
    )
    .await;
    assert_eq!(status, 200, "{answer}");
    assert_eq!(answer["Count"], 1);
}

#[tokio::test]
async fn legacy_not_contains_skips_an_item_without_the_attribute_over_http() {
    let url = start_server().await;
    let not_contains = |attribute: &str| {
        json!({"TableName": "Tbl", "ScanFilter": {attribute: {
            "ComparisonOperator": "NOT_CONTAINS", "AttributeValueList": [{"S": "z"}]
        }}})
    };
    let (_, present) = send(&url, "Scan", &not_contains("tag")).await;
    assert_eq!(present["Count"], 1, "{present}");
    let (_, absent) = send(&url, "Scan", &not_contains("missing")).await;
    assert_eq!(absent["Count"], 0, "{absent}");
}
