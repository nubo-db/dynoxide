//! What a key of `ExpressionAttributeNames` or `ExpressionAttributeValues`
//! must look like: its `#` or `:`, then one or more letters, digits or
//! underscores, in at most 255 bytes.
//!
//! Captured on DynamoDB in eu-west-2, 2026-11-29: the keys that are only a
//! prefix, hold a `-` or run to 256 bytes on GetItem and Scan, and the keys
//! without a prefix on GetItem, PutItem, UpdateItem and DeleteItem. The map is
//! checked before the expression is read, so the key is named whatever the
//! expression says. PutItem, UpdateItem and DeleteItem answer in the
//! request-validation envelope. Each case is sent over HTTP and through the
//! typed API, since the two read the values map separately.

#![cfg(feature = "http-server")]

use dynoxide::Database;
use serde_json::{Value, json};

const ENVELOPE: &str = "1 validation error detected: ";

fn request<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

/// Table `Tbl` keyed on `pk`, holding one item.
fn db() -> Database {
    let db = Database::memory().unwrap();
    db.create_table(request(json!({
        "TableName": "Tbl",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST"
    })))
    .unwrap();
    db.put_item(request(json!({
        "TableName": "Tbl",
        "Item": {"pk": {"S": "k1"}, "foo": {"S": "a"}, "bar": {"S": "b"}}
    })))
    .unwrap();
    db
}

fn names_syntax(key: &str) -> String {
    format!(r#"ExpressionAttributeNames contains invalid key: Syntax error; key: "{key}""#)
}

fn values_syntax(key: &str) -> String {
    format!(r#"ExpressionAttributeValues contains invalid key: Syntax error; key: "{key}""#)
}

fn too_long(map: &str, size: usize) -> String {
    format!(
        "{map} contains invalid key: The expression attribute map contains a key that is too \
         long; size of key: {size}"
    )
}

fn get(projection: &str, names: Value) -> (&'static str, Value) {
    (
        "GetItem",
        json!({
            "TableName": "Tbl", "Key": {"pk": {"S": "k1"}},
            "ProjectionExpression": projection, "ExpressionAttributeNames": names
        }),
    )
}

fn scan(filter: &str, values: Value) -> (&'static str, Value) {
    (
        "Scan",
        json!({
            "TableName": "Tbl", "FilterExpression": filter,
            "ExpressionAttributeValues": values
        }),
    )
}

/// The requests DynamoDB refuses, with the message it gives each.
fn refused() -> Vec<((&'static str, Value), String)> {
    let long_name = format!("#{}", "a".repeat(255));
    let long_bad_name = format!("#{}-x", "a".repeat(255));
    let long_value = format!(":{}", "a".repeat(255));
    let new_item = json!({"pk": {"S": "new"}});
    let key = json!({"pk": {"S": "k1"}});
    vec![
        (get("#", json!({"#": "foo"})), names_syntax("#")),
        (get("#a", json!({"#a-b": "foo"})), names_syntax("#a-b")),
        (
            get("#a", json!({long_name.as_str(): "foo"})),
            too_long("ExpressionAttributeNames", 256),
        ),
        (
            get("#a", json!({long_bad_name.as_str(): "foo"})),
            too_long("ExpressionAttributeNames", 258),
        ),
        (get("foo", json!({"nohash": "foo"})), names_syntax("nohash")),
        (
            scan("foo = :", json!({":": {"S": "x"}})),
            values_syntax(":"),
        ),
        (
            scan("foo = :v", json!({":a-b": {"S": "x"}})),
            values_syntax(":a-b"),
        ),
        (
            scan("foo = :v", json!({long_value.as_str(): {"S": "x"}})),
            too_long("ExpressionAttributeValues", 256),
        ),
        (
            (
                "PutItem",
                json!({
                    "TableName": "Tbl", "Item": new_item,
                    "ConditionExpression": "attribute_not_exists(pk)",
                    "ExpressionAttributeNames": {"bad": "pk"}
                }),
            ),
            format!("{ENVELOPE}{}", names_syntax("bad")),
        ),
        (
            (
                "UpdateItem",
                json!({
                    "TableName": "Tbl", "Key": key, "UpdateExpression": "SET foo = :val",
                    "ExpressionAttributeNames": {"missing_hash": "foo"},
                    "ExpressionAttributeValues": {":val": {"S": "new"}}
                }),
            ),
            format!("{ENVELOPE}{}", names_syntax("missing_hash")),
        ),
        (
            (
                "DeleteItem",
                json!({
                    "TableName": "Tbl", "Key": key,
                    "ConditionExpression": "attribute_exists(foo)",
                    "ExpressionAttributeNames": {"nope": "foo"}
                }),
            ),
            format!("{ENVELOPE}{}", names_syntax("nope")),
        ),
        (
            (
                "PutItem",
                json!({
                    "TableName": "Tbl", "Item": new_item,
                    "ConditionExpression": "attribute_not_exists(pk)",
                    "ExpressionAttributeValues": {"nocolon": {"S": "x"}}
                }),
            ),
            format!("{ENVELOPE}{}", values_syntax("nocolon")),
        ),
        (
            (
                "UpdateItem",
                json!({
                    "TableName": "Tbl", "Key": key, "UpdateExpression": "SET foo = :val",
                    "ExpressionAttributeValues": {"val": {"S": "new"}}
                }),
            ),
            format!("{ENVELOPE}{}", values_syntax("val")),
        ),
        (
            (
                "DeleteItem",
                json!({
                    "TableName": "Tbl", "Key": key, "ConditionExpression": "foo = :v",
                    "ExpressionAttributeValues": {"nocolon": {"S": "a"}}
                }),
            ),
            format!("{ENVELOPE}{}", values_syntax("nocolon")),
        ),
    ]
}

/// Requests with nothing wrong with their keys: an underscore and a digit,
/// and a key of exactly 255 bytes.
fn accepted() -> Vec<(&'static str, Value)> {
    let longest_name = format!("#{}", "a".repeat(254));
    let longest_value = format!(":{}", "a".repeat(254));
    vec![
        get("#a_1", json!({"#a_1": "foo"})),
        scan("foo = :v_1", json!({":v_1": {"S": "a"}})),
        get(&longest_name, json!({longest_name.as_str(): "foo"})),
        scan(
            &format!("foo = {longest_value}"),
            json!({longest_value.as_str(): {"S": "a"}}),
        ),
    ]
}

/// What the typed API answers: the response as JSON, or the error's message.
fn typed(db: &Database, operation: &str, body: Value) -> Result<Value, String> {
    fn settle<T: serde::Serialize>(
        result: Result<T, dynoxide::DynoxideError>,
    ) -> Result<Value, String> {
        match result {
            Ok(response) => Ok(serde_json::to_value(response).unwrap()),
            Err(err) => {
                assert_eq!(
                    err.error_type(),
                    "com.amazon.coral.validate#ValidationException",
                    "{err:?}"
                );
                Err(err.to_string())
            }
        }
    }
    match operation {
        "GetItem" => settle(db.get_item(request(body))),
        "Scan" => settle(db.scan(request(body))),
        "PutItem" => settle(db.put_item(request(body))),
        "UpdateItem" => settle(db.update_item(request(body))),
        "DeleteItem" => settle(db.delete_item(request(body))),
        other => panic!("no typed call for {other}"),
    }
}

fn assert_table_untouched(db: &Database) {
    let all = db.scan(request(json!({"TableName": "Tbl"}))).unwrap();
    assert_eq!(
        serde_json::to_value(all.items.unwrap()).unwrap(),
        json!([{"pk": {"S": "k1"}, "foo": {"S": "a"}, "bar": {"S": "b"}}])
    );
}

#[test]
fn a_malformed_or_overlong_placeholder_key_is_refused_by_the_typed_api() {
    let db = db();
    let cases = refused();
    assert_eq!(cases.len(), 14);
    for ((operation, body), want) in cases {
        assert_eq!(
            typed(&db, operation, body.clone()),
            Err(want),
            "{operation} {body}"
        );
    }
    assert_table_untouched(&db);
}

#[test]
fn a_well_formed_placeholder_key_is_accepted_by_the_typed_api() {
    let db = db();
    for (operation, body) in accepted() {
        let response = typed(&db, operation, body.clone())
            .unwrap_or_else(|message| panic!("{operation} {body}: {message}"));
        match operation {
            "GetItem" => assert_eq!(response["Item"], json!({"foo": {"S": "a"}})),
            _ => assert_eq!(response["Count"], 1),
        }
    }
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

#[tokio::test]
async fn a_malformed_or_overlong_placeholder_key_is_refused_over_http() {
    let url = start_server().await;
    for ((operation, body), want) in refused() {
        let (status, answer) = send(&url, operation, &body).await;
        assert_eq!(status, 400, "{operation} {body}: {answer}");
        assert_eq!(
            answer["__type"], "com.amazon.coral.validate#ValidationException",
            "{operation} {body}"
        );
        assert_eq!(answer["message"], want, "{operation} {body}");
    }
    let (_, all) = send(&url, "Scan", &json!({"TableName": "Tbl"})).await;
    assert_eq!(
        all["Items"],
        json!([{"pk": {"S": "k1"}, "foo": {"S": "a"}, "bar": {"S": "b"}}])
    );
}

#[tokio::test]
async fn a_well_formed_placeholder_key_is_accepted_over_http() {
    let url = start_server().await;
    for (operation, body) in accepted() {
        let (status, answer) = send(&url, operation, &body).await;
        assert_eq!(status, 200, "{operation} {body}: {answer}");
        match operation {
            "GetItem" => assert_eq!(answer["Item"], json!({"foo": {"S": "a"}})),
            _ => assert_eq!(answer["Count"], 1),
        }
    }
}
