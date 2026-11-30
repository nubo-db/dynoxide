//! TransactWriteItems and TransactGetItems over HTTP, with request bodies
//! written out as they go on the wire.
//!
//! Each test says what its expected answer rests on: a run against DynamoDB,
//! with its regions and date, or an extension of one, or neither.

#![cfg(feature = "http-server")]

use dynoxide::Database;
use serde_json::{Value, json};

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

/// Send a body as written, so the order of an object's members is the test's.
async fn send(url: &str, operation: &str, body: String) -> (u16, Value) {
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
        .body(body)
        .send()
        .await
        .unwrap();
    let status = resp.status().as_u16();
    let text = resp.text().await.unwrap();
    (status, serde_json::from_str(&text).unwrap_or(Value::Null))
}

async fn ok(url: &str, operation: &str, body: Value) -> Value {
    let (status, out) = send(url, operation, body.to_string()).await;
    assert_eq!(status, 200, "{operation} failed: {out}");
    out
}

/// A table keyed on `pk` alone, of the given type.
async fn create_table(url: &str, name: &str, key_type: &str) {
    ok(
        url,
        "CreateTable",
        json!({
            "TableName": name,
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": key_type}],
            "BillingMode": "PAY_PER_REQUEST"
        }),
    )
    .await;
}

async fn get(url: &str, table: &str, key: Value) -> Option<Value> {
    ok(
        url,
        "GetItem",
        json!({"TableName": table, "Key": key, "ConsistentRead": true}),
    )
    .await
    .get("Item")
    .cloned()
}

// --- What a ClientRequestToken is matched on -------------------------------

const TOKEN_MISMATCH: &str = "Specified idempotent token was used with different request parameters within the idempotency window";

/// A TransactWriteItems request holding one action, under a token.
fn one_action(token: &str, action: &str) -> String {
    format!(r#"{{"ClientRequestToken":"{token}","TransactItems":[{action}]}}"#)
}

/// A Put of `item`, written as it stands, into `Tok`.
fn put(item: &str) -> String {
    format!(r#"{{"Put":{{"TableName":"Tok","Item":{item}}}}}"#)
}

/// Send `first` and then `second` under one token. The first must be applied.
async fn twice(url: &str, token: &str, first: &str, second: &str) -> (u16, Value) {
    let (status, out) = send(url, "TransactWriteItems", one_action(token, first)).await;
    assert_eq!(status, 200, "the first use failed: {out}");
    send(url, "TransactWriteItems", one_action(token, second)).await
}

fn assert_replayed(answer: (u16, Value), what: &str) {
    assert_eq!(answer, (200, json!({})), "{what}");
}

fn assert_mismatch(answer: (u16, Value), what: &str) {
    let (status, out) = answer;
    assert_eq!(status, 400, "{what}: {out}");
    assert!(
        out["__type"]
            .as_str()
            .is_some_and(|t| t.ends_with("#IdempotentParameterMismatchException")),
        "{what}: {out}"
    );
    // Which case the member's name is written in is not this file's subject.
    let message = out.get("Message").or_else(|| out.get("message"));
    assert_eq!(message, Some(&json!(TOKEN_MISMATCH)), "{what}: {out}");
}

/// The four tests below are the capture's rows, with its items: a Put under a
/// token, then the same Put with its item written another way under the same
/// token, answered 200 both times with the first item stored (captured
/// eu-west-2 and us-east-1, 2026-10-09).
#[tokio::test]
async fn a_number_set_with_a_member_respelt_replays_under_one_token() {
    let url = start().await;
    create_table(&url, "Tok", "S").await;
    let answer = twice(
        &url,
        "ns-respelt",
        &put(r#"{"pk":{"S":"i4"},"s":{"NS":["1","2"]}}"#),
        &put(r#"{"pk":{"S":"i4"},"s":{"NS":["1.0","2"]}}"#),
    )
    .await;
    assert_replayed(answer, "NS [1, 2] then [1.0, 2]");
    assert_eq!(
        get(&url, "Tok", json!({"pk": {"S": "i4"}})).await,
        Some(json!({"pk": {"S": "i4"}, "s": {"NS": ["1", "2"]}}))
    );
}

#[tokio::test]
async fn a_number_set_reordered_replays_under_one_token() {
    let url = start().await;
    create_table(&url, "Tok", "S").await;
    let answer = twice(
        &url,
        "ns-reordered",
        &put(r#"{"pk":{"S":"i3"},"s":{"NS":["1","2","10"]}}"#),
        &put(r#"{"pk":{"S":"i3"},"s":{"NS":["10","2","1"]}}"#),
    )
    .await;
    assert_replayed(answer, "NS [1, 2, 10] then [10, 2, 1]");
    assert_eq!(
        get(&url, "Tok", json!({"pk": {"S": "i3"}})).await,
        Some(json!({"pk": {"S": "i3"}, "s": {"NS": ["1", "2", "10"]}}))
    );
}

#[tokio::test]
async fn a_string_set_reordered_replays_under_one_token() {
    let url = start().await;
    create_table(&url, "Tok", "S").await;
    let answer = twice(
        &url,
        "ss-reordered",
        &put(r#"{"pk":{"S":"i2"},"s":{"SS":["a","b"]}}"#),
        &put(r#"{"pk":{"S":"i2"},"s":{"SS":["b","a"]}}"#),
    )
    .await;
    assert_replayed(answer, "SS [a, b] then [b, a]");
    assert_eq!(
        get(&url, "Tok", json!({"pk": {"S": "i2"}})).await,
        Some(json!({"pk": {"S": "i2"}, "s": {"SS": ["a", "b"]}}))
    );
}

#[tokio::test]
async fn an_item_with_its_attributes_reordered_replays_under_one_token() {
    let url = start().await;
    create_table(&url, "Tok", "S").await;
    let answer = twice(
        &url,
        "attr-reordered",
        &put(r#"{"pk":{"S":"i5"},"a":{"S":"x"},"b":{"S":"y"}}"#),
        &put(r#"{"b":{"S":"y"},"a":{"S":"x"},"pk":{"S":"i5"}}"#),
    )
    .await;
    assert_replayed(answer, "pk, a, b then b, a, pk");
    assert_eq!(
        get(&url, "Tok", json!({"pk": {"S": "i5"}})).await,
        Some(json!({"pk": {"S": "i5"}, "a": {"S": "x"}, "b": {"S": "y"}}))
    );
}

/// The capture's control row: a set with a member changed is another request
/// (captured eu-west-2 and us-east-1, 2026-10-09). The first item stays.
#[tokio::test]
async fn a_set_with_a_member_changed_is_a_mismatch_under_one_token() {
    let url = start().await;
    create_table(&url, "Tok", "S").await;
    let answer = twice(
        &url,
        "value-changed",
        &put(r#"{"pk":{"S":"i6"},"s":{"SS":["a","b"]}}"#),
        &put(r#"{"pk":{"S":"i6"},"s":{"SS":["a","c"]}}"#),
    )
    .await;
    assert_mismatch(answer, "SS [a, b] then [a, c]");
    assert_eq!(
        get(&url, "Tok", json!({"pk": {"S": "i6"}})).await,
        Some(json!({"pk": {"S": "i6"}, "s": {"SS": ["a", "b"]}}))
    );
    // And a number set whose respelling changes a member's value.
    let answer = twice(
        &url,
        "ns-changed",
        &put(r#"{"pk":{"S":"i7"},"s":{"NS":["1","2"]}}"#),
        &put(r#"{"pk":{"S":"i7"},"s":{"NS":["1.5","2"]}}"#),
    )
    .await;
    assert_mismatch(answer, "NS [1, 2] then [1.5, 2]");
}

/// Not captured, an extension of the respelt number set above: a number set
/// is matched by its members' values wherever it stands in the request, in a
/// list or a map of a Put's item and in an expression's values.
#[tokio::test]
async fn a_number_set_respelt_elsewhere_in_the_request_replays_under_one_token() {
    let url = start().await;
    create_table(&url, "Tok", "S").await;
    let update = |set: &str| {
        format!(
            r#"{{"Update":{{"TableName":"Tok","Key":{{"pk":{{"S":"u"}}}},"UpdateExpression":"SET s = :s","ExpressionAttributeValues":{{":s":{{"NS":{set}}}}}}}}}"#
        )
    };
    let check = |set: &str| {
        format!(
            r#"{{"Delete":{{"TableName":"Tok","Key":{{"pk":{{"S":"gone"}}}},"ConditionExpression":"NOT s = :s","ExpressionAttributeValues":{{":s":{{"NS":{set}}}}}}}}}"#
        )
    };
    for (token, first, second) in [
        (
            "in-a-map",
            put(r#"{"pk":{"S":"m"},"m":{"M":{"s":{"NS":["1","2"]}}}}"#),
            put(r#"{"pk":{"S":"m"},"m":{"M":{"s":{"NS":["2","1.0"]}}}}"#),
        ),
        (
            "in-a-list",
            put(r#"{"pk":{"S":"l"},"l":{"L":[{"M":{"s":{"NS":["1","2"]}}}]}}"#),
            put(r#"{"pk":{"S":"l"},"l":{"L":[{"M":{"s":{"NS":["1e0","2"]}}}]}}"#),
        ),
        (
            "an-updates-value",
            update(r#"["1","2"]"#),
            update(r#"["1.0","2"]"#),
        ),
        (
            "a-deletes-value",
            check(r#"["1","2"]"#),
            check(r#"["1.0","2"]"#),
        ),
    ] {
        assert_replayed(twice(&url, token, &first, &second).await, token);
    }
    assert_eq!(
        get(&url, "Tok", json!({"pk": {"S": "u"}})).await,
        Some(json!({"pk": {"S": "u"}, "s": {"NS": ["1", "2"]}}))
    );
}

/// Not captured for TransactWriteItems, and as it was before: a number that
/// is not a member of a set is matched as it is spelt, so `1` then `1.0` is a
/// mismatch wherever the number stands. The capture above respelt a set's
/// member and nothing else.
#[tokio::test]
async fn a_number_respelt_outside_a_set_is_a_mismatch_under_one_token() {
    let url = start().await;
    create_table(&url, "Tok", "S").await;
    create_table(&url, "Num", "N").await;
    let update = |one: &str| {
        format!(
            r#"{{"Update":{{"TableName":"Tok","Key":{{"pk":{{"S":"counter"}}}},"UpdateExpression":"ADD n :one","ExpressionAttributeValues":{{":one":{{"N":"{one}"}}}}}}}}"#
        )
    };
    let keyed =
        |pk: &str| format!(r#"{{"Put":{{"TableName":"Num","Item":{{"pk":{{"N":"{pk}"}}}}}}}}"#);
    let delete =
        |pk: &str| format!(r#"{{"Delete":{{"TableName":"Num","Key":{{"pk":{{"N":"{pk}"}}}}}}}}"#);
    for (token, first, second) in [
        (
            "an-attribute",
            put(r#"{"pk":{"S":"a"},"n":{"N":"1"}}"#),
            put(r#"{"pk":{"S":"a"},"n":{"N":"1.0"}}"#),
        ),
        (
            "in-a-list",
            put(r#"{"pk":{"S":"l"},"l":{"L":[{"N":"1"}]}}"#),
            put(r#"{"pk":{"S":"l"},"l":{"L":[{"N":"1.0"}]}}"#),
        ),
        (
            "in-a-map",
            put(r#"{"pk":{"S":"m"},"m":{"M":{"n":{"N":"1"}}}}"#),
            put(r#"{"pk":{"S":"m"},"m":{"M":{"n":{"N":"1.0"}}}}"#),
        ),
        ("an-expressions-value", update("1"), update("1.0")),
        ("a-puts-key", keyed("1"), keyed("1.0")),
        ("a-deletes-key", delete("2"), delete("2.0")),
    ] {
        assert_mismatch(twice(&url, token, &first, &second).await, token);
    }
    // Nothing was applied a second time.
    assert_eq!(
        get(&url, "Tok", json!({"pk": {"S": "counter"}})).await,
        Some(json!({"pk": {"S": "counter"}, "n": {"N": "1"}}))
    );
    assert_eq!(
        get(&url, "Tok", json!({"pk": {"S": "a"}})).await,
        Some(json!({"pk": {"S": "a"}, "n": {"N": "1"}}))
    );
}

/// Not captured, and as it was before: an action's
/// `ReturnValuesOnConditionCheckFailure` left out and then sent as `NONE` is
/// a mismatch, though the request's own two return options left out count as
/// `NONE`.
#[tokio::test]
async fn an_actions_return_mode_left_out_then_none_is_a_mismatch_under_one_token() {
    let url = start().await;
    create_table(&url, "Tok", "S").await;
    let answer = twice(
        &url,
        "mode",
        r#"{"Put":{"TableName":"Tok","Item":{"pk":{"S":"r"}}}}"#,
        r#"{"Put":{"TableName":"Tok","Item":{"pk":{"S":"r"}},"ReturnValuesOnConditionCheckFailure":"NONE"}}"#,
    )
    .await;
    assert_mismatch(answer, "left out then NONE");

    let (status, out) = send(
        &url,
        "TransactWriteItems",
        r#"{"ClientRequestToken":"options","TransactItems":[{"Put":{"TableName":"Tok","Item":{"pk":{"S":"o"}}}}]}"#.to_string(),
    )
    .await;
    assert_eq!((status, out), (200, json!({})));
    let (status, out) = send(
        &url,
        "TransactWriteItems",
        r#"{"ClientRequestToken":"options","ReturnConsumedCapacity":"NONE","ReturnItemCollectionMetrics":"NONE","TransactItems":[{"Put":{"TableName":"Tok","Item":{"pk":{"S":"o"}}}}]}"#.to_string(),
    )
    .await;
    assert_eq!((status, out), (200, json!({})));
}
