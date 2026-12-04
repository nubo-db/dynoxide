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

/// An Update's ADD operand respelt is the same request: `1` then `1.0`, `1.0`
/// then `1`, and `1` then `1e0` replay, and `1` then `2` does not, as DynamoDB
/// answered in eu-west-2 and us-west-2 on 30 November 2026. The counter is
/// added to once.
#[tokio::test]
async fn an_updates_number_value_respelt_replays_under_one_token() {
    let url = start().await;
    create_table(&url, "Tok", "S").await;
    let add = |pk: &str, amount: &str| {
        format!(
            r#"{{"Update":{{"TableName":"Tok","Key":{{"pk":{{"S":"{pk}"}}}},"UpdateExpression":"ADD n :amount","ExpressionAttributeValues":{{":amount":{{"N":"{amount}"}}}}}}}}"#
        )
    };
    for (pk, first, second) in [("a", "1", "1.0"), ("b", "1.0", "1"), ("c", "1", "1e0")] {
        let token = format!("respelt-{pk}");
        let answer = twice(&url, &token, &add(pk, first), &add(pk, second)).await;
        assert_replayed(answer, &token);
        assert_eq!(
            get(&url, "Tok", json!({"pk": {"S": pk}})).await,
            Some(json!({"pk": {"S": pk}, "n": {"N": "1"}})),
            "{token}"
        );
    }
    let answer = twice(&url, "changed", &add("d", "1"), &add("d", "2")).await;
    assert_mismatch(answer, "1 then 2");
    assert_eq!(
        get(&url, "Tok", json!({"pk": {"S": "d"}})).await,
        Some(json!({"pk": {"S": "d"}, "n": {"N": "1"}}))
    );
}

/// Not captured for these places, and as it was before: a number that is not
/// a member of a set, and not one of an Update's expression values, is
/// matched as it is spelt, so `1` then `1.0` is a mismatch.
#[tokio::test]
async fn a_number_respelt_outside_a_set_is_a_mismatch_under_one_token() {
    let url = start().await;
    create_table(&url, "Tok", "S").await;
    create_table(&url, "Num", "N").await;
    let check = |n: &str| {
        format!(
            r#"{{"ConditionCheck":{{"TableName":"Tok","Key":{{"pk":{{"S":"a"}}}},"ConditionExpression":"n = :n","ExpressionAttributeValues":{{":n":{{"N":"{n}"}}}}}}}}"#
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
        ("a-condition-checks-value", check("1"), check("1.0")),
        ("a-puts-key", keyed("1"), keyed("1.0")),
        ("a-deletes-key", delete("2"), delete("2.0")),
    ] {
        assert_mismatch(twice(&url, token, &first, &second).await, token);
    }
    // Nothing was applied a second time.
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

// --- TransactGetItems: what comes back -------------------------------------

/// Run on DynamoDB in eu-west-2, 2026-11-29, on a table keyed on a partition
/// key alone: a projection returns what it names and nothing else, the key
/// included. The second request, which names the key and gets it back as it
/// would any other attribute, was not part of that run.
#[tokio::test]
async fn a_transact_get_projection_returns_only_what_it_names() {
    let url = start().await;
    create_table(&url, "Proj", "S").await;
    ok(
        &url,
        "PutItem",
        json!({"TableName": "Proj", "Item": {
            "pk": {"S": "p"},
            "a": {"M": {"b": {"S": "vb"}, "c": {"S": "vc"}}},
            "x": {"S": "vx"}, "y": {"S": "vy"}
        }}),
    )
    .await;
    let get = |projection: &str| {
        json!({"TransactItems": [{"Get": {
            "TableName": "Proj", "Key": {"pk": {"S": "p"}},
            "ProjectionExpression": projection
        }}]})
    };
    assert_eq!(
        ok(&url, "TransactGetItems", get("a.b, x")).await,
        json!({"Responses": [{"Item": {"a": {"M": {"b": {"S": "vb"}}}, "x": {"S": "vx"}}}]})
    );
    assert_eq!(
        ok(&url, "TransactGetItems", get("x, pk")).await,
        json!({"Responses": [{"Item": {"pk": {"S": "p"}, "x": {"S": "vx"}}}]})
    );
}

/// Write `count` items of one short key and one 390 KB string into `Big`, and
/// return a TransactGetItems request for all of them. Each item is 399,372
/// bytes as DynamoDB counts an item.
async fn big_gets(url: &str, count: usize) -> Value {
    let filler = "x".repeat(390 * 1024);
    let mut gets = Vec::new();
    for i in 0..count {
        let pk = format!("big-{i:02}");
        ok(
            url,
            "PutItem",
            json!({"TableName": "Big", "Item": {"pk": {"S": pk}, "data": {"S": filler}}}),
        )
        .await;
        gets.push(json!({"Get": {"TableName": "Big", "Key": {"pk": {"S": pk}}}}));
    }
    json!({"TransactItems": gets})
}

/// Run on DynamoDB in eu-west-2, 2026-11-29: ten items of 399,372 bytes
/// (3,993,720 in all) come back whole, and eleven (4,393,092) are refused
/// with a `ValidationException` and no cancellation reasons.
#[tokio::test]
async fn a_transact_get_of_more_than_4mb_is_refused() {
    let url = start().await;
    create_table(&url, "Big", "S").await;
    let request = big_gets(&url, 11).await;

    let ten = json!({"TransactItems": request["TransactItems"].as_array().unwrap()[..10]});
    let out = ok(&url, "TransactGetItems", ten).await;
    let responses = out["Responses"].as_array().unwrap();
    assert_eq!(responses.len(), 10);
    for response in responses {
        assert_eq!(
            response["Item"]["data"]["S"].as_str().map(str::len),
            Some(390 * 1024)
        );
    }

    let (status, out) = send(&url, "TransactGetItems", request.to_string()).await;
    assert_eq!(status, 400, "{out}");
    assert_eq!(
        out,
        json!({
            "__type": "com.amazon.coral.validate#ValidationException",
            "message": "Payload in response is too large."
        })
    );
}

// --- TransactWriteItems: the reasons and the metrics -----------------------

/// A cancelled TransactWriteItems: its body, and its reasons as
/// `(Code, Message)`.
async fn cancelled(url: &str, body: Value) -> (Value, Vec<(String, Option<String>)>) {
    let (status, out) = send(url, "TransactWriteItems", body.to_string()).await;
    assert_eq!(status, 400, "expected a cancellation, got {out}");
    assert!(
        out["__type"]
            .as_str()
            .is_some_and(|t| t.ends_with("#TransactionCanceledException")),
        "{out}"
    );
    let reasons = out["CancellationReasons"]
        .as_array()
        .unwrap_or_else(|| panic!("no reasons: {out}"))
        .iter()
        .map(|r| {
            assert!(r.get("Item").is_none(), "{r}");
            (
                r["Code"].as_str().unwrap().to_string(),
                r.get("Message").and_then(Value::as_str).map(str::to_string),
            )
        })
        .collect();
    (out, reasons)
}

/// Run on DynamoDB in eu-west-2, 2026-11-29, against a table keyed on a string
/// `pk`: a Delete whose key is a number cancels the transaction with the
/// schema-mismatch reason, and the action beside it is reported `None`, though
/// its own condition fails or its own update is refused.
#[tokio::test]
async fn a_key_schema_mismatch_is_the_only_reason_reported() {
    let url = start().await;
    create_table(&url, "Keyed", "S").await;
    ok(
        &url,
        "PutItem",
        json!({"TableName": "Keyed", "Item": {"pk": {"S": "typed"}, "val": {"S": "not-a-number"}}}),
    )
    .await;
    let failing_check = json!({"ConditionCheck": {
        "TableName": "Keyed",
        "Key": {"pk": {"S": "absent-target"}},
        "ConditionExpression": "attribute_exists(pk)"
    }});
    let refused_update = json!({"Update": {
        "TableName": "Keyed",
        "Key": {"pk": {"S": "typed"}},
        "UpdateExpression": "ADD val :inc",
        "ExpressionAttributeValues": {":inc": {"N": "1"}}
    }});
    let wrong_key_delete = json!({"Delete": {"TableName": "Keyed", "Key": {"pk": {"N": "1"}}}});
    let mismatch = (
        "ValidationError".to_string(),
        Some("The provided key element does not match the schema".to_string()),
    );
    let none = ("None".to_string(), None);

    for (actions, expected, summary) in [
        (
            json!([failing_check, wrong_key_delete]),
            vec![none.clone(), mismatch.clone()],
            "[None, ValidationError]",
        ),
        (
            json!([wrong_key_delete, failing_check]),
            vec![mismatch.clone(), none.clone()],
            "[ValidationError, None]",
        ),
        (
            json!([refused_update, wrong_key_delete]),
            vec![none.clone(), mismatch.clone()],
            "[None, ValidationError]",
        ),
    ] {
        let (out, reasons) = cancelled(&url, json!({"TransactItems": actions})).await;
        assert_eq!(reasons, expected, "{out}");
        assert_eq!(
            out["Message"],
            format!(
                "Transaction cancelled, please refer cancellation reasons for specific reasons {summary}"
            )
        );
    }
    assert_eq!(
        get(&url, "Keyed", json!({"pk": {"S": "typed"}})).await,
        Some(json!({"pk": {"S": "typed"}, "val": {"S": "not-a-number"}}))
    );
}

/// A table keyed on `pk` and `sk` with one local secondary index on `alt`.
async fn create_lsi_table(url: &str, name: &str) {
    ok(
        url,
        "CreateTable",
        json!({
            "TableName": name,
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"}
            ],
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"},
                {"AttributeName": "alt", "AttributeType": "S"}
            ],
            "LocalSecondaryIndexes": [{
                "IndexName": "alt-index",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "alt", "KeyType": "RANGE"}
                ],
                "Projection": {"ProjectionType": "ALL"}
            }],
            "BillingMode": "PAY_PER_REQUEST"
        }),
    )
    .await;
}

fn lsi_put(pk: &str) -> Value {
    json!({"Put": {
        "TableName": "Lsi",
        "Item": {"pk": {"S": pk}, "sk": {"S": "1"}, "alt": {"S": "a"}}
    }})
}

/// Run on DynamoDB in eu-west-2, 2026-11-29: a committed Put into a table
/// with a local secondary index, asked for `SIZE`, reports the collection it
/// wrote to under the table's name. Left out, or `NONE`, there is nothing.
#[tokio::test]
async fn a_committed_transaction_returns_item_collection_metrics_for_size() {
    let url = start().await;
    create_lsi_table(&url, "Lsi").await;
    assert_eq!(
        ok(
            &url,
            "TransactWriteItems",
            json!({"ReturnItemCollectionMetrics": "SIZE", "TransactItems": [lsi_put("free")]}),
        )
        .await,
        json!({"ItemCollectionMetrics": {"Lsi": [{
            "ItemCollectionKey": {"pk": {"S": "free"}},
            "SizeEstimateRangeGB": [0.0, 1.0]
        }]}})
    );
    assert_eq!(
        ok(
            &url,
            "TransactWriteItems",
            json!({"ReturnItemCollectionMetrics": "NONE", "TransactItems": [lsi_put("none")]}),
        )
        .await,
        json!({})
    );
    assert_eq!(
        ok(
            &url,
            "TransactWriteItems",
            json!({"TransactItems": [lsi_put("left-out")]}),
        )
        .await,
        json!({})
    );
}

/// Run on DynamoDB in eu-west-2, 2026-11-29: a cancelled transaction that
/// asked for `SIZE` and for capacity carries neither, only its reasons.
#[tokio::test]
async fn a_cancelled_transaction_carries_no_metrics_and_no_capacity() {
    let url = start().await;
    create_lsi_table(&url, "Lsi").await;
    let (out, reasons) = cancelled(
        &url,
        json!({
            "ReturnItemCollectionMetrics": "SIZE",
            "ReturnConsumedCapacity": "TOTAL",
            "TransactItems": [
                lsi_put("would-write"),
                {"ConditionCheck": {
                    "TableName": "Lsi",
                    "Key": {"pk": {"S": "absent"}, "sk": {"S": "1"}},
                    "ConditionExpression": "attribute_exists(pk)"
                }}
            ]
        }),
    )
    .await;
    assert_eq!(
        reasons,
        [
            ("None".to_string(), None),
            (
                "ConditionalCheckFailed".to_string(),
                Some("The conditional request failed".to_string())
            )
        ]
    );
    let mut members: Vec<&String> = out.as_object().unwrap().keys().collect();
    members.sort();
    assert_eq!(
        members,
        ["CancellationReasons", "Message", "__type"],
        "{out}"
    );
    assert_eq!(
        get(
            &url,
            "Lsi",
            json!({"pk": {"S": "would-write"}, "sk": {"S": "1"}})
        )
        .await,
        None
    );
}

// --- TransactWriteItems: which fault is reported ---------------------------

/// Three kinds of fault are looked for in every action before any action's
/// own checks run, so one in a later action is reported ahead of a syntax
/// error in an earlier one: a value refused as the request is read, a
/// `ReturnValuesOnConditionCheckFailure` outside its values, and a table name
/// outside its pattern. DynamoDB checking a request's member constraints
/// before it reads any further was captured (us-east-1 and eu-west-2,
/// 2026-10-09), but none of these three pairings was, and each answers as it
/// did before actions were checked one at a time.
#[tokio::test]
async fn three_kinds_of_fault_in_a_later_action_come_before_an_earlier_actions_own() {
    let url = start().await;
    let syntax_error =
        r#"{"Put":{"TableName":"Absent","Item":{"pk":{"S":"a"}},"ConditionExpression":"a = = b"}}"#;
    let refused = |later: &'static str| {
        let url = url.clone();
        async move {
            let body = format!(r#"{{"TransactItems":[{syntax_error},{later}]}}"#);
            let (status, out) = send(&url, "TransactWriteItems", body).await;
            assert_eq!(status, 400, "{out}");
            out.get("message")
                .or_else(|| out.get("Message"))
                .and_then(Value::as_str)
                .unwrap_or_else(|| panic!("no message: {out}"))
                .to_string()
        }
    };
    // On its own the earlier action is refused for its syntax.
    assert!(
        refused(r#"{"Put":{"TableName":"Absent","Item":{"pk":{"S":"b"}}}}"#)
            .await
            .starts_with("Invalid ConditionExpression: Syntax error;")
    );
    assert_eq!(
        refused(r#"{"Put":{"TableName":"Absent","Item":{"pk":{"S":"b"},"n":{"N":"abc"}}}}"#).await,
        "The parameter cannot be converted to a numeric value: abc"
    );
    assert_eq!(
        refused(
            r#"{"Put":{"TableName":"Absent","Item":{"pk":{"S":"b"}},"ReturnValuesOnConditionCheckFailure":"BOGUS"}}"#
        )
        .await,
        "1 validation error detected: Value 'BOGUS' at \
         'transactItems.2.member.put.returnValuesOnConditionCheckFailure' failed to satisfy \
         constraint: Member must satisfy enum value set: [ALL_OLD, NONE]"
    );
    assert!(
        refused(r#"{"Put":{"TableName":"no!","Item":{"pk":{"S":"b"}}}}"#)
            .await
            .contains("'transactItems.2.member.put.tableName' failed to satisfy constraint")
    );
}

/// Given in place of a number, a `{"NULL": false}` in place of the number
/// value, which the JSON reader refuses too.
const NULL_FALSE: &str = "NULL false";

/// Every number `"7777"` in `value` given as `number` instead, or as
/// `{"NULL": false}` when `number` is [`NULL_FALSE`].
fn renumber(value: &mut dynoxide::AttributeValue, number: &str) {
    use dynoxide::AttributeValue as V;
    if number == NULL_FALSE && matches!(value, V::N(n) if n == "7777") {
        *value = V::NULL(false);
        return;
    }
    match value {
        V::N(n) if n == "7777" => *n = number.to_string(),
        V::NS(set) => set
            .iter_mut()
            .filter(|n| *n == "7777")
            .for_each(|n| *n = number.to_string()),
        V::L(list) => list.iter_mut().for_each(|v| renumber(v, number)),
        V::M(map) => map.values_mut().for_each(|v| renumber(v, number)),
        _ => {}
    }
}

/// The request in `body`, built in Rust with each number `"7777"` given as
/// `number`, which the JSON reader would have refused.
fn built_in_rust(
    body: &Value,
    number: &str,
) -> dynoxide::actions::transact_write_items::TransactWriteItemsRequest {
    let mut request: dynoxide::actions::transact_write_items::TransactWriteItemsRequest =
        serde_json::from_value(body.clone()).unwrap();
    type Map = std::collections::HashMap<String, dynoxide::AttributeValue>;
    let fix = |map: &mut Map, values: &mut Option<Map>| {
        for map in std::iter::once(map).chain(values.as_mut()) {
            map.values_mut().for_each(|v| renumber(v, number));
        }
    };
    for item in &mut request.transact_items {
        if let Some(a) = item.put.as_mut() {
            fix(&mut a.item, &mut a.expression_attribute_values);
        }
        if let Some(a) = item.update.as_mut() {
            fix(&mut a.key, &mut a.expression_attribute_values);
        }
        if let Some(a) = item.delete.as_mut() {
            fix(&mut a.key, &mut a.expression_attribute_values);
        }
        if let Some(a) = item.condition_check.as_mut() {
            fix(&mut a.key, &mut a.expression_attribute_values);
        }
    }
    request
}

/// A request built in Rust holding a number the JSON reader refuses, or a
/// NULL that isn't true, gets the answer the same request gets over HTTP: the
/// value, refused before any action is run, ahead of an earlier action's own fault and a later
/// action's `ReturnValuesOnConditionCheckFailure`, rather than a cancelled
/// transaction. The HTTP answer to a malformed number in an item was captured
/// (see above); building the request in Rust is Dynoxide's own path.
#[tokio::test]
async fn a_value_refused_over_http_is_refused_alike_in_a_request_built_in_rust() {
    let db = Database::memory().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(dynoxide::server::serve_on(listener, db.clone()));
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    create_table(&url, "Tab", "S").await;

    let put = |item: Value| json!({"Put": {"TableName": "Tab", "Item": item}});
    let syntax_error = json!({"Put": {
        "TableName": "Tab", "Item": {"pk": {"S": "s"}}, "ConditionExpression": "a = = b"
    }});
    let bad_mode = json!({"Put": {
        "TableName": "Tab", "Item": {"pk": {"S": "m"}},
        "ReturnValuesOnConditionCheckFailure": "BOGUS"
    }});
    let actions = [
        vec![put(json!({"pk": {"S": "a"}, "n": {"N": "7777"}}))],
        vec![put(
            json!({"pk": {"S": "a"}, "m": {"M": {"l": {"L": [{"N": "7777"}]}}}}),
        )],
        vec![put(json!({"pk": {"S": "a"}, "ns": {"NS": ["1", "7777"]}}))],
        vec![
            syntax_error.clone(),
            put(json!({"pk": {"S": "a"}, "n": {"N": "7777"}})),
        ],
        vec![
            put(json!({"pk": {"S": "a"}, "n": {"N": "7777"}})),
            bad_mode.clone(),
        ],
        vec![json!({"Update": {
            "TableName": "Tab", "Key": {"pk": {"S": "a"}},
            "UpdateExpression": "SET n = :v",
            "ExpressionAttributeValues": {":v": {"N": "7777"}}
        }})],
        vec![json!({"ConditionCheck": {
            "TableName": "Tab", "Key": {"pk": {"S": "a"}},
            "ConditionExpression": "n = :v",
            "ExpressionAttributeValues": {":v": {"N": "7777"}}
        }})],
        vec![
            syntax_error,
            json!({"Delete": {
                "TableName": "Tab", "Key": {"pk": {"S": "a"}},
                "ConditionExpression": "n <> :v",
                "ExpressionAttributeValues": {":v": {"N": "7777"}}
            }}),
            bad_mode,
        ],
    ];
    let mut compared = 0;
    for actions in actions {
        let body = json!({"TransactItems": actions});
        // A number set can't hold a NULL.
        let null_false = (!body.to_string().contains("\"NS\"")).then_some(NULL_FALSE);
        let numbers = ["abc", "", "1e999", "1e-999", "1.2.3", " 5"];
        for number in numbers.into_iter().chain(null_false) {
            let wire = if number == NULL_FALSE {
                body.to_string()
                    .replace(r#"{"N":"7777"}"#, r#"{"NULL":false}"#)
            } else {
                body.to_string().replace("\"7777\"", &format!("{number:?}"))
            };
            let (status, over_http) = send(&url, "TransactWriteItems", wire).await;
            assert_eq!(status, 400, "{number:?} {body}: {over_http}");
            let in_rust = db
                .transact_write_items(built_in_rust(&body, number))
                .expect_err("refused");
            let in_rust: Value = serde_json::from_str(&in_rust.to_json()).unwrap();
            assert_eq!(
                (&in_rust["__type"], &in_rust["message"]),
                (&over_http["__type"], &over_http["message"]),
                "{number:?} {body}"
            );
            compared += 1;
        }
    }
    assert_eq!(compared, 55);
    assert_eq!(get(&url, "Tab", json!({"pk": {"S": "a"}})).await, None);
}
