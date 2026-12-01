//! A condition over 4,096 bytes on a transaction's Delete or ConditionCheck is
//! answered by how deep the same action's key nests.
//!
//! Captured in eu-west-2 and us-west-2 on 1 December 2026, with the same
//! answers in both, for a table that doesn't exist, a key holding a string
//! inside N maps, and a condition of 4,097 bytes (one function call) or 4,109
//! bytes (an AND chain):
//!
//! - to 31 levels, the size message with no figure, on both actions and on
//!   DeleteItem (N = 0, 1 and 31);
//! - from 32 to 60 levels, the key's nesting refusal on every surface
//!   (N = 32 and 33 everywhere, and every level sampled from 34 to 60 on a
//!   Delete), inside the request-validation envelope on DeleteItem;
//! - from 61 levels, the size message with the expression's size in bytes on
//!   both actions (every level sampled from 61 to 100 on a Delete, and 100 on
//!   a ConditionCheck), while a Delete with a short condition or none gets the
//!   nesting refusal;
//! - DeleteItem at 100 levels answers the bare nesting refusal.
//!
//! A Scan's FilterExpression of the same two sizes was refused with no figure
//! (eu-west-2 and us-west-2, 30 November 2026). What isn't captured is said
//! where it is tested.

#![cfg(feature = "http-server")]

use dynoxide::Database;
use serde_json::{Value, json};

const TABLE: &str = "_absent_table";
const NEST: &str = "Nesting Levels have exceeded supported limits: Attributes in the item have \
                    nested levels beyond supported limit";
const SIZE: &str = "Invalid ConditionExpression: Expression size has exceeded the maximum \
                    allowed size;";

/// One function call of 4,097 bytes.
fn function_call() -> String {
    format!("attribute_not_exists({})", "a".repeat(4097 - 22))
}

/// 374 comparisons joined by AND: 4,109 bytes.
fn and_chain() -> String {
    format!("a = :v{}", " AND a = :v".repeat(373))
}

/// The conditions, each with the values it uses.
fn conditions() -> [(String, Option<Value>); 2] {
    let function = function_call();
    let chain = and_chain();
    assert_eq!((function.len(), chain.len()), (4097, 4109));
    [(function, None), (chain, Some(json!({":v": {"S": "x"}})))]
}

/// A string wrapped in `levels` single-member maps, as JSON text.
fn deep_text(levels: usize) -> String {
    if levels == 0 {
        return r#"{"S":"k"}"#.to_string();
    }
    format!(
        "{}{{\"S\":\"leaf\"}}{}",
        "{\"M\":{\"n\":".repeat(levels),
        "}}".repeat(levels)
    )
}

fn sized(len: usize) -> String {
    format!("{SIZE} expression size: {len}")
}

/// A transaction's action, or DeleteItem, as a JSON body.
fn action_body(
    surface: &str,
    levels: usize,
    condition: Option<&str>,
    values: Option<&Value>,
) -> (&'static str, String) {
    let mut members = format!(
        r#""TableName":"{TABLE}","Key":{{"pk":{}}}"#,
        deep_text(levels)
    );
    if let Some(condition) = condition {
        members.push_str(&format!(r#","ConditionExpression":{}"#, json!(condition)));
    }
    if let Some(values) = values {
        members.push_str(&format!(r#","ExpressionAttributeValues":{values}"#));
    }
    match surface {
        "DeleteItem" => ("DeleteItem", format!("{{{members}}}")),
        action => (
            "TransactWriteItems",
            format!(r#"{{"TransactItems":[{{"{action}":{{{members}}}}}]}}"#),
        ),
    }
}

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

/// Send a raw body: the deepest values can't round-trip through
/// `serde_json::Value`.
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

async fn refusal(url: &str, operation: &str, body: String) -> String {
    let (status, answer) = send(url, operation, body).await;
    assert_eq!(status, 400, "{answer}");
    assert_eq!(
        answer["__type"], "com.amazon.coral.validate#ValidationException",
        "{answer}"
    );
    answer["message"].as_str().unwrap().to_string()
}

/// What a transaction's Delete or ConditionCheck with an oversized condition
/// is refused for, by the key's depth.
fn expected_for_action(levels: usize, len: usize) -> String {
    match levels {
        0..=31 => SIZE.to_string(),
        32..=60 => NEST.to_string(),
        _ => sized(len),
    }
}

/// Inferred, not captured: a ConditionCheck at 60 and 61 levels, which the
/// Delete was captured at.
#[tokio::test]
async fn an_oversized_condition_is_answered_by_the_depth_of_its_actions_key() {
    let url = start().await;
    let mut checked = 0;
    for levels in [0, 31, 32, 60, 61, 100] {
        for action in ["Delete", "ConditionCheck"] {
            for (condition, values) in conditions() {
                let (operation, body) =
                    action_body(action, levels, Some(&condition), values.as_ref());
                assert_eq!(
                    refusal(&url, operation, body).await,
                    expected_for_action(levels, condition.len()),
                    "{action} at {levels} levels, {} bytes",
                    condition.len()
                );
                checked += 1;
            }
        }
    }
    assert_eq!(checked, 6 * 2 * 2);
}

/// Captured at 61 and 100 levels on a Delete: a short condition, or none, is
/// no fault, so the key's depth is what is refused.
#[tokio::test]
async fn a_key_past_61_levels_beside_a_short_condition_or_none_is_refused_for_its_depth() {
    let url = start().await;
    for levels in [61, 100] {
        for condition in [Some("attribute_not_exists(a)"), None] {
            let (operation, body) = action_body("Delete", levels, condition, None);
            assert_eq!(
                refusal(&url, operation, body).await,
                NEST,
                "{levels} levels, {condition:?}"
            );
        }
    }
}

/// DeleteItem keeps the size message without a figure to 31 levels and the
/// nesting refusal from 32: in the envelope at 32 (captured, as at 33) and at
/// 60 and 61 (not captured), and bare at 100 (captured).
#[tokio::test]
async fn delete_item_answers_an_oversized_condition_by_the_depth_of_its_key() {
    let url = start().await;
    let enveloped = |message: &str| format!("1 validation error detected: {message}");
    for (levels, want) in [
        (0, enveloped(SIZE)),
        (31, enveloped(SIZE)),
        (32, enveloped(NEST)),
        (60, enveloped(NEST)),
        (61, enveloped(NEST)),
        (100, NEST.to_string()),
    ] {
        for (condition, values) in conditions() {
            let (operation, body) =
                action_body("DeleteItem", levels, Some(&condition), values.as_ref());
            assert_eq!(
                refusal(&url, operation, body).await,
                want,
                "{levels} levels, {} bytes",
                condition.len()
            );
        }
    }
}

/// Captured with a table that doesn't exist and no key (eu-west-2 and
/// us-west-2, 30 November 2026).
#[tokio::test]
async fn a_scan_filter_that_is_too_long_has_no_figure() {
    let url = start().await;
    for (condition, values) in conditions() {
        let mut body = json!({"TableName": TABLE, "FilterExpression": condition});
        if let Some(values) = values {
            body["ExpressionAttributeValues"] = values;
        }
        assert_eq!(
            refusal(&url, "Scan", body.to_string()).await,
            "Invalid FilterExpression: Expression size has exceeded the maximum allowed size;"
        );
    }
}

/// Not captured: two actions. Each action's key decides only its own
/// condition's answer, and the actions are checked in order.
#[tokio::test]
async fn each_actions_key_decides_its_own_conditions_answer() {
    let url = start().await;
    let long = function_call();
    let shallow_long = format!(
        r#"{{"Delete":{{"TableName":"{TABLE}","Key":{{"pk":{{"S":"k"}}}},"ConditionExpression":"{long}"}}}}"#
    );
    let deep_long = format!(
        r#"{{"ConditionCheck":{{"TableName":"{TABLE}","Key":{{"pk":{}}},"ConditionExpression":"{long}"}}}}"#,
        deep_text(100)
    );
    let deep_short = format!(
        r#"{{"Delete":{{"TableName":"{TABLE}","Key":{{"pk":{}}},"ConditionExpression":"attribute_not_exists(a)"}}}}"#,
        deep_text(100)
    );
    for (actions, want) in [
        (vec![&shallow_long, &deep_short], SIZE.to_string()),
        (vec![&deep_short, &shallow_long], NEST.to_string()),
        (vec![&shallow_long, &deep_long], SIZE.to_string()),
        (vec![&deep_long, &shallow_long], sized(4097)),
    ] {
        let body = format!(
            r#"{{"TransactItems":[{}]}}"#,
            actions
                .iter()
                .map(|a| a.as_str())
                .collect::<Vec<_>>()
                .join(",")
        );
        assert_eq!(refusal(&url, "TransactWriteItems", body).await, want);
    }
}

/// A key `levels` maps deep, built in code.
fn deep_value(levels: usize) -> Value {
    let mut value = json!({"S": "leaf"});
    for _ in 0..levels {
        value = json!({"M": {"n": value}});
    }
    value
}

/// The typed API measures the key itself, where a body too deep to decode
/// had its key measured as it was read.
#[test]
fn the_typed_api_answers_an_oversized_condition_by_the_depth_of_its_actions_key() {
    let db = Database::memory().unwrap();
    for levels in [0, 31, 32, 60, 61, 100] {
        for action in ["Delete", "ConditionCheck"] {
            for (condition, values) in conditions() {
                let mut members = json!({
                    "TableName": TABLE,
                    "Key": {"pk": deep_value(levels)},
                    "ConditionExpression": condition,
                });
                if let Some(values) = values {
                    members["ExpressionAttributeValues"] = values;
                }
                let request = serde_json::from_value(json!({
                    "TransactItems": [{action: members}]
                }))
                .unwrap();
                let err = db.transact_write_items(request).unwrap_err();
                assert_eq!(
                    err.to_string(),
                    expected_for_action(levels, condition.len()),
                    "{action} at {levels} levels, {} bytes",
                    condition.len()
                );
            }
        }
    }
}
