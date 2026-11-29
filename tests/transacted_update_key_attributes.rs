//! An Update inside TransactWriteItems cannot write to a key attribute, any
//! more than UpdateItem can. DynamoDB cancels the transaction with one
//! `ValidationError` reason carrying UpdateItem's own words, `One or more
//! parameter values were invalid: Cannot update attribute pk. This attribute
//! is part of the key`, and leaves the item as it was. Dynoxide used to accept
//! the transaction and store the new key value under the old key.
//!
//! The `SET pk = :v` row was captured on DynamoDB in eu-west-2 and us-west-2,
//! 2026-11-29. The other rows are the refusals UpdateItem already gives for
//! the same target, which the transacted Update now shares.

use dynoxide::Database;
use dynoxide::DynoxideError;
use serde_json::{Value, json};

fn refusal(attribute: &str) -> String {
    format!(
        "One or more parameter values were invalid: Cannot update attribute {attribute}. \
         This attribute is part of the key"
    )
}

/// (case, UpdateExpression, ExpressionAttributeNames, ExpressionAttributeValues,
/// the key attribute named in the refusal)
const KEY_TARGETS: &[(&str, &str, &str, &str, &str)] = &[
    (
        "SET the partition key",
        "SET pk = :v",
        "{}",
        r#"{":v":{"S":"other"}}"#,
        "pk",
    ),
    (
        "SET the sort key",
        "SET sk = :v",
        "{}",
        r#"{":v":{"S":"other"}}"#,
        "sk",
    ),
    (
        "SET the partition key through a placeholder",
        "SET #k = :v",
        r##"{"#k":"pk"}"##,
        r#"{":v":{"S":"other"}}"#,
        "pk",
    ),
    (
        "SET a key beside another attribute",
        "SET val = :n, sk = :v",
        "{}",
        r#"{":n":{"N":"2"},":v":{"S":"other"}}"#,
        "sk",
    ),
    ("REMOVE the partition key", "REMOVE pk", "{}", "{}", "pk"),
    ("REMOVE the sort key", "REMOVE sk", "{}", "{}", "sk"),
    (
        "ADD to the sort key",
        "ADD sk :s",
        "{}",
        r#"{":s":{"SS":["a"]}}"#,
        "sk",
    ),
    (
        "DELETE from the partition key",
        "DELETE pk :s",
        "{}",
        r#"{":s":{"SS":["a"]}}"#,
        "pk",
    ),
];

fn original() -> Value {
    json!({"pk": {"S": "item"}, "sk": {"S": "s1"}, "val": {"N": "1"}})
}

fn create_table_request() -> Value {
    json!({
        "TableName": "Keys",
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"}
        ],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"}
        ],
        "BillingMode": "PAY_PER_REQUEST"
    })
}

fn update_action(pk: &str, expression: &str, names: &str, values: &str) -> Value {
    let mut update = json!({
        "TableName": "Keys",
        "Key": {"pk": {"S": pk}, "sk": {"S": "s1"}},
        "UpdateExpression": expression
    });
    let names: Value = serde_json::from_str(names).unwrap();
    let values: Value = serde_json::from_str(values).unwrap();
    if names.as_object().is_some_and(|m| !m.is_empty()) {
        update["ExpressionAttributeNames"] = names;
    }
    if values.as_object().is_some_and(|m| !m.is_empty()) {
        update["ExpressionAttributeValues"] = values;
    }
    json!({"Update": update})
}

fn setup() -> Database {
    let db = Database::memory().unwrap();
    db.create_table(serde_json::from_value(create_table_request()).unwrap())
        .unwrap();
    db.put_item(serde_json::from_value(json!({"TableName": "Keys", "Item": original()})).unwrap())
        .unwrap();
    db
}

fn scan(db: &Database) -> Vec<Value> {
    let response = db
        .scan(serde_json::from_value(json!({"TableName": "Keys", "ConsistentRead": true})).unwrap())
        .unwrap();
    response
        .items
        .unwrap_or_default()
        .into_iter()
        .map(|item| serde_json::to_value(item).unwrap())
        .collect()
}

#[test]
fn a_transacted_update_of_a_key_attribute_is_cancelled_and_writes_nothing() {
    assert_eq!(KEY_TARGETS.len(), 8, "a case was added or lost");
    for (case, expression, names, values, attribute) in KEY_TARGETS {
        let db = setup();
        let request = json!({"TransactItems": [update_action("item", expression, names, values)]});
        let err = db
            .transact_write_items(serde_json::from_value(request).unwrap())
            .expect_err(case);
        match err {
            DynoxideError::TransactionCanceledException(_, reasons) => {
                assert_eq!(reasons.len(), 1, "{case}");
                assert_eq!(reasons[0].code, "ValidationError", "{case}");
                assert_eq!(
                    reasons[0].message.as_deref(),
                    Some(refusal(attribute).as_str()),
                    "{case}"
                );
            }
            other => panic!("{case}: expected a cancellation, got {other:?}"),
        }
        assert_eq!(scan(&db), vec![original()], "{case}");
    }
}

#[test]
fn a_key_update_cancels_the_other_actions_of_its_transaction() {
    let db = setup();
    let request = json!({"TransactItems": [
        {"Put": {"TableName": "Keys", "Item": {"pk": {"S": "new"}, "sk": {"S": "s1"}}}},
        update_action("item", "SET pk = :v", "{}", r#"{":v":{"S":"other"}}"#)
    ]});
    let err = db
        .transact_write_items(serde_json::from_value(request).unwrap())
        .unwrap_err();
    match err {
        DynoxideError::TransactionCanceledException(message, reasons) => {
            assert_eq!(
                message,
                "Transaction cancelled, please refer cancellation reasons for specific reasons \
                 [None, ValidationError]"
            );
            assert_eq!(reasons[0].code, "None");
            assert_eq!(reasons[1].code, "ValidationError");
            assert_eq!(reasons[1].message.as_deref(), Some(refusal("pk").as_str()));
        }
        other => panic!("expected a cancellation, got {other:?}"),
    }
    assert_eq!(scan(&db), vec![original()]);
}

#[test]
fn a_key_update_on_a_key_with_no_item_creates_nothing() {
    let db = setup();
    let request = json!({"TransactItems": [
        update_action("absent", "SET pk = :v", "{}", r#"{":v":{"S":"other"}}"#)
    ]});
    let err = db
        .transact_write_items(serde_json::from_value(request).unwrap())
        .unwrap_err();
    assert!(
        matches!(err, DynoxideError::TransactionCanceledException(..)),
        "{err:?}"
    );
    assert_eq!(scan(&db), vec![original()]);
}

#[test]
fn a_failed_condition_is_reported_ahead_of_the_key_update() {
    // The same order UpdateItem keeps: the condition is judged first.
    let db = setup();
    let mut action = update_action("item", "SET pk = :v", "{}", r#"{":v":{"S":"other"}}"#);
    action["Update"]["ConditionExpression"] = json!("attribute_not_exists(pk)");
    let err = db
        .transact_write_items(serde_json::from_value(json!({"TransactItems": [action]})).unwrap())
        .unwrap_err();
    match err {
        DynoxideError::TransactionCanceledException(_, reasons) => {
            assert_eq!(reasons[0].code, "ConditionalCheckFailed");
        }
        other => panic!("expected a cancellation, got {other:?}"),
    }
    assert_eq!(scan(&db), vec![original()]);
}

#[test]
fn a_transacted_update_of_other_attributes_still_applies() {
    let db = setup();
    let request = json!({"TransactItems": [
        update_action("item", "SET val = :n", "{}", r#"{":n":{"N":"2"}}"#)
    ]});
    db.transact_write_items(serde_json::from_value(request).unwrap())
        .unwrap();
    assert_eq!(
        scan(&db),
        vec![json!({"pk": {"S": "item"}, "sk": {"S": "s1"}, "val": {"N": "2"}})]
    );
}

#[test]
fn update_item_still_refuses_each_key_target_in_the_same_words() {
    for (case, expression, names, values, attribute) in KEY_TARGETS {
        let db = setup();
        let request = update_action("item", expression, names, values)["Update"].clone();
        let err = db
            .update_item(serde_json::from_value(request).unwrap())
            .expect_err(case);
        assert_eq!(err.to_string(), refusal(attribute), "{case}");
        assert_eq!(scan(&db), vec![original()], "{case}");
    }
}

#[cfg(feature = "http-server")]
mod over_http {
    use super::*;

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

    #[tokio::test]
    async fn the_cancellation_carries_one_validation_error_reason() {
        let url = start().await;
        assert_eq!(
            send(&url, "CreateTable", create_table_request()).await.0,
            200
        );
        let put = json!({"TableName": "Keys", "Item": original()});
        assert_eq!(send(&url, "PutItem", put).await.0, 200);

        for (case, expression, names, values, attribute) in KEY_TARGETS {
            let request =
                json!({"TransactItems": [update_action("item", expression, names, values)]});
            let (status, body) = send(&url, "TransactWriteItems", request).await;
            assert_eq!(status, 400, "{case}: {body}");
            assert_eq!(
                body["__type"], "com.amazonaws.dynamodb.v20120810#TransactionCanceledException",
                "{case}: {body}"
            );
            assert_eq!(
                body["CancellationReasons"],
                json!([{"Code": "ValidationError", "Message": refusal(attribute)}]),
                "{case}"
            );
            let (_, scanned) = send(
                &url,
                "Scan",
                json!({"TableName": "Keys", "ConsistentRead": true}),
            )
            .await;
            assert_eq!(scanned["Items"], json!([original()]), "{case}");
        }
    }
}
