//! An UpdateExpression's `list_append` is read only as written. `LIST_APPEND`
//! is an unknown function name: UpdateItem refuses it and leaves the list as
//! it was, while `list_append` still appends (eu-west-2).
//!
//! `if_not_exists` in another case is not captured, so it is still read as
//! the function, as it was before.

use dynoxide::Database;
use dynoxide::DynoxideError;
use serde_json::{Value, json};

fn request<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

/// A hash-only table `Tbl` holding `{pk: x, l: [a]}`.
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
        "TableName": "Tbl", "Item": {"pk": {"S": "x"}, "l": {"L": [{"S": "a"}]}}
    })))
    .unwrap();
    db
}

fn list(db: &Database) -> Value {
    let item = db
        .get_item(request(json!({
            "TableName": "Tbl", "Key": {"pk": {"S": "x"}}, "ConsistentRead": true
        })))
        .unwrap()
        .item
        .unwrap();
    serde_json::to_value(&item["l"]).unwrap()
}

fn append_with(db: &Database, function: &str) -> Result<(), DynoxideError> {
    db.update_item(request(json!({
        "TableName": "Tbl", "Key": {"pk": {"S": "x"}},
        "UpdateExpression": format!("SET #l = {function}(#l, :v)"),
        "ExpressionAttributeNames": {"#l": "l"},
        "ExpressionAttributeValues": {":v": {"L": [{"S": "b"}]}}
    })))
    .map(|_| ())
}

#[test]
fn list_append_in_another_case_is_an_unknown_function_and_changes_nothing() {
    let db = db();
    for function in ["LIST_APPEND", "List_Append", "list_Append"] {
        let message = match append_with(&db, function) {
            Err(e @ DynoxideError::ValidationException(_)) => e.to_string(),
            other => panic!("{function}: expected a ValidationException, got {other:?}"),
        };
        assert!(
            message.ends_with(&format!(
                "1 validation error detected: Invalid UpdateExpression: Invalid function name; \
                 function: {function}"
            )),
            "{function}: {message}"
        );
        assert_eq!(list(&db), json!({"L": [{"S": "a"}]}), "{function}");
    }

    append_with(&db, "list_append").unwrap();
    assert_eq!(list(&db), json!({"L": [{"S": "a"}, {"S": "b"}]}));
}

fn update_with(db: &Database, update: &str, condition: &str) -> Result<(), DynoxideError> {
    let mut body = json!({
        "TableName": "Tbl", "Key": {"pk": {"S": "x"}},
        "UpdateExpression": update,
        "ConditionExpression": condition,
        "ExpressionAttributeValues": {":v": {"L": [{"S": "b"}]}}
    });
    if update.contains("#l") {
        body["ExpressionAttributeNames"] = json!({"#l": "l"});
    }
    db.update_item(request(body)).map(|_| ())
}

/// The UpdateExpression's own rule for `list_append` and the condition's rule
/// for a wrongly cased function each hold in their own expression. The
/// UpdateExpression refuses `LIST_APPEND` as it reads it, ahead of a condition
/// function in the wrong case, which is judged only once every older check has
/// passed; a condition function in the wrong case is still refused beside a
/// `list_append` written as it should be; and `IF_NOT_EXISTS` in an
/// UpdateExpression is read as the function with a condition beside it. No
/// pairing of the two was captured.
#[test]
fn the_update_and_condition_function_case_rules_each_hold_in_their_own_expression() {
    let db = db();
    let refused = |update: &str, condition: &str| match update_with(&db, update, condition) {
        Err(e @ DynoxideError::ValidationException(_)) => e.to_string(),
        other => panic!("{update} / {condition}: expected a ValidationException, got {other:?}"),
    };

    let message = refused("SET #l = LIST_APPEND(#l, :v)", "Attribute_Exists(pk)");
    assert!(
        message.ends_with("Invalid UpdateExpression: Invalid function name; function: LIST_APPEND"),
        "{message}"
    );
    let message = refused("SET #l = list_append(#l, :v)", "Attribute_Exists(pk)");
    assert!(
        message.ends_with(
            "Invalid ConditionExpression: Invalid function name; function: Attribute_Exists"
        ),
        "{message}"
    );
    assert_eq!(list(&db), json!({"L": [{"S": "a"}]}));

    update_with(&db, "SET n = IF_NOT_EXISTS(n, :v)", "attribute_exists(pk)").unwrap();
    update_with(&db, "SET #l = list_append(#l, :v)", "attribute_exists(pk)").unwrap();
    assert_eq!(list(&db), json!({"L": [{"S": "a"}, {"S": "b"}]}));
}

/// Not captured, and as it was before.
#[test]
fn if_not_exists_in_another_case_is_still_the_function() {
    let db = db();
    db.update_item(request(json!({
        "TableName": "Tbl", "Key": {"pk": {"S": "x"}},
        "UpdateExpression": "SET n = IF_NOT_EXISTS(n, :v)",
        "ExpressionAttributeValues": {":v": {"N": "1"}}
    })))
    .unwrap();
}

#[cfg(feature = "http-server")]
#[tokio::test]
async fn over_http_the_refusal_carries_the_envelope() {
    let db = db();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { dynoxide::server::serve_on(listener, db).await });
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let body = json!({
        "TableName": "Tbl", "Key": {"pk": {"S": "x"}},
        "UpdateExpression": "SET #l = LIST_APPEND(#l, :v)",
        "ExpressionAttributeNames": {"#l": "l"},
        "ExpressionAttributeValues": {":v": {"L": [{"S": "b"}]}}
    });
    let resp = reqwest::Client::new()
        .post(&url)
        .header("x-amz-target", "DynamoDB_20120810.UpdateItem")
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
    assert_eq!(resp.status().as_u16(), 400);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(
        body["__type"], "com.amazon.coral.validate#ValidationException",
        "{body}"
    );
    assert_eq!(
        body["message"],
        "1 validation error detected: Invalid UpdateExpression: Invalid function name; \
         function: LIST_APPEND",
        "{body}"
    );
}
