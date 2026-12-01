//! A legacy `Expected` comparator against an attribute the item does not
//! have. NULL and NE hold, NOT_NULL and CONTAINS do not, and nor does
//! NOT_CONTAINS: it needs an attribute to look in, so a write it guards is
//! refused when the attribute is missing, and when the key holds no item.
//! The expression form `NOT contains(a, :v)` holds of the same item.
//!
//! Captured in eu-west-2 and us-west-2 on 30 November 2026, with the same
//! answers on PutItem, UpdateItem and DeleteItem.

use dynoxide::Database;
use dynoxide::DynoxideError;
use serde_json::{Value, json};

const OPERATIONS: [&str; 3] = ["PutItem", "UpdateItem", "DeleteItem"];

fn request<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

/// A hash-only table `Tbl` keyed on `pk`.
fn db() -> Database {
    let db = Database::memory().unwrap();
    db.create_table(request(json!({
        "TableName": "Tbl",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST"
    })))
    .unwrap();
    db
}

fn stored(db: &Database, pk: &str) -> Option<Value> {
    db.get_item(request(json!({
        "TableName": "Tbl", "Key": {"pk": {"S": pk}}, "ConsistentRead": true
    })))
    .unwrap()
    .item
    .map(|item| serde_json::to_value(item).unwrap())
}

/// The write `operation` makes on `pk`, guarded by `condition` on `a`.
fn write(db: &Database, operation: &str, pk: &str, condition: Value) -> Result<(), DynoxideError> {
    let key = json!({"pk": {"S": pk}});
    let expected = json!({"a": condition});
    match operation {
        "PutItem" => db
            .put_item(request(json!({
                "TableName": "Tbl",
                "Item": {"pk": {"S": pk}, "marker": {"S": "applied"}},
                "Expected": expected
            })))
            .map(drop),
        "UpdateItem" => db
            .update_item(request(json!({
                "TableName": "Tbl",
                "Key": key,
                "AttributeUpdates": {"marker": {"Action": "PUT", "Value": {"S": "applied"}}},
                "Expected": expected
            })))
            .map(drop),
        _ => db
            .delete_item(request(json!({
                "TableName": "Tbl", "Key": key, "Expected": expected
            })))
            .map(drop),
    }
}

fn not_contains_x() -> Value {
    json!({"ComparisonOperator": "NOT_CONTAINS", "AttributeValueList": [{"S": "x"}]})
}

fn assert_condition_failed(result: Result<(), DynoxideError>, case: &str) {
    match result {
        Err(DynoxideError::ConditionalCheckFailedException(message, _)) => {
            assert_eq!(message, "The conditional request failed", "{case}")
        }
        other => panic!("{case}: expected a failed condition, got {other:?}"),
    }
}

#[test]
fn not_contains_refuses_the_write_when_the_item_lacks_the_attribute() {
    let db = db();
    for operation in OPERATIONS {
        let before = json!({"pk": {"S": operation}, "other": {"S": "o"}});
        db.put_item(request(json!({"TableName": "Tbl", "Item": before})))
            .unwrap();
        assert_condition_failed(
            write(&db, operation, operation, not_contains_x()),
            operation,
        );
        assert_eq!(stored(&db, operation), Some(before), "{operation}");
    }
}

#[test]
fn not_contains_refuses_the_write_when_the_key_holds_no_item_and_creates_nothing() {
    let db = db();
    for operation in OPERATIONS {
        assert_condition_failed(
            write(&db, operation, operation, not_contains_x()),
            operation,
        );
        assert_eq!(stored(&db, operation), None, "{operation}");
    }
}

#[test]
fn not_contains_still_judges_a_stored_string_or_set_by_whether_it_holds_the_operand() {
    const CASES: &[(&str, &str, bool)] = &[
        ("string-without", r#"{"S": "hello world"}"#, true),
        ("string-with", r#"{"S": "has x in it"}"#, false),
        ("set-without", r#"{"SS": ["p"]}"#, true),
        ("set-with", r#"{"SS": ["x"]}"#, false),
    ];
    let db = db();
    for (name, held, holds) in CASES {
        for operation in OPERATIONS {
            let pk = format!("{name}-{operation}");
            let held: Value = serde_json::from_str(held).unwrap();
            let before = json!({"pk": {"S": pk}, "a": held});
            db.put_item(request(json!({"TableName": "Tbl", "Item": before})))
                .unwrap();
            let result = write(&db, operation, &pk, not_contains_x());
            if *holds {
                result.unwrap_or_else(|e| panic!("{pk}: {e:?}"));
                assert_ne!(stored(&db, &pk), Some(before), "{pk}: not applied");
            } else {
                assert_condition_failed(result, &pk);
                assert_eq!(stored(&db, &pk), Some(before), "{pk}");
            }
        }
    }
}

#[test]
fn not_contains_joined_by_or_still_lets_another_condition_carry_the_write() {
    // Not captured: what follows from the comparator above under
    // `ConditionalOperator: OR`. The other condition holds, so the write goes
    // ahead though the attribute NOT_CONTAINS names is missing.
    let db = db();
    db.put_item(request(json!({
        "TableName": "Tbl", "Item": {"pk": {"S": "or"}, "b": {"S": "y"}}
    })))
    .unwrap();
    db.put_item(request(json!({
        "TableName": "Tbl",
        "Item": {"pk": {"S": "or"}, "marker": {"S": "applied"}},
        "Expected": {
            "a": {"ComparisonOperator": "NOT_CONTAINS", "AttributeValueList": [{"S": "x"}]},
            "b": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "y"}]}
        },
        "ConditionalOperator": "OR"
    })))
    .unwrap();
    assert_eq!(
        stored(&db, "or"),
        Some(json!({"pk": {"S": "or"}, "marker": {"S": "applied"}}))
    );
}

#[test]
fn null_and_ne_hold_of_a_missing_attribute_and_not_null_and_contains_do_not() {
    let comparators = [
        ("NULL", json!({"ComparisonOperator": "NULL"}), true),
        (
            "NE",
            json!({"ComparisonOperator": "NE", "AttributeValueList": [{"S": "x"}]}),
            true,
        ),
        ("NOT_NULL", json!({"ComparisonOperator": "NOT_NULL"}), false),
        (
            "CONTAINS",
            json!({"ComparisonOperator": "CONTAINS", "AttributeValueList": [{"S": "x"}]}),
            false,
        ),
    ];
    let db = db();
    for (name, condition, holds) in comparators {
        for operation in OPERATIONS {
            let pk = format!("{name}-{operation}");
            let before = json!({"pk": {"S": pk}, "other": {"S": "o"}});
            db.put_item(request(json!({"TableName": "Tbl", "Item": before})))
                .unwrap();
            let result = write(&db, operation, &pk, condition.clone());
            if holds {
                result.unwrap_or_else(|e| panic!("{pk}: {e:?}"));
            } else {
                assert_condition_failed(result, &pk);
                assert_eq!(stored(&db, &pk), Some(before), "{pk}");
            }
        }
    }
}

#[cfg(feature = "http-server")]
mod over_http {
    use serde_json::{Value, json};

    async fn call(url: &str, operation: &str, body: Value) -> (u16, Value) {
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
        (status, resp.json().await.unwrap_or(Value::Null))
    }

    #[tokio::test]
    async fn not_contains_on_a_key_with_no_item_is_a_failed_condition() {
        let db = super::db();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { dynoxide::server::serve_on(listener, db).await });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        let (status, body) = call(
            &url,
            "UpdateItem",
            json!({
                "TableName": "Tbl",
                "Key": {"pk": {"S": "none"}},
                "AttributeUpdates": {"marker": {"Action": "PUT", "Value": {"S": "applied"}}},
                "Expected": {"a": super::not_contains_x()}
            }),
        )
        .await;
        assert_eq!(status, 400, "{body}");
        assert_eq!(
            body["__type"],
            "com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException"
        );
        let (_, got) = call(
            &url,
            "GetItem",
            json!({"TableName": "Tbl", "Key": {"pk": {"S": "none"}}, "ConsistentRead": true}),
        )
        .await;
        assert_eq!(got, json!({}));
    }
}
