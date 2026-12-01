//! A DELETE clause in the Update of a TransactWriteItems takes a set. An
//! operand of any other type refuses the whole request with a top-level
//! `ValidationException`, not a cancellation, and no action is applied: not
//! the Update, and not a Put beside it. The answer is the same whatever the
//! key holds. A set of the wrong member type is a valid operand, so that one
//! still cancels the transaction as the Update runs.
//!
//! Captured in eu-west-2 and us-west-2 on 30 November 2026.

use dynoxide::Database;
use dynoxide::DynoxideError;
use serde_json::{Value, json};

fn request<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

/// A hash-only table `Tbl`.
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

fn put(db: &Database, item: &Value) {
    db.put_item(request(json!({"TableName": "Tbl", "Item": item})))
        .unwrap();
}

fn refusal(type_name: &str) -> String {
    format!(
        "Invalid UpdateExpression: Incorrect operand type for operator or function; \
         operator: DELETE, operand type: {type_name}, typeSet: ALLOWED_FOR_DELETE_OPERAND"
    )
}

/// `DELETE a :operand` on `pk`, beside a Put of `witness` that is stored only
/// if the transaction is applied.
fn delete_beside_a_put(pk: &str, operand: Value, witness: &str) -> Value {
    json!({"TransactItems": [
        {"Update": {
            "TableName": "Tbl", "Key": {"pk": {"S": pk}},
            "UpdateExpression": "DELETE a :operand",
            "ExpressionAttributeValues": {":operand": operand}
        }},
        {"Put": {"TableName": "Tbl", "Item": {"pk": {"S": witness}}}}
    ]})
}

fn assert_refused(result: Result<impl std::fmt::Debug, DynoxideError>, type_name: &str) {
    match result {
        Err(DynoxideError::ValidationException(message)) => {
            assert_eq!(message, refusal(type_name))
        }
        other => panic!("{type_name}: expected a ValidationException, got {other:?}"),
    }
}

#[test]
fn a_string_operand_is_refused_whatever_the_key_holds_and_nothing_is_applied() {
    let db = db();
    for (name, held) in [
        ("set", Some(json!({"pk": {"S": "set"}, "a": {"SS": ["x"]}}))),
        (
            "no-attribute",
            Some(json!({"pk": {"S": "no-attribute"}, "other": {"S": "o"}})),
        ),
        ("no-item", None),
    ] {
        if let Some(item) = &held {
            put(&db, item);
        }
        let witness = format!("{name}-witness");
        assert_refused(
            db.transact_write_items(request(delete_beside_a_put(
                name,
                json!({"S": "x"}),
                &witness,
            ))),
            "STRING",
        );
        assert_eq!(stored(&db, name), held, "{name}");
        assert_eq!(stored(&db, &witness), None, "{name}: the Put was applied");
    }
}

#[test]
fn each_operand_type_that_is_not_a_set_is_named() {
    let db = db();
    let item = json!({"pk": {"S": "k"}, "a": {"SS": ["x"]}});
    put(&db, &item);
    for (type_name, operand) in [
        ("NUMBER", json!({"N": "1"})),
        ("Binary", json!({"B": "AQ=="})),
        ("BOOL", json!({"BOOL": true})),
        ("NULL", json!({"NULL": true})),
        ("LIST", json!({"L": [{"S": "x"}]})),
        ("MAP", json!({"M": {"k": {"S": "x"}}})),
    ] {
        assert_refused(
            db.transact_write_items(request(json!({"TransactItems": [{"Update": {
                "TableName": "Tbl", "Key": {"pk": {"S": "k"}},
                "UpdateExpression": "DELETE a :operand",
                "ExpressionAttributeValues": {":operand": operand}
            }}]}))),
            type_name,
        );
    }
    assert_eq!(stored(&db, "k"), Some(item));
}

#[test]
fn a_condition_that_fails_beside_it_does_not_change_the_answer() {
    let db = db();
    assert_refused(
        db.transact_write_items(request(json!({"TransactItems": [{"Update": {
            "TableName": "Tbl", "Key": {"pk": {"S": "k"}},
            "UpdateExpression": "DELETE a :operand",
            "ConditionExpression": "attribute_exists(pk)",
            "ExpressionAttributeValues": {":operand": {"S": "x"}}
        }}]}))),
        "STRING",
    );
    assert_eq!(stored(&db, "k"), None);
}

#[test]
fn a_set_of_another_member_type_still_cancels_the_transaction() {
    let db = db();
    let item = json!({"pk": {"S": "k"}, "a": {"SS": ["x"]}});
    put(&db, &item);
    match db.transact_write_items(request(json!({"TransactItems": [{"Update": {
        "TableName": "Tbl", "Key": {"pk": {"S": "k"}},
        "UpdateExpression": "DELETE a :operand",
        "ExpressionAttributeValues": {":operand": {"NS": ["1"]}}
    }}]}))) {
        Err(DynoxideError::TransactionCanceledException(_, reasons)) => {
            assert_eq!(reasons.len(), 1);
            assert_eq!(reasons[0].code, "ValidationError");
            assert_eq!(
                reasons[0].message.as_deref(),
                Some("An operand in the update expression has an incorrect data type")
            );
        }
        other => panic!("expected a cancellation, got {other:?}"),
    }
    assert_eq!(stored(&db, "k"), Some(item));
}

fn delete_string_on(key: Value) -> Value {
    json!({"Update": {
        "TableName": "Tbl", "Key": key,
        "UpdateExpression": "DELETE a :operand",
        "ExpressionAttributeValues": {":operand": {"S": "x"}}
    }})
}

fn assert_cancelled(
    result: Result<impl std::fmt::Debug, DynoxideError>,
    expected: &[(&str, Option<&str>)],
    case: &str,
) {
    match result {
        Err(DynoxideError::TransactionCanceledException(_, reasons)) => {
            let got: Vec<(&str, Option<&str>)> = reasons
                .iter()
                .map(|r| (r.code.as_str(), r.message.as_deref()))
                .collect();
            assert_eq!(got, expected, "{case}");
        }
        other => panic!("{case}: expected a cancellation, got {other:?}"),
    }
}

/// Where the refusal meets a fault no capture orders it against, the answer
/// is the one given before the refusal existed: a failing ConditionCheck
/// beside it, a key attribute as the DELETE's target, a key of the wrong
/// type, and an empty key value in another action.
#[test]
fn a_fault_not_captured_against_it_is_answered_as_before() {
    let db = db();
    let k = || json!({"pk": {"S": "k"}});

    assert_cancelled(
        db.transact_write_items(request(json!({"TransactItems": [
            delete_string_on(k()),
            {"ConditionCheck": {
                "TableName": "Tbl", "Key": {"pk": {"S": "other"}},
                "ConditionExpression": "attribute_exists(pk)"
            }}
        ]}))),
        &[
            ("None", None),
            (
                "ConditionalCheckFailed",
                Some("The conditional request failed"),
            ),
        ],
        "a failing ConditionCheck beside it",
    );

    assert_cancelled(
        db.transact_write_items(request(json!({"TransactItems": [{"Update": {
            "TableName": "Tbl", "Key": k(),
            "UpdateExpression": "DELETE pk :operand",
            "ExpressionAttributeValues": {":operand": {"S": "x"}}
        }}]}))),
        &[(
            "ValidationError",
            Some(
                "One or more parameter values were invalid: Cannot update attribute pk. \
                 This attribute is part of the key",
            ),
        )],
        "a key attribute as its target",
    );

    assert_cancelled(
        db.transact_write_items(request(json!({"TransactItems": [
            delete_string_on(json!({"pk": {"N": "1"}}))
        ]}))),
        &[(
            "ValidationError",
            Some("The provided key element does not match the schema"),
        )],
        "a key of the wrong type",
    );

    match db.transact_write_items(request(json!({"TransactItems": [
        delete_string_on(k()),
        {"Put": {"TableName": "Tbl", "Item": {"pk": {"S": ""}}}}
    ]}))) {
        Err(DynoxideError::KeyEmptyValueValidation(_)) => {}
        other => panic!("an empty key beside it: got {other:?}"),
    }

    assert_eq!(stored(&db, "k"), None);
}

/// A condition the operand rules refuse, such as `>` against a BOOL, is a
/// fault no capture orders against the refusal either, in another action or in
/// the Update's own condition, so the request gets the answer it gets when the
/// DELETE operand is a set.
#[test]
fn a_condition_the_operand_rules_refuse_is_answered_as_before() {
    let db = db();
    let bool_comparison = json!({"ConditionExpression": "b > :t",
        "ExpressionAttributeValues": {":t": {"BOOL": true}}});
    let with_operand = |operand: Value, own_condition: bool| {
        let mut update = json!({
            "TableName": "Tbl", "Key": {"pk": {"S": "k"}},
            "UpdateExpression": "DELETE a :operand",
            "ExpressionAttributeValues": {":operand": operand}
        });
        let mut items = vec![];
        if own_condition {
            update["ConditionExpression"] = bool_comparison["ConditionExpression"].clone();
            update["ExpressionAttributeValues"][":t"] = json!({"BOOL": true});
        } else {
            items.push(json!({"ConditionCheck": {
                "TableName": "Tbl", "Key": {"pk": {"S": "other"}},
                "ConditionExpression": bool_comparison["ConditionExpression"],
                "ExpressionAttributeValues": bool_comparison["ExpressionAttributeValues"]
            }}));
        }
        items.insert(0, json!({"Update": update}));
        format!(
            "{:?}",
            db.transact_write_items(request(json!({"TransactItems": items})))
        )
    };
    for own_condition in [false, true] {
        let as_before = with_operand(json!({"SS": ["x"]}), own_condition);
        assert!(as_before.contains("operand type: BOOL"), "{as_before}");
        assert_eq!(
            with_operand(json!({"S": "x"}), own_condition),
            as_before,
            "own condition: {own_condition}"
        );
    }
    assert_eq!(stored(&db, "k"), None);
}

/// An Update over the statement limit, in the Update that holds the refusal
/// or in another, is judged only once nothing else is wrong. No capture
/// orders it against the refusal, so the refusal keeps the answer it had,
/// and nothing is applied.
#[test]
fn an_update_over_the_statement_limit_beside_it_does_not_change_the_answer() {
    let db = db();
    put(&db, &json!({"pk": {"S": "big"}, "c": {"S": "small"}}));
    let huge = json!({"S": "x".repeat(409_600)});
    let over_the_limit = json!({"Update": {
        "TableName": "Tbl", "Key": {"pk": {"S": "big"}},
        "UpdateExpression": "SET c = if_not_exists(c, :v)",
        "ExpressionAttributeValues": {":v": huge}
    }});
    let as_one_update = json!({"Update": {
        "TableName": "Tbl", "Key": {"pk": {"S": "big"}},
        "UpdateExpression": "SET c = if_not_exists(c, :v) DELETE a :operand",
        "ExpressionAttributeValues": {":v": huge, ":operand": {"S": "x"}}
    }});

    // On its own the Update over the limit is refused in UpdateItem's words.
    match db.transact_write_items(request(json!({"TransactItems": [over_the_limit]}))) {
        Err(DynoxideError::ValidationException(message)) => assert_eq!(
            message,
            "Item size to update has exceeded the maximum allowed size"
        ),
        other => panic!("on its own: expected a ValidationException, got {other:?}"),
    }

    for (case, items) in [
        (
            "in another action",
            json!([delete_string_on(json!({"pk": {"S": "k"}})), over_the_limit]),
        ),
        ("in the same Update", json!([as_one_update])),
    ] {
        assert_refused(
            db.transact_write_items(request(json!({"TransactItems": items}))),
            "STRING",
        );
        assert_eq!(stored(&db, "k"), None, "{case}");
        assert_eq!(
            stored(&db, "big"),
            Some(json!({"pk": {"S": "big"}, "c": {"S": "small"}})),
            "{case}"
        );
    }
}

#[cfg(feature = "http-server")]
#[tokio::test]
async fn over_http_the_refusal_is_a_top_level_validation_exception() {
    let db = db();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { dynoxide::server::serve_on(listener, db).await });
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let resp = reqwest::Client::new()
        .post(&url)
        .header("x-amz-target", "DynamoDB_20120810.TransactWriteItems")
        .header("content-type", "application/x-amz-json-1.0")
        .header(
            "authorization",
            "AWS4-HMAC-SHA256 Credential=fakekey/20260101/us-east-1/dynamodb/aws4_request, \
             SignedHeaders=host;x-amz-date;x-amz-target, Signature=fakesig",
        )
        .header("x-amz-date", "20260101T000000Z")
        .body(delete_beside_a_put("k", json!({"S": "x"}), "witness").to_string())
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status().as_u16(), 400);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(
        body["__type"], "com.amazon.coral.validate#ValidationException",
        "{body}"
    );
    assert_eq!(body["message"], refusal("STRING"), "{body}");
}
