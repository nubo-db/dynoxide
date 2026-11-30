//! The words UpdateItem uses for three refusals, each captured on DynamoDB in
//! eu-west-2, 2026-11-29:
//!
//! - a SET `+` or `-`, or an ADD, whose result needs more than 38 significant
//!   digits is `Number overflow. Attempting to store a number with magnitude
//!   larger than supported range`, the refusal a sum past the number range
//!   gets, with nothing in front of it;
//! - an empty set among `ExpressionAttributeValues` is refused in the set's
//!   own words inside the `1 validation error detected: ` envelope, without
//!   the `ExpressionAttributeValues contains invalid value` wrapper and the
//!   key that other refused values carry;
//! - a legacy `AttributeUpdates` ADD of a Binary value is refused inside that
//!   envelope too.
//!
//! This file mixes those captured rows with extensions of them: the overflow
//! at other depths of an expression, and on the legacy ADD and transacted
//! Update routes. Each extension says "Not captured" where it stands.

use dynoxide::Database;
use serde_json::{Value, json};

const OVERFLOW: &str =
    "Number overflow. Attempting to store a number with magnitude larger than supported range";
const ENVELOPE: &str = "1 validation error detected: ";
const NINES: &str = "99999999999999999999999999999999999999";
const LARGEST: &str = "99999999999999999999999999999999999999E+88";

fn request<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

fn create_table_request() -> Value {
    json!({
        "TableName": "Tbl",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST"
    })
}

fn db_with(item: Value) -> Database {
    let db = Database::memory().unwrap();
    db.create_table(request(create_table_request())).unwrap();
    db.put_item(request(json!({"TableName": "Tbl", "Item": item})))
        .unwrap();
    db
}

fn stored(db: &Database) -> Value {
    let item = db
        .get_item(request(json!({
            "TableName": "Tbl", "Key": {"pk": {"S": "k"}}, "ConsistentRead": true
        })))
        .unwrap()
        .item
        .unwrap();
    serde_json::to_value(item).unwrap()
}

/// UpdateItem on the one item with `extra` merged in: the refusal's message,
/// or "ok".
fn update(db: &Database, extra: Value) -> String {
    let mut body = json!({"TableName": "Tbl", "Key": {"pk": {"S": "k"}}});
    for (name, value) in extra.as_object().unwrap() {
        body[name] = value.clone();
    }
    match db.update_item(request(body)) {
        Ok(_) => "ok".to_string(),
        Err(e) => e.to_string(),
    }
}

/// (case, stored number, UpdateExpression, the operand `:m`)
const OVERFLOWS: &[(&str, &str, &str, &str)] = &[
    ("38 nines plus 2 by SET", NINES, "SET v = v + :m", "2"),
    ("38 nines plus 9 by ADD", NINES, "ADD v :m", "9"),
    (
        "the largest number plus itself by SET",
        LARGEST,
        "SET v = v + :m",
        LARGEST,
    ),
    (
        "the largest number plus itself by ADD",
        LARGEST,
        "ADD v :m",
        LARGEST,
    ),
    (
        "the most negative number less the largest by SET",
        "-99999999999999999999999999999999999999E+88",
        "SET v = v - :m",
        LARGEST,
    ),
];

#[test]
fn a_result_needing_more_than_38_digits_is_a_number_overflow() {
    assert_eq!(OVERFLOWS.len(), 5, "a case was added or lost");
    for (case, held, expression, operand) in OVERFLOWS {
        let db = db_with(json!({"pk": {"S": "k"}, "v": {"N": held}}));
        // The number as it reads back, which spells an exponent out.
        let before = stored(&db);
        let message = update(
            &db,
            json!({
                "UpdateExpression": expression,
                "ExpressionAttributeValues": {":m": {"N": operand}}
            }),
        );
        assert_eq!(message, OVERFLOW, "{case}");
        assert_eq!(stored(&db), before, "{case}");
    }
}

#[test]
fn a_result_that_carries_to_one_digit_is_stored() {
    for expression in ["SET v = v + :m", "ADD v :m"] {
        let db = db_with(json!({"pk": {"S": "k"}, "v": {"N": NINES}}));
        let message = update(
            &db,
            json!({
                "UpdateExpression": expression,
                "ExpressionAttributeValues": {":m": {"N": "1"}}
            }),
        );
        assert_eq!(message, "ok", "{expression}");
        assert_eq!(
            stored(&db)["v"],
            json!({"N": "100000000000000000000000000000000000000"}),
            "{expression}"
        );
    }
}

#[test]
fn an_overflow_inside_parentheses_or_a_list_element_is_refused_the_same_way() {
    // Not captured at these depths: the sum is refused where it is worked out.
    let item = json!({"pk": {"S": "k"}, "v": {"N": NINES}, "l": {"L": [{"N": NINES}]}});
    for expression in ["SET w = (v + :m)", "SET l[0] = l[0] + :m", "ADD l[0] :m"] {
        let db = db_with(item.clone());
        let message = update(
            &db,
            json!({
                "UpdateExpression": expression,
                "ExpressionAttributeValues": {":m": {"N": "2"}}
            }),
        );
        assert_eq!(message, OVERFLOW, "{expression}");
        assert_eq!(stored(&db), item, "{expression}");
    }
}

/// (case, UpdateExpression, the empty set, the refusal after "One or more
/// parameter values were invalid: ")
const EMPTY_SETS: &[(&str, &str, &str, &str)] = &[
    (
        "ADD an empty string set",
        "ADD tags :e",
        "SS",
        "An string set  may not be empty",
    ),
    (
        "DELETE an empty string set",
        "DELETE tags :e",
        "SS",
        "An string set  may not be empty",
    ),
    (
        "ADD an empty number set",
        "ADD nums :e",
        "NS",
        "An number set  may not be empty",
    ),
    (
        "ADD an empty binary set",
        "ADD blobs :e",
        "BS",
        "Binary sets should not be empty",
    ),
    (
        "SET a top-level attribute to an empty string set",
        "SET fresh = :e",
        "SS",
        "An string set  may not be empty",
    ),
    (
        "SET a nested attribute to an empty string set",
        "SET wrapper.fresh = :e",
        "SS",
        "An string set  may not be empty",
    ),
];

fn sets_item() -> Value {
    json!({
        "pk": {"S": "k"},
        "tags": {"SS": ["only"]},
        "nums": {"NS": ["1"]},
        "blobs": {"BS": ["YQ=="]},
        "wrapper": {"M": {}}
    })
}

#[test]
fn an_empty_set_value_is_refused_in_its_own_words_inside_the_envelope() {
    assert_eq!(EMPTY_SETS.len(), 6, "a case was added or lost");
    for (case, expression, set_type, wanted) in EMPTY_SETS {
        let db = db_with(sets_item());
        let message = update(
            &db,
            json!({
                "UpdateExpression": expression,
                "ExpressionAttributeValues": {":e": {*set_type: []}}
            }),
        );
        assert_eq!(
            message,
            format!("{ENVELOPE}One or more parameter values were invalid: {wanted}"),
            "{case}"
        );
        assert_eq!(stored(&db), sets_item(), "{case}");
    }
}

#[test]
fn a_set_with_a_member_still_applies() {
    let db = db_with(sets_item());
    for (expression, value) in [
        ("ADD tags :e", json!({"SS": ["more"]})),
        ("ADD nums :e", json!({"NS": ["2"]})),
        ("ADD blobs :e", json!({"BS": ["Yg=="]})),
    ] {
        let message = update(
            &db,
            json!({"UpdateExpression": expression, "ExpressionAttributeValues": {":e": value}}),
        );
        assert_eq!(message, "ok", "{expression}");
    }
    let item = stored(&db);
    assert_eq!(item["tags"], json!({"SS": ["more", "only"]}));
    assert_eq!(item["nums"], json!({"NS": ["1", "2"]}));
    assert_eq!(item["blobs"], json!({"BS": ["YQ==", "Yg=="]}));
}

#[test]
fn a_legacy_add_and_a_transacted_update_refuse_the_same_sum_in_the_same_words() {
    // Not captured on either route: both run the arithmetic that UpdateItem's
    // SET and ADD run, so the refusal is the same one.
    let db = db_with(json!({"pk": {"S": "k"}, "v": {"N": NINES}}));
    let before = stored(&db);
    let message = update(
        &db,
        json!({"AttributeUpdates": {"v": {"Action": "ADD", "Value": {"N": "9"}}}}),
    );
    assert_eq!(message, OVERFLOW);

    let err = db
        .transact_write_items(request(json!({"TransactItems": [{"Update": {
            "TableName": "Tbl",
            "Key": {"pk": {"S": "k"}},
            "UpdateExpression": "SET v = v + :m",
            "ExpressionAttributeValues": {":m": {"N": "2"}}
        }}]})))
        .unwrap_err();
    match err {
        dynoxide::DynoxideError::TransactionCanceledException(_, reasons) => {
            assert_eq!(reasons[0].code, "ValidationError");
            assert_eq!(reasons[0].message.as_deref(), Some(OVERFLOW));
        }
        other => panic!("expected a cancellation, got {other:?}"),
    }
    assert_eq!(stored(&db), before);
}

#[test]
fn a_legacy_add_of_a_binary_value_is_refused_inside_the_envelope() {
    let item = json!({"pk": {"S": "k"}, "blob": {"B": "eA=="}, "blobs": {"BS": ["YQ=="]}});
    let db = db_with(item.clone());
    let message = update(
        &db,
        json!({"AttributeUpdates": {"blob": {"Action": "ADD", "Value": {"B": "eQ=="}}}}),
    );
    assert_eq!(
        message,
        format!(
            "{ENVELOPE}One or more parameter values were invalid: \
             ADD action is not supported for the type B"
        )
    );
    assert_eq!(stored(&db), item);

    // The same action on a binary set applies.
    let message = update(
        &db,
        json!({"AttributeUpdates": {"blobs": {"Action": "ADD", "Value": {"BS": ["eg=="]}}}}),
    );
    assert_eq!(message, "ok");
    assert_eq!(stored(&db)["blobs"], json!({"BS": ["YQ==", "eg=="]}));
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

    async fn refusal(url: &str, extra: Value) -> Value {
        let mut body = json!({"TableName": "Tbl", "Key": {"pk": {"S": "k"}}});
        for (name, value) in extra.as_object().unwrap() {
            body[name] = value.clone();
        }
        let (status, answer) = send(url, "UpdateItem", body).await;
        assert_eq!(status, 400, "{extra}: {answer}");
        assert_eq!(
            answer["__type"], "com.amazon.coral.validate#ValidationException",
            "{extra}"
        );
        answer["message"].clone()
    }

    #[tokio::test]
    async fn the_wire_answers_carry_the_same_words() {
        let url = start().await;
        assert_eq!(
            send(&url, "CreateTable", create_table_request()).await.0,
            200
        );
        let mut item = sets_item();
        item["v"] = json!({"N": NINES});
        item["blob"] = json!({"B": "eA=="});
        let put = json!({"TableName": "Tbl", "Item": item});
        assert_eq!(send(&url, "PutItem", put).await.0, 200);

        for expression in ["SET v = v + :m", "ADD v :m"] {
            let message = refusal(
                &url,
                json!({
                    "UpdateExpression": expression,
                    "ExpressionAttributeValues": {":m": {"N": "2"}}
                }),
            )
            .await;
            assert_eq!(message, OVERFLOW, "{expression}");
        }
        for (case, expression, set_type, wanted) in EMPTY_SETS {
            let message = refusal(
                &url,
                json!({
                    "UpdateExpression": expression,
                    "ExpressionAttributeValues": {":e": {*set_type: []}}
                }),
            )
            .await;
            assert_eq!(
                message,
                format!("{ENVELOPE}One or more parameter values were invalid: {wanted}"),
                "{case}"
            );
        }
        let message = refusal(
            &url,
            json!({"AttributeUpdates": {"blob": {"Action": "ADD", "Value": {"B": "eQ=="}}}}),
        )
        .await;
        assert_eq!(
            message,
            format!(
                "{ENVELOPE}One or more parameter values were invalid: \
                 ADD action is not supported for the type B"
            )
        );
    }
}
