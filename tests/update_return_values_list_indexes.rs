//! `ReturnValues` UPDATED_OLD and UPDATED_NEW for an update whose target goes
//! through a list index. DynamoDB reads each target path, as the expression
//! wrote it, in the item as it was (UPDATED_OLD) or as it is now
//! (UPDATED_NEW), leaves out a path that isn't there, and rebuilds the rest
//! around the touched values only: a list holds just the addressed elements,
//! packed together in index order, and a map inside it just the addressed
//! children. Dynoxide used to return the whole top-level list.
//!
//! Reading the path as written is what makes the odd rows fall out. A SET past
//! the end appends, so the index it named still isn't there afterwards and
//! nothing is returned, unless it named the first free index. A REMOVE returns
//! under UPDATED_NEW whichever element moved down into the index it named.
//!
//! Captured on DynamoDB in eu-west-2 and us-west-2, 2026-11-29, with the same
//! answers in both. This file mixes those captured rows with an extension of
//! them, which says "Not captured" where it stands.

use dynoxide::Database;
use serde_json::{Value, json};

/// (case, item beside the key, UpdateExpression, ExpressionAttributeNames,
/// ExpressionAttributeValues, ReturnValues, the `Attributes` returned or
/// `null` for none)
type Case = (
    &'static str,
    &'static str,
    &'static str,
    &'static str,
    &'static str,
    &'static str,
    &'static str,
);

const STRINGS: &str = r#"{"l":{"L":[{"S":"x0"},{"S":"x1"},{"S":"x2"}]},"other":{"S":"keep"}}"#;
const NUMBERS: &str = r#"{"l":{"L":[{"N":"10"},{"N":"20"}]}}"#;
const ELEMENTS: &str = r#"{"l":{"L":[
    {"M":{"status":{"S":"open"},"note":{"S":"n0"}}},
    {"M":{"status":{"S":"pending"},"note":{"S":"n1"}}},
    {"M":{"status":{"S":"closed"},"note":{"S":"n2"}}}]}}"#;
const NESTED: &str = r#"{
    "m":{"M":{"l":{"L":[{"S":"p"},{"S":"q"}]}}},
    "ll":{"L":[{"L":[{"S":"a"},{"S":"b"}]}]},
    "lm":{"L":[{"M":{"a":{"S":"1"},"b":{"S":"2"}}}]}}"#;
const SETS: &str = r#"{"l":{"L":[{"SS":["a","b"]},{"S":"s"}]}}"#;
const ONE_MEMBER: &str = r#"{"l":{"L":[{"SS":["b"]},{"S":"s"}]}}"#;

const CASES: &[Case] = &[
    (
        "SET l[i], the old element",
        STRINGS,
        "SET l[1] = :v",
        "{}",
        r#"{":v":{"S":"z1"}}"#,
        "UPDATED_OLD",
        r#"{"l":{"L":[{"S":"x1"}]}}"#,
    ),
    (
        "SET l[i], the new element",
        STRINGS,
        "SET l[1] = :v",
        "{}",
        r#"{":v":{"S":"z1"}}"#,
        "UPDATED_NEW",
        r#"{"l":{"L":[{"S":"z1"}]}}"#,
    ),
    (
        "two SET clauses come back in index order, new",
        STRINGS,
        "SET l[2] = :b, l[0] = :a",
        "{}",
        r#"{":a":{"S":"A"},":b":{"S":"B"}}"#,
        "UPDATED_NEW",
        r#"{"l":{"L":[{"S":"A"},{"S":"B"}]}}"#,
    ),
    (
        "two SET clauses come back in index order, old",
        STRINGS,
        "SET l[2] = :b, l[0] = :a",
        "{}",
        r#"{":a":{"S":"A"},":b":{"S":"B"}}"#,
        "UPDATED_OLD",
        r#"{"l":{"L":[{"S":"x0"},{"S":"x2"}]}}"#,
    ),
    (
        "a swap returns both new elements",
        STRINGS,
        "SET l[0] = l[1], l[1] = l[0]",
        "{}",
        "{}",
        "UPDATED_NEW",
        r#"{"l":{"L":[{"S":"x1"},{"S":"x0"}]}}"#,
    ),
    (
        "SET past the end appends and returns nothing new",
        STRINGS,
        "SET l[10] = :v",
        "{}",
        r#"{":v":{"S":"w"}}"#,
        "UPDATED_NEW",
        "null",
    ),
    (
        "SET past the end had nothing old",
        STRINGS,
        "SET l[10] = :v",
        "{}",
        r#"{":v":{"S":"w"}}"#,
        "UPDATED_OLD",
        "null",
    ),
    (
        "SET at the first free index returns the appended element",
        STRINGS,
        "SET l[3] = :v",
        "{}",
        r#"{":v":{"S":"B"}}"#,
        "UPDATED_NEW",
        r#"{"l":{"L":[{"S":"B"}]}}"#,
    ),
    (
        "REMOVE l[i] returns the element that moved into the index",
        STRINGS,
        "REMOVE l[1]",
        "{}",
        "{}",
        "UPDATED_NEW",
        r#"{"l":{"L":[{"S":"x2"}]}}"#,
    ),
    (
        "REMOVE of the last element has nothing new",
        STRINGS,
        "REMOVE l[2]",
        "{}",
        "{}",
        "UPDATED_NEW",
        "null",
    ),
    (
        "REMOVE l[i] returns the removed element as the old value",
        STRINGS,
        "REMOVE l[1]",
        "{}",
        "{}",
        "UPDATED_OLD",
        r#"{"l":{"L":[{"S":"x1"}]}}"#,
    ),
    (
        "REMOVE of two indexes reads the new list at the positions named",
        STRINGS,
        "REMOVE l[0], l[2]",
        "{}",
        "{}",
        "UPDATED_NEW",
        r#"{"l":{"L":[{"S":"x1"}]}}"#,
    ),
    (
        "REMOVE of two indexes returns both old elements",
        STRINGS,
        "REMOVE l[0], l[2]",
        "{}",
        "{}",
        "UPDATED_OLD",
        r#"{"l":{"L":[{"S":"x0"},{"S":"x2"}]}}"#,
    ),
    (
        "REMOVE past the end has nothing new",
        STRINGS,
        "REMOVE l[9]",
        "{}",
        "{}",
        "UPDATED_NEW",
        "null",
    ),
    (
        "REMOVE past the end has nothing old",
        STRINGS,
        "REMOVE l[9]",
        "{}",
        "{}",
        "UPDATED_OLD",
        "null",
    ),
    (
        "a child of a list element, old, through placeholders",
        ELEMENTS,
        "SET #l[1].#n = :v",
        r##"{"#l":"l","#n":"note"}"##,
        r#"{":v":{"S":"n1-updated"}}"#,
        "UPDATED_OLD",
        r#"{"l":{"L":[{"M":{"note":{"S":"n1"}}}]}}"#,
    ),
    (
        "a child of a list element, new",
        ELEMENTS,
        "SET #l[2].#k = :v",
        r##"{"#l":"l","#k":"status"}"##,
        r#"{":v":{"S":"reopened"}}"#,
        "UPDATED_NEW",
        r#"{"l":{"L":[{"M":{"status":{"S":"reopened"}}}]}}"#,
    ),
    (
        "a list inside a map, old",
        NESTED,
        "SET m.l[1] = :v",
        "{}",
        r#"{":v":{"S":"P"}}"#,
        "UPDATED_OLD",
        r#"{"m":{"M":{"l":{"L":[{"S":"q"}]}}}}"#,
    ),
    (
        "a list inside a map, new",
        NESTED,
        "SET m.l[1] = :v",
        "{}",
        r#"{":v":{"S":"P"}}"#,
        "UPDATED_NEW",
        r#"{"m":{"M":{"l":{"L":[{"S":"P"}]}}}}"#,
    ),
    (
        "a list inside a list",
        NESTED,
        "SET ll[0][1] = :v",
        "{}",
        r#"{":v":{"S":"Q"}}"#,
        "UPDATED_NEW",
        r#"{"ll":{"L":[{"L":[{"S":"Q"}]}]}}"#,
    ),
    (
        "REMOVE of a child of a list element, old",
        NESTED,
        "REMOVE lm[0].a",
        "{}",
        "{}",
        "UPDATED_OLD",
        r#"{"lm":{"L":[{"M":{"a":{"S":"1"}}}]}}"#,
    ),
    (
        "REMOVE of a child of a list element has nothing new",
        NESTED,
        "REMOVE lm[0].b",
        "{}",
        "{}",
        "UPDATED_NEW",
        "null",
    ),
    (
        "ADD to a list element, old",
        NUMBERS,
        "ADD l[1] :n",
        "{}",
        r#"{":n":{"N":"5"}}"#,
        "UPDATED_OLD",
        r#"{"l":{"L":[{"N":"20"}]}}"#,
    ),
    (
        "ADD to a list element, new",
        NUMBERS,
        "ADD l[1] :n",
        "{}",
        r#"{":n":{"N":"5"}}"#,
        "UPDATED_NEW",
        r#"{"l":{"L":[{"N":"25"}]}}"#,
    ),
    (
        "ADD past the end appends and returns nothing",
        NUMBERS,
        "ADD l[9] :n",
        "{}",
        r#"{":n":{"N":"1"}}"#,
        "UPDATED_NEW",
        "null",
    ),
    (
        "DELETE from a set held in a list element",
        SETS,
        "DELETE l[0] :m",
        "{}",
        r#"{":m":{"SS":["a"]}}"#,
        "UPDATED_NEW",
        r#"{"l":{"L":[{"SS":["b"]}]}}"#,
    ),
    (
        "DELETE of the last member removes the element, and the next moves in",
        ONE_MEMBER,
        "DELETE l[0] :m",
        "{}",
        r#"{":m":{"SS":["b"]}}"#,
        "UPDATED_NEW",
        r#"{"l":{"L":[{"S":"s"}]}}"#,
    ),
    (
        "a new top-level attribute had no old value",
        STRINGS,
        "SET fresh = :v",
        "{}",
        r#"{":v":{"S":"new"}}"#,
        "UPDATED_OLD",
        "null",
    ),
];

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

fn item_with_key(item: &str) -> Value {
    let mut item: Value = serde_json::from_str(item).unwrap();
    item["pk"] = json!({"S": "k"});
    item
}

fn update_request(case: &Case) -> Value {
    let (_, _, expression, names, values, return_values, _) = case;
    let mut body = json!({
        "TableName": "Tbl",
        "Key": {"pk": {"S": "k"}},
        "UpdateExpression": expression,
        "ReturnValues": return_values
    });
    let names: Value = serde_json::from_str(names).unwrap();
    let values: Value = serde_json::from_str(values).unwrap();
    if names.as_object().is_some_and(|m| !m.is_empty()) {
        body["ExpressionAttributeNames"] = names;
    }
    if values.as_object().is_some_and(|m| !m.is_empty()) {
        body["ExpressionAttributeValues"] = values;
    }
    body
}

fn wanted(case: &Case) -> Value {
    serde_json::from_str(case.6).unwrap()
}

#[test]
fn updated_old_and_updated_new_hold_only_the_touched_list_elements() {
    assert_eq!(CASES.len(), 28, "a case was added or lost");
    for case in CASES {
        let db = Database::memory().unwrap();
        db.create_table(request(create_table_request())).unwrap();
        db.put_item(request(
            json!({"TableName": "Tbl", "Item": item_with_key(case.1)}),
        ))
        .unwrap();
        let response = db.update_item(request(update_request(case))).unwrap();
        let attributes = response
            .attributes
            .map_or(Value::Null, |a| serde_json::to_value(a).unwrap());
        assert_eq!(attributes, wanted(case), "{}", case.0);
    }
}

#[test]
fn a_many_clause_update_returns_each_touched_value_and_leaves_the_append_out() {
    let db = Database::memory().unwrap();
    db.create_table(request(create_table_request())).unwrap();
    db.put_item(request(json!({"TableName": "Tbl", "Item": {
        "pk": {"S": "k"},
        "a": {"L": [{"N": "1"}, {"N": "2"}]},
        "info": {"M": {"visits": {"N": "5"}, "tmp": {"S": "old"}}},
        "tags": {"SS": ["alpha", "beta", "gamma"]}
    }})))
    .unwrap();
    let response = db
        .update_item(request(json!({
            "TableName": "Tbl",
            "Key": {"pk": {"S": "k"}},
            "UpdateExpression":
                "SET a[0] = a[0] + :inc, a[9] = :append ADD info.visits :one \
                 REMOVE info.tmp DELETE tags :rm",
            "ExpressionAttributeValues": {
                ":inc": {"N": "5"}, ":append": {"N": "100"}, ":one": {"N": "1"},
                ":rm": {"SS": ["alpha"]}
            },
            "ReturnValues": "UPDATED_NEW"
        })))
        .unwrap();
    // The 100 appended at a[2] is stored and not returned, and the REMOVE has
    // nothing new to show.
    assert_eq!(
        serde_json::to_value(response.attributes.unwrap()).unwrap(),
        json!({
            "a": {"L": [{"N": "6"}]},
            "info": {"M": {"visits": {"N": "6"}}},
            "tags": {"SS": ["beta", "gamma"]}
        })
    );
}

#[test]
fn two_children_of_one_list_element_come_back_in_one_element() {
    // Not captured. It follows from the rule the captured rows show, and it is
    // how a ProjectionExpression of the same two paths comes back.
    let db = Database::memory().unwrap();
    db.create_table(request(create_table_request())).unwrap();
    db.put_item(request(
        json!({"TableName": "Tbl", "Item": item_with_key(ELEMENTS)}),
    ))
    .unwrap();
    let response = db
        .update_item(request(json!({
            "TableName": "Tbl",
            "Key": {"pk": {"S": "k"}},
            "UpdateExpression": "SET l[1].note = :v, l[1].#s = :v",
            "ExpressionAttributeNames": {"#s": "status"},
            "ExpressionAttributeValues": {":v": {"S": "both"}},
            "ReturnValues": "UPDATED_NEW"
        })))
        .unwrap();
    assert_eq!(
        serde_json::to_value(response.attributes.unwrap()).unwrap(),
        json!({"l": {"L": [{"M": {"note": {"S": "both"}, "status": {"S": "both"}}}]}})
    );
}

#[test]
fn all_old_and_all_new_still_return_the_whole_item() {
    for (return_values, list) in [
        ("ALL_OLD", json!([{"S": "x0"}, {"S": "x1"}, {"S": "x2"}])),
        ("ALL_NEW", json!([{"S": "x0"}, {"S": "z1"}, {"S": "x2"}])),
    ] {
        let db = Database::memory().unwrap();
        db.create_table(request(create_table_request())).unwrap();
        db.put_item(request(
            json!({"TableName": "Tbl", "Item": item_with_key(STRINGS)}),
        ))
        .unwrap();
        let response = db
            .update_item(request(json!({
                "TableName": "Tbl",
                "Key": {"pk": {"S": "k"}},
                "UpdateExpression": "SET l[1] = :v",
                "ExpressionAttributeValues": {":v": {"S": "z1"}},
                "ReturnValues": return_values
            })))
            .unwrap();
        assert_eq!(
            serde_json::to_value(response.attributes.unwrap()).unwrap(),
            json!({"pk": {"S": "k"}, "l": {"L": list}, "other": {"S": "keep"}}),
            "{return_values}"
        );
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
    async fn the_wire_response_carries_the_same_attributes() {
        let url = start().await;
        assert_eq!(
            send(&url, "CreateTable", create_table_request()).await.0,
            200
        );
        for case in CASES {
            let put = json!({"TableName": "Tbl", "Item": item_with_key(case.1)});
            assert_eq!(send(&url, "PutItem", put).await.0, 200, "{}", case.0);
            let (status, body) = send(&url, "UpdateItem", update_request(case)).await;
            assert_eq!(status, 200, "{}: {body}", case.0);
            let attributes = body.get("Attributes").cloned().unwrap_or(Value::Null);
            assert_eq!(attributes, wanted(case), "{}", case.0);
        }
    }
}
