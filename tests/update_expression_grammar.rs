//! What the UpdateExpression grammar takes and what it refuses, at the edges:
//! parentheses, a function inside a function, a second arithmetic operator,
//! what may stand between the brackets of a list index, and the order two
//! overlapping paths are named in.
//!
//! Every refusal here is DynamoDB's `ValidationException`, raised before the
//! item is read. The list index and overlap rows were captured in eu-west-2
//! and us-west-2, 2026-11-29, with the same answers in both. The first three
//! rows, and the parentheses and `if_not_exists` that are accepted, were
//! captured in eu-west-2 the same day.
//!
//! This file mixes those captured rows with extensions of them: the same
//! whitespace in a condition and a projection, and the same grammar in the
//! Update of a transaction. Each extension says "Not captured" where it
//! stands.

use dynoxide::Database;
use serde_json::{Value, json};

const LEAD: &str = "1 validation error detected: Invalid UpdateExpression: ";
const NINES: &str = "999999999999999999999999999999";

/// (case, UpdateExpression, ExpressionAttributeNames, the refusal after
/// "Invalid UpdateExpression: ")
const REFUSED: &[(&str, &str, &str, &str)] = &[
    (
        "parentheses around nothing but another pair",
        "SET n = ((:v))",
        "{}",
        "The expression has redundant parentheses;",
    ),
    (
        "list_append as the first operand of list_append",
        "SET #l = list_append(list_append(#l, :a), :b)",
        r##"{"#l":"l"}"##,
        "The function is not allowed to be used this way in an expression; function: list_append",
    ),
    (
        "a second operator after a sum in parentheses",
        "SET a[0] = (a[0] + :x) - :y",
        "{}",
        r#"Syntax error; token: "-", near: ") - :y""#,
    ),
    (
        "a negative index in a SET target",
        "SET l[-1] = :v",
        "{}",
        r#"Syntax error; token: "-", near: "[-1""#,
    ),
    (
        "a negative index in a REMOVE target",
        "REMOVE l[-1]",
        "{}",
        r#"Syntax error; token: "-", near: "[-1""#,
    ),
    (
        "a negative index in a path a SET reads",
        "SET x = l[-1]",
        "{}",
        r#"Syntax error; token: "-", near: "[-1""#,
    ),
    (
        "a name for an index",
        "SET l[a] = :v",
        "{}",
        r#"Syntax error; token: "a", near: "[a]""#,
    ),
    (
        "no index at all",
        "SET l[] = :v",
        "{}",
        r#"Syntax error; token: "]", near: "[] =""#,
    ),
    (
        "a decimal point in an index",
        "SET l[1.5] = :v",
        "{}",
        r#"Syntax error; token: ".", near: "1.5""#,
    ),
    (
        "a leading zero",
        "SET l[01] = :v",
        "{}",
        r#"Syntax error; token: "1", near: "01]""#,
    ),
    (
        "a value placeholder for an index",
        "SET l[:i] = :v",
        "{}",
        r#"Syntax error; token: ":i", near: "[:i]""#,
    ),
    (
        "a name placeholder for an index",
        "SET l[#i] = :v",
        r##"{"#i":"0"}"##,
        r##"Syntax error; token: "#i", near: "[#i]""##,
    ),
    (
        "an index one above the largest",
        "SET l[2147483648] = :v",
        "{}",
        "List index is not within the allowable range; index: [2147483648]",
    ),
    (
        "an index of thirty nines",
        "SET l[999999999999999999999999999999] = :v",
        "{}",
        "List index is not within the allowable range; index: [999999999999999999999999999999]",
    ),
    (
        "an index too large in a REMOVE target",
        "REMOVE l[2147483648]",
        "{}",
        "List index is not within the allowable range; index: [2147483648]",
    ),
    (
        "an index too large in a path a SET reads",
        "SET x = l[99999999999]",
        "{}",
        "List index is not within the allowable range; index: [99999999999]",
    ),
    (
        "a REMOVE of a map written before a SET inside it",
        "REMOVE a SET a.b = :v",
        "{}",
        "Two document paths overlap with each other; must remove or rewrite one of these paths; \
         path one: [a], path two: [a, b]",
    ),
    (
        "a SET inside a map written before a REMOVE of it",
        "SET a.b = :v REMOVE a",
        "{}",
        "Two document paths overlap with each other; must remove or rewrite one of these paths; \
         path one: [a, b], path two: [a]",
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

fn original() -> Value {
    json!({
        "pk": {"S": "k"},
        "n": {"N": "5"},
        "a": {"L": [{"N": "10"}, {"N": "20"}]},
        "l": {"L": [{"S": "a"}, {"S": "b"}, {"S": "c"}]},
        "m": {"L": [{"L": [{"S": "p"}, {"S": "q"}]}]}
    })
}

/// The values an expression names, each given something of a fitting type.
fn values_for(expression: &str) -> Value {
    let mut values = serde_json::Map::new();
    for (name, value) in [
        (":v", json!({"S": "X"})),
        (":a", json!({"L": [{"S": "y"}]})),
        (":b", json!({"L": [{"S": "z"}]})),
        (":x", json!({"N": "5"})),
        (":y", json!({"N": "3"})),
        (":i", json!({"N": "0"})),
    ] {
        if expression.contains(name) {
            values.insert(name.to_string(), value);
        }
    }
    Value::Object(values)
}

fn update_request(expression: &str, names: &str) -> Value {
    let mut body = json!({
        "TableName": "Tbl",
        "Key": {"pk": {"S": "k"}},
        "UpdateExpression": expression
    });
    let names: Value = serde_json::from_str(names).unwrap();
    if names.as_object().is_some_and(|m| !m.is_empty()) {
        body["ExpressionAttributeNames"] = names;
    }
    let values = values_for(expression);
    if values.as_object().is_some_and(|m| !m.is_empty()) {
        body["ExpressionAttributeValues"] = values;
    }
    body
}

fn setup() -> Database {
    let db = Database::memory().unwrap();
    db.create_table(request(create_table_request())).unwrap();
    db.put_item(request(json!({"TableName": "Tbl", "Item": original()})))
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

fn apply(db: &Database, expression: &str, values: Value) {
    let mut body = json!({
        "TableName": "Tbl",
        "Key": {"pk": {"S": "k"}},
        "UpdateExpression": expression
    });
    if values.as_object().is_some_and(|m| !m.is_empty()) {
        body["ExpressionAttributeValues"] = values;
    }
    db.update_item(request(body))
        .unwrap_or_else(|e| panic!("{expression}: {e}"));
}

#[test]
fn each_malformed_expression_is_refused_and_the_item_left_alone() {
    assert_eq!(REFUSED.len(), 18, "a case was added or lost");
    assert!(REFUSED[13].1.contains(NINES));
    let db = setup();
    for (case, expression, names, wanted) in REFUSED {
        let err = db
            .update_item(request(update_request(expression, names)))
            .expect_err(case);
        assert_eq!(err.to_string(), format!("{LEAD}{wanted}"), "{case}");
        assert_eq!(stored(&db), original(), "{case}");
    }
}

#[test]
fn one_pair_of_parentheses_around_a_sum_is_accepted() {
    let db = setup();
    apply(
        &db,
        "SET n = (:a + :b)",
        json!({":a": {"N": "1"}, ":b": {"N": "2"}}),
    );
    apply(&db, "SET a[0] = (a[0] + :x)", json!({":x": {"N": "5"}}));
    let item = stored(&db);
    assert_eq!(item["n"], json!({"N": "3"}));
    assert_eq!(item["a"], json!({"L": [{"N": "15"}, {"N": "20"}]}));
}

#[test]
fn if_not_exists_inside_list_append_is_accepted() {
    let db = setup();
    let body = json!({
        "TableName": "Tbl",
        "Key": {"pk": {"S": "k"}},
        "UpdateExpression": "SET #f = list_append(if_not_exists(#f, :empty), :c)",
        "ExpressionAttributeNames": {"#f": "fresh"},
        "ExpressionAttributeValues": {":empty": {"L": []}, ":c": {"L": [{"N": "9"}]}}
    });
    db.update_item(request(body)).unwrap();
    assert_eq!(stored(&db)["fresh"], json!({"L": [{"N": "9"}]}));
}

#[test]
fn whitespace_inside_and_before_the_brackets_is_accepted() {
    let db = setup();
    apply(&db, "SET l[ 1 ] = :v", json!({":v": {"S": "X"}}));
    apply(&db, "SET l [2] = :v", json!({":v": {"S": "Y"}}));
    apply(&db, "SET m[0] [1] = :v", json!({":v": {"S": "Q"}}));
    let item = stored(&db);
    assert_eq!(
        item["l"],
        json!({"L": [{"S": "a"}, {"S": "X"}, {"S": "Y"}]})
    );
    assert_eq!(item["m"], json!({"L": [{"L": [{"S": "p"}, {"S": "Q"}]}]}));
}

#[test]
fn the_largest_index_is_accepted_and_appends() {
    let db = setup();
    apply(&db, "SET l[2147483647] = :v", json!({":v": {"S": "X"}}));
    assert_eq!(
        stored(&db)["l"],
        json!({"L": [{"S": "a"}, {"S": "b"}, {"S": "c"}, {"S": "X"}]})
    );
}

#[test]
fn a_condition_and_a_projection_read_whitespace_in_an_index_the_same_way() {
    // Not captured for these two: one tokenizer reads every expression, so
    // they take the whitespace an UpdateExpression takes.
    let db = setup();
    db.update_item(request(json!({
        "TableName": "Tbl",
        "Key": {"pk": {"S": "k"}},
        "UpdateExpression": "SET n = :x",
        "ConditionExpression": "l[ 1 ] = :v",
        "ExpressionAttributeValues": {":x": {"N": "6"}, ":v": {"S": "b"}}
    })))
    .unwrap();
    assert_eq!(stored(&db)["n"], json!({"N": "6"}));

    let projected = db
        .get_item(request(json!({
            "TableName": "Tbl",
            "Key": {"pk": {"S": "k"}},
            "ProjectionExpression": "l[ 2 ]"
        })))
        .unwrap()
        .item
        .unwrap();
    assert_eq!(
        serde_json::to_value(projected).unwrap()["l"],
        json!({"L": [{"S": "c"}]})
    );
}

/// The nested `list_append` cases captured against eu-west-2 on 4 December
/// 2026, on an item whose `l` is `["x"]`, with `:a` `["a"]` and `:b` `["b"]`:
/// the expression, and whether DynamoDB refused it. A pair of parentheses
/// around the inner `list_append` doesn't get it past either refusal, and one
/// around a `list_append` that nests nothing is accepted.
const CAPTURED_NESTING: [(&str, bool); 5] = [
    ("SET #l = list_append((list_append(#l, :a)), :b)", true),
    ("SET #l = if_not_exists(#l, (list_append(:a, :b)))", true),
    ("SET #l = list_append(list_append(#l, :a), :b)", true),
    ("SET #l = (list_append(#l, :a))", false),
    ("SET #l = if_not_exists(#l, list_append(:a, :b))", true),
];

/// UpdateItem's refusal of a captured nesting case.
const NESTING_REFUSED: &str = "1 validation error detected: Invalid UpdateExpression: \
     The function is not allowed to be used this way in an expression; function: list_append";

/// The same refusal for the Update of a TransactWriteItems: without the
/// envelope, and not wrapped in a TransactionCanceledException.
const TRANSACTED_NESTING_REFUSED: &str = "Invalid UpdateExpression: The function is not \
     allowed to be used this way in an expression; function: list_append";

/// The captured item, and the UpdateItem body for a captured expression,
/// naming `:b` only when it uses it.
fn captured_item() -> Value {
    json!({"pk": {"S": "cap"}, "l": {"L": [{"S": "x"}]}})
}

fn captured_update(expression: &str) -> Value {
    let mut values = json!({":a": {"L": [{"S": "a"}]}});
    if expression.contains(":b") {
        values[":b"] = json!({"L": [{"S": "b"}]});
    }
    json!({
        "TableName": "Tbl",
        "Key": {"pk": {"S": "cap"}},
        "UpdateExpression": expression,
        "ExpressionAttributeNames": {"#l": "l"},
        "ExpressionAttributeValues": values
    })
}

fn captured_l(db: &Database) -> Value {
    let item = db
        .get_item(request(json!({
            "TableName": "Tbl", "Key": {"pk": {"S": "cap"}}, "ConsistentRead": true
        })))
        .unwrap()
        .item
        .unwrap();
    serde_json::to_value(item).unwrap()["l"].clone()
}

#[test]
fn the_captured_nesting_cases_are_answered_as_dynamodb_answered_them() {
    let db = setup();
    let put = || {
        db.put_item(request(
            json!({"TableName": "Tbl", "Item": captured_item()}),
        ))
        .unwrap();
    };
    let mut checked = 0;
    for (expression, refused) in CAPTURED_NESTING {
        let update = captured_update(expression);

        put();
        let answer = db.update_item(request(update.clone()));
        put();
        let transacted =
            db.transact_write_items(request(json!({"TransactItems": [{"Update": update}]})));
        if refused {
            let err = answer.expect_err(expression);
            assert!(
                matches!(&err, dynoxide::DynoxideError::ValidationException(m) if m == NESTING_REFUSED),
                "{expression}: {err:?}"
            );
            let err = transacted.expect_err(expression);
            assert!(
                matches!(&err, dynoxide::DynoxideError::ValidationException(m)
                    if m == TRANSACTED_NESTING_REFUSED),
                "{expression} in a transaction: {err:?}"
            );
            assert_eq!(captured_l(&db), captured_item()["l"], "{expression}");
        } else {
            answer.unwrap_or_else(|e| panic!("{expression}: {e}"));
            transacted.unwrap_or_else(|e| panic!("{expression} in a transaction: {e}"));
            assert_eq!(
                captured_l(&db),
                json!({"L": [{"S": "x"}, {"S": "a"}]}),
                "{expression}"
            );
        }
        checked += 1;
    }
    assert_eq!(checked, 5);
}

#[test]
fn a_transacted_update_reads_its_expression_by_the_same_grammar() {
    // Not captured for a transaction: the Update of a TransactWriteItems
    // shares UpdateItem's parser, and this holds the two together.
    let db = setup();
    for (case, expression, names, _) in REFUSED {
        let update = update_request(expression, names);
        let err = db
            .transact_write_items(request(json!({"TransactItems": [{"Update": update}]})))
            .expect_err(case);
        assert!(
            matches!(err, dynoxide::DynoxideError::ValidationException(..)),
            "{case}: {err:?}"
        );
        assert_eq!(stored(&db), original(), "{case}");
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
    async fn the_captured_nesting_cases_are_answered_over_http_as_dynamodb_answered_them() {
        let url = start().await;
        assert_eq!(
            send(&url, "CreateTable", create_table_request()).await.0,
            200
        );
        let put = || {
            send(
                &url,
                "PutItem",
                json!({"TableName": "Tbl", "Item": captured_item()}),
            )
        };
        let get = json!({"TableName": "Tbl", "Key": {"pk": {"S": "cap"}}, "ConsistentRead": true});
        let mut checked = 0;
        for (expression, refused) in CAPTURED_NESTING {
            let update = captured_update(expression);
            let transact = json!({"TransactItems": [{"Update": update.clone()}]});
            for (operation, body, message) in [
                ("UpdateItem", update, NESTING_REFUSED),
                ("TransactWriteItems", transact, TRANSACTED_NESTING_REFUSED),
            ] {
                assert_eq!(put().await.0, 200);
                let (status, answer) = send(&url, operation, body).await;
                let l = send(&url, "GetItem", get.clone()).await.1["Item"]["l"].clone();
                if refused {
                    assert_eq!(status, 400, "{operation} {expression}: {answer}");
                    assert_eq!(
                        answer,
                        json!({
                            "__type": "com.amazon.coral.validate#ValidationException",
                            "message": message
                        }),
                        "{operation} {expression}"
                    );
                    assert_eq!(l, captured_item()["l"], "{operation} {expression}");
                } else {
                    assert_eq!(status, 200, "{operation} {expression}: {answer}");
                    assert_eq!(
                        l,
                        json!({"L": [{"S": "x"}, {"S": "a"}]}),
                        "{operation} {expression}"
                    );
                }
                checked += 1;
            }
        }
        assert_eq!(checked, 10);
    }

    #[tokio::test]
    async fn the_wire_refusal_is_a_validation_exception_in_the_same_words() {
        let url = start().await;
        assert_eq!(
            send(&url, "CreateTable", create_table_request()).await.0,
            200
        );
        let put = json!({"TableName": "Tbl", "Item": original()});
        assert_eq!(send(&url, "PutItem", put).await.0, 200);
        for (case, expression, names, wanted) in REFUSED {
            let (status, body) = send(&url, "UpdateItem", update_request(expression, names)).await;
            assert_eq!(status, 400, "{case}: {body}");
            assert_eq!(
                body["__type"], "com.amazon.coral.validate#ValidationException",
                "{case}"
            );
            assert_eq!(body["message"], format!("{LEAD}{wanted}"), "{case}");
        }
        let get = json!({"TableName": "Tbl", "Key": {"pk": {"S": "k"}}, "ConsistentRead": true});
        assert_eq!(send(&url, "GetItem", get).await.1["Item"], original());
    }
}
