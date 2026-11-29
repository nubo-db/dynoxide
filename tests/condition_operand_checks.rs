//! What DynamoDB refuses about the operands of a condition before it looks at
//! any item, and in what words.
//!
//! Captured on DynamoDB in eu-west-2, 2026-11-29. A ConditionExpression on
//! PutItem, UpdateItem and DeleteItem answers in the request-validation
//! envelope; a FilterExpression on Query and Scan answers bare and names
//! itself.

use dynoxide::Database;
use dynoxide::DynoxideError;
use serde_json::{Value, json};

fn request<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

/// Table `Tbl` keyed on `pk` and `sk`, holding one item.
fn db() -> Database {
    let db = Database::memory().unwrap();
    db.create_table(request(json!({
        "TableName": "Tbl",
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"}
        ],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"}
        ],
        "BillingMode": "PAY_PER_REQUEST"
    })))
    .unwrap();
    db.put_item(request(json!({
        "TableName": "Tbl",
        "Item": {
            "pk": {"S": "p"}, "sk": {"S": "1"}, "score": {"N": "15"},
            "payload": {"B": "QQ=="}, "tag": {"S": "t"},
            "info": {"M": {"label": {"S": "x"}}}
        }
    })))
    .unwrap();
    db
}

fn refusal<T: std::fmt::Debug>(result: Result<T, DynoxideError>, case: &str) -> String {
    match result {
        Ok(response) => panic!("{case} was accepted: {response:?}"),
        Err(err) => {
            assert_eq!(
                err.error_type(),
                "com.amazon.coral.validate#ValidationException",
                "{case}: {err:?}"
            );
            err.to_string()
        }
    }
}

/// `body` with the expression's names and values added where there are any.
fn with_placeholders(mut body: Value, names: &Value, values: &Value) -> Value {
    if !names.is_null() {
        body["ExpressionAttributeNames"] = names.clone();
    }
    if !values.is_null() {
        body["ExpressionAttributeValues"] = values.clone();
    }
    body
}

/// The refusal of `expr` as a FilterExpression on a Query and on a Scan.
fn filter_refusals(db: &Database, expr: &str, names: &Value, values: &Value) -> [String; 2] {
    let mut query_values = if values.is_null() {
        json!({})
    } else {
        values.clone()
    };
    query_values[":partition"] = json!({"S": "p"});
    let query = with_placeholders(
        json!({
            "TableName": "Tbl",
            "KeyConditionExpression": "pk = :partition",
            "FilterExpression": expr
        }),
        names,
        &query_values,
    );
    let scan = with_placeholders(
        json!({"TableName": "Tbl", "FilterExpression": expr}),
        names,
        values,
    );
    [
        refusal(db.query(request(query)), &format!("Query {expr:?}")),
        refusal(db.scan(request(scan)), &format!("Scan {expr:?}")),
    ]
}

/// The refusal of `expr` as a ConditionExpression on PutItem, UpdateItem and
/// DeleteItem.
fn write_refusals(db: &Database, expr: &str, names: &Value, values: &Value) -> [String; 3] {
    let key = json!({"pk": {"S": "p"}, "sk": {"S": "1"}});
    let put = with_placeholders(
        json!({"TableName": "Tbl", "Item": key, "ConditionExpression": expr}),
        names,
        values,
    );
    let mut update_values = if values.is_null() {
        json!({})
    } else {
        values.clone()
    };
    update_values[":written"] = json!({"S": "w"});
    let update = with_placeholders(
        json!({
            "TableName": "Tbl", "Key": key,
            "UpdateExpression": "SET written = :written",
            "ConditionExpression": expr
        }),
        names,
        &update_values,
    );
    let delete = with_placeholders(
        json!({"TableName": "Tbl", "Key": key, "ConditionExpression": expr}),
        names,
        values,
    );
    [
        refusal(db.put_item(request(put)), &format!("PutItem {expr:?}")),
        refusal(
            db.update_item(request(update)),
            &format!("UpdateItem {expr:?}"),
        ),
        refusal(
            db.delete_item(request(delete)),
            &format!("DeleteItem {expr:?}"),
        ),
    ]
}

/// The item is as `db()` stored it: no refused write changed or removed it.
fn assert_item_untouched(db: &Database) {
    let got = db
        .get_item(request(json!({
            "TableName": "Tbl", "Key": {"pk": {"S": "p"}, "sk": {"S": "1"}}
        })))
        .unwrap();
    let item = serde_json::to_value(got.item.expect("the item is still there")).unwrap();
    assert_eq!(item["score"], json!({"N": "15"}));
    assert!(item.get("written").is_none(), "{item}");
}

/// (expression, names, values, detail after the `Invalid <X>Expression: `
/// prefix).
fn between_bound_cases() -> Vec<(&'static str, Value, Value, &'static str)> {
    vec![
        (
            "#sc BETWEEN :lo AND :hi",
            json!({"#sc": "score"}),
            json!({":lo": {"N": "25"}, ":hi": {"N": "10"}}),
            "The BETWEEN operator requires upper bound to be greater than or equal to lower \
             bound; lower bound operand: AttributeValue: {N:25}, upper bound operand: \
             AttributeValue: {N:10}",
        ),
        (
            "payload BETWEEN :lo AND :hi",
            json!(null),
            json!({":lo": {"B": "gA=="}, ":hi": {"B": "AQ=="}}),
            "The BETWEEN operator requires upper bound to be greater than or equal to lower \
             bound; lower bound operand: AttributeValue: {B:gA==}, upper bound operand: \
             AttributeValue: {B:AQ==}",
        ),
        (
            "score BETWEEN :lo AND :hi",
            json!(null),
            json!({":lo": {"N": "10"}, ":hi": {"S": "25"}}),
            "The BETWEEN operator requires same data type for lower and upper bounds; lower \
             bound operand: AttributeValue: {N:10}, upper bound operand: AttributeValue: {S:25}",
        ),
    ]
}

#[test]
fn a_filter_expression_between_with_bad_bounds_is_refused_as_a_filter_expression() {
    // Dynoxide ran these and returned no items: the bounds were only checked
    // on a ConditionExpression.
    let db = db();
    for (expr, names, values, detail) in between_bound_cases() {
        let want = format!("Invalid FilterExpression: {detail}");
        for got in filter_refusals(&db, expr, &names, &values) {
            assert_eq!(got, want, "{expr:?}");
        }
    }
}

#[test]
fn a_condition_expression_between_with_bad_bounds_still_names_a_condition_expression() {
    let db = db();
    for (expr, names, values, detail) in between_bound_cases() {
        let want = format!("1 validation error detected: Invalid ConditionExpression: {detail}");
        for got in write_refusals(&db, expr, &names, &values) {
            assert_eq!(got, want, "{expr:?}");
        }
    }
    assert_item_untouched(&db);
}

#[test]
fn a_filter_expression_between_with_ordered_bounds_runs() {
    let db = db();
    let scan = db
        .scan(request(json!({
            "TableName": "Tbl",
            "FilterExpression": "score BETWEEN :lo AND :hi",
            "ExpressionAttributeValues": {":lo": {"N": "10"}, ":hi": {"N": "10.0"}}
        })))
        .unwrap();
    assert_eq!((scan.count, scan.scanned_count), (0, 1));
    let query = db
        .query(request(json!({
            "TableName": "Tbl",
            "KeyConditionExpression": "pk = :p",
            "FilterExpression": "score BETWEEN :lo AND :hi",
            "ExpressionAttributeValues": {
                ":p": {"S": "p"}, ":lo": {"N": "10"}, ":hi": {"N": "25"}
            }
        })))
        .unwrap();
    assert_eq!(query.count, 1);
}
