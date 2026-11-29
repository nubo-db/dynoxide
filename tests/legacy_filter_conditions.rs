//! Legacy conditions (`ScanFilter`, `QueryFilter`, `Expected`) are not
//! expressions, and DynamoDB does not hold them to an expression's limits.
//!
//! Captured on DynamoDB in eu-west-2, 2026-11-29: a `ScanFilter` IN with
//! 27,500 string values runs and counts the two items it matches out of five.
//! Dynoxide refused it with the FilterExpression size message, because it
//! measured the expression it had written for the filter against the 4,096
//! bytes a caller's expression may have.
//!
//! The `QueryFilter` and `Expected` cases are inferred from the `ScanFilter`
//! one: all three reached the same size check the same way.

use dynoxide::Database;
use serde_json::{Value, json};

fn request<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

/// Table `Tbl` keyed on `pk` and `sk`, holding five items in partition `p`
/// whose `tag` is `t0` to `t4`.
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
    for n in 0..5 {
        db.put_item(request(json!({
            "TableName": "Tbl",
            "Item": {
                "pk": {"S": "p"}, "sk": {"S": format!("{n}")}, "tag": {"S": format!("t{n}")}
            }
        })))
        .unwrap();
    }
    db
}

/// `count` string values, of which only `t1` and `t3` are a stored `tag`.
fn in_list(count: usize) -> Vec<Value> {
    let mut list: Vec<Value> = (0..count - 2)
        .map(|n| json!({"S": format!("absent-{n}")}))
        .collect();
    list.push(json!({"S": "t1"}));
    list.push(json!({"S": "t3"}));
    list
}

#[test]
fn a_scan_filter_in_with_27500_values_runs() {
    let db = db();
    let scan = db
        .scan(request(json!({
            "TableName": "Tbl",
            "Select": "COUNT",
            "ScanFilter": {
                "tag": {"ComparisonOperator": "IN", "AttributeValueList": in_list(27_500)}
            }
        })))
        .unwrap();
    assert_eq!((scan.count, scan.scanned_count), (2, 5));
}

#[test]
fn a_query_filter_in_with_27500_values_runs() {
    let db = db();
    let query = db
        .query(request(json!({
            "TableName": "Tbl",
            "Select": "COUNT",
            "KeyConditions": {
                "pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "p"}]}
            },
            "QueryFilter": {
                "tag": {"ComparisonOperator": "IN", "AttributeValueList": in_list(27_500)}
            }
        })))
        .unwrap();
    assert_eq!((query.count, query.scanned_count), (2, 5));
}

#[test]
fn an_expected_in_with_many_values_is_checked_on_every_write() {
    let db = db();
    let expected = json!({
        "tag": {"ComparisonOperator": "IN", "AttributeValueList": in_list(2_000)}
    });
    // Item 1's tag is in the list, so each write goes ahead.
    db.update_item(request(json!({
        "TableName": "Tbl",
        "Key": {"pk": {"S": "p"}, "sk": {"S": "1"}},
        "AttributeUpdates": {"seen": {"Action": "PUT", "Value": {"BOOL": true}}},
        "Expected": expected
    })))
    .unwrap();
    db.put_item(request(json!({
        "TableName": "Tbl",
        "Item": {"pk": {"S": "p"}, "sk": {"S": "1"}, "tag": {"S": "t1"}},
        "Expected": expected
    })))
    .unwrap();
    db.delete_item(request(json!({
        "TableName": "Tbl",
        "Key": {"pk": {"S": "p"}, "sk": {"S": "1"}},
        "Expected": expected
    })))
    .unwrap();
    // Item 0's tag is not, so the condition fails rather than the request.
    let err = db
        .delete_item(request(json!({
            "TableName": "Tbl",
            "Key": {"pk": {"S": "p"}, "sk": {"S": "0"}},
            "Expected": expected
        })))
        .unwrap_err();
    assert_eq!(err.to_string(), "The conditional request failed");
}

#[test]
fn a_scan_filter_naming_thousands_of_attributes_runs() {
    // Each condition holds for every item: none of them has an `a<n>`.
    let db = db();
    let conditions: serde_json::Map<String, Value> = (0..5_000)
        .map(|n| (format!("a{n}"), json!({"ComparisonOperator": "NULL"})))
        .collect();
    for operator in ["AND", "OR"] {
        let scan = db
            .scan(request(json!({
                "TableName": "Tbl",
                "Select": "COUNT",
                "ScanFilter": conditions,
                "ConditionalOperator": operator
            })))
            .unwrap();
        assert_eq!((scan.count, scan.scanned_count), (5, 5), "{operator}");
    }
}

#[test]
fn a_callers_filter_expression_keeps_its_size_limit() {
    // The limit is the caller's expression's own: the same IN written as a
    // FilterExpression is still refused.
    let db = db();
    let names: Vec<String> = (0..600).map(|n| format!(":v{n}")).collect();
    let values: serde_json::Map<String, Value> = names
        .iter()
        .map(|name| (name.clone(), json!({"S": "x"})))
        .collect();
    let err = db
        .query(request(json!({
            "TableName": "Tbl",
            "KeyConditionExpression": "pk = :p",
            "FilterExpression": format!("tag IN ({})", names.join(", ")),
            "ExpressionAttributeValues": Value::Object({
                let mut all = values;
                all.insert(":p".into(), json!({"S": "p"}));
                all
            })
        })))
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "Invalid FilterExpression: Expression size has exceeded the maximum allowed size;"
    );
}
