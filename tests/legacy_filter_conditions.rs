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

/// Two IN lists of the same length in one filter, each longer than an
/// expression's IN may be. A read looks a long list's values up once and
/// keeps them for the items after, so each list has to be kept as its own.
#[test]
fn two_long_in_lists_in_one_legacy_filter_each_keep_their_own_values() {
    let db = db();
    // `tag` is one of t1 and t3; `sk` is one of 1 and 2.
    let tags = in_list(150);
    let mut sort_keys: Vec<Value> = (0..148)
        .map(|n| json!({"S": format!("absent-{n}")}))
        .collect();
    sort_keys.push(json!({"S": "1"}));
    sort_keys.push(json!({"S": "2"}));
    let filter = |operator: &str| {
        json!({
            "TableName": "Tbl",
            "ScanFilter": {
                "tag": {"ComparisonOperator": "IN", "AttributeValueList": tags},
                "sk": {"ComparisonOperator": "IN", "AttributeValueList": sort_keys}
            },
            "ConditionalOperator": operator
        })
    };
    let matching = |operator: &str| {
        let scan = db.scan(request(filter(operator))).unwrap();
        assert_eq!(scan.scanned_count, 5);
        let mut keys: Vec<String> = scan
            .items
            .unwrap_or_default()
            .iter()
            .map(|item| {
                serde_json::to_value(&item["sk"]).unwrap()["S"]
                    .as_str()
                    .unwrap()
                    .to_string()
            })
            .collect();
        keys.sort();
        keys
    };
    assert_eq!(matching("AND"), ["1"]);
    assert_eq!(matching("OR"), ["1", "2", "3"]);

    // The same lists through a QueryFilter, which may not name the sort key:
    // `tag` twice over is refused by the map, so one list is on `tag` and the
    // other on an attribute no item has.
    let query = db
        .query(request(json!({
            "TableName": "Tbl",
            "KeyConditions": {
                "pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "p"}]}
            },
            "QueryFilter": {
                "tag": {"ComparisonOperator": "IN", "AttributeValueList": tags},
                "missing": {"ComparisonOperator": "IN", "AttributeValueList": sort_keys}
            },
            "ConditionalOperator": "OR"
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
    // One condition for each of `a0` to `a1999`, over a table in which every
    // one of them decides an item of its own: item `w<n>` holds `a<n>` and no
    // other, and three items hold none. A condition left out of the filter,
    // or joined to its neighbours the wrong way, changes which items match.
    const CONDITIONS: usize = 2_000;
    let db = db();
    db.create_table(request(json!({
        "TableName": "Wide",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST"
    })))
    .unwrap();
    let mut with_one: Vec<String> = Vec::new();
    for n in 0..CONDITIONS {
        let mut item = json!({"pk": {"S": format!("w{n:04}")}});
        item[format!("a{n}")] = json!({"BOOL": true});
        db.put_item(request(json!({"TableName": "Wide", "Item": item})))
            .unwrap();
        with_one.push(format!("w{n:04}"));
    }
    let with_none: Vec<String> = ["plain-1", "plain-2", "plain-3"]
        .iter()
        .map(|pk| {
            db.put_item(request(
                json!({"TableName": "Wide", "Item": {"pk": {"S": pk}}}),
            ))
            .unwrap();
            pk.to_string()
        })
        .collect();
    let everything: Vec<String> = with_one.iter().chain(&with_none).cloned().collect();

    let matching = |comparison: &str, operator: &str| -> Vec<String> {
        let conditions: serde_json::Map<String, Value> = (0..CONDITIONS)
            .map(|n| (format!("a{n}"), json!({"ComparisonOperator": comparison})))
            .collect();
        let scan = db
            .scan(request(json!({
                "TableName": "Wide",
                "ScanFilter": conditions,
                "ConditionalOperator": operator
            })))
            .unwrap();
        assert_eq!(
            scan.scanned_count,
            CONDITIONS + 3,
            "{comparison} {operator}"
        );
        assert!(scan.last_evaluated_key.is_none(), "{comparison} {operator}");
        let mut keys: Vec<String> = scan
            .items
            .unwrap_or_default()
            .iter()
            .map(|item| {
                serde_json::to_value(&item["pk"]).unwrap()["S"]
                    .as_str()
                    .unwrap()
                    .to_string()
            })
            .collect();
        keys.sort();
        keys
    };
    let sorted = |mut keys: Vec<String>| {
        keys.sort();
        keys
    };
    // Every attribute absent: only the items that hold none of them.
    assert_eq!(matching("NULL", "AND"), sorted(with_none.clone()));
    // Any attribute absent: every item, each lacking all but one at most.
    assert_eq!(matching("NULL", "OR"), sorted(everything));
    // Any attribute present: each item that holds one, and no other.
    assert_eq!(matching("NOT_NULL", "OR"), sorted(with_one));
    // Every attribute present: no item holds more than one.
    assert_eq!(matching("NOT_NULL", "AND"), Vec::<String>::new());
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

/// The `sk` of each item a Scan and a Query of partition `p` return through
/// the same legacy filter, checked to be the same for both.
fn legacy_filtered(db: &Database, filter: Value) -> Vec<String> {
    let sort_keys = |items: Option<Vec<dynoxide::Item>>| {
        let mut keys: Vec<String> = items
            .unwrap_or_default()
            .iter()
            .map(|item| {
                serde_json::to_value(&item["sk"]).unwrap()["S"]
                    .as_str()
                    .unwrap()
                    .to_string()
            })
            .collect();
        keys.sort();
        keys
    };
    let scan = db
        .scan(request(json!({"TableName": "Tbl", "ScanFilter": filter})))
        .unwrap();
    let query = db
        .query(request(json!({
            "TableName": "Tbl",
            "KeyConditions": {
                "pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "p"}]}
            },
            "QueryFilter": filter
        })))
        .unwrap();
    let scanned = sort_keys(scan.items);
    assert_eq!(sort_keys(query.items), scanned, "{filter}");
    scanned
}

#[test]
fn not_contains_does_not_match_an_item_without_the_attribute() {
    // Captured for a ScanFilter on DynamoDB in eu-west-2, 2026-11-29; the
    // QueryFilter is read by the same rule. Dynoxide matched the item that
    // lacks the attribute, as `NOT contains()` in an expression does.
    let db = db();
    db.put_item(request(json!({
        "TableName": "Tbl", "Item": {"pk": {"S": "p"}, "sk": {"S": "bare"}}
    })))
    .unwrap();
    let on_tag = |operator: &str, value: &str| json!({"tag": {"ComparisonOperator": operator, "AttributeValueList": [{"S": value}]}});

    // `t1` contains "1", the other four tags don't, and `bare` has no tag.
    assert_eq!(
        legacy_filtered(&db, on_tag("NOT_CONTAINS", "1")),
        ["0", "2", "3", "4"]
    );
    assert_eq!(legacy_filtered(&db, on_tag("NOT_CONTAINS", "t")), [""; 0]);
    assert_eq!(legacy_filtered(&db, on_tag("CONTAINS", "1")), ["1"]);
    // NE goes the other way: the missing attribute is not equal to anything.
    assert_eq!(
        legacy_filtered(&db, on_tag("NE", "t1")),
        ["0", "2", "3", "4", "bare"]
    );
    // Joined to another condition by OR, it still only speaks for itself.
    let either = db
        .scan(request(json!({
            "TableName": "Tbl",
            "Select": "COUNT",
            "ConditionalOperator": "OR",
            "ScanFilter": {
                "tag": {"ComparisonOperator": "NOT_CONTAINS", "AttributeValueList": [{"S": "t"}]},
                "sk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "bare"}]}
            }
        })))
        .unwrap();
    assert_eq!(either.count, 1);

    // The expression keeps its own meaning.
    let expression = db
        .scan(request(json!({
            "TableName": "Tbl",
            "FilterExpression": "NOT contains(tag, :v)",
            "ExpressionAttributeValues": {":v": {"S": "t"}}
        })))
        .unwrap();
    assert_eq!(expression.count, 1);
}

const REVERSED_BETWEEN: &str = "One or more parameter values were invalid: The BETWEEN condition \
    was provided a range where the lower bound is greater than the upper bound";

/// The capture itself (DynamoDB in eu-west-2, 2026-11-29): a `ScanFilter`
/// BETWEEN on a binary attribute, its bounds `0x80` then `0x01`, refused;
/// the same bounds the right way round match the item. Dynoxide ran the
/// reversed filter, which matched nothing.
#[test]
fn a_scan_filter_between_with_reversed_binary_bounds_is_refused_as_captured() {
    let db = Database::memory().unwrap();
    db.create_table(request(json!({
        "TableName": "Bin",
        "KeySchema": [{"AttributeName": "id", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "id", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST"
    })))
    .unwrap();
    db.put_item(request(json!({
        "TableName": "Bin", "Item": {"id": {"S": "item1"}, "bin": {"B": "AQ=="}}
    })))
    .unwrap();
    let between = |lower: &str, upper: &str| {
        db.scan(request(json!({
            "TableName": "Bin",
            "ScanFilter": {"bin": {
                "ComparisonOperator": "BETWEEN",
                "AttributeValueList": [{"B": lower}, {"B": upper}]
            }}
        })))
    };
    let err = between("gA==", "AQ==").unwrap_err();
    assert_eq!(
        err.error_type(),
        "com.amazon.coral.validate#ValidationException"
    );
    assert_eq!(err.to_string(), REVERSED_BETWEEN);
    assert_eq!(between("AQ==", "gA==").unwrap().count, 1);
}

#[test]
fn a_legacy_filter_between_with_reversed_bounds_is_refused() {
    // Inferred from the capture above, which is of a ScanFilter with binary
    // bounds and one condition: bounds that are strings or numbers, and the
    // same on a QueryFilter.
    let db = db();
    for (lower, upper) in [
        (json!({"B": "gA=="}), json!({"B": "AQ=="})),
        (json!({"S": "t3"}), json!({"S": "t1"})),
        (json!({"N": "10"}), json!({"N": "9.5"})),
    ] {
        let filter = json!({
            "tag": {"ComparisonOperator": "BETWEEN", "AttributeValueList": [lower, upper]}
        });
        let scan = db
            .scan(request(json!({"TableName": "Tbl", "ScanFilter": filter})))
            .unwrap_err();
        assert_eq!(scan.to_string(), REVERSED_BETWEEN, "{filter}");
        let query = db
            .query(request(json!({
                "TableName": "Tbl",
                "KeyConditions": {
                    "pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "p"}]}
                },
                "QueryFilter": filter
            })))
            .unwrap_err();
        assert_eq!(query.to_string(), REVERSED_BETWEEN, "{filter}");
    }
}

#[test]
fn a_legacy_filter_between_with_ordered_or_equal_bounds_runs() {
    let db = db();
    let between = |lower: &str, upper: &str| {
        json!({"tag": {
            "ComparisonOperator": "BETWEEN",
            "AttributeValueList": [{"S": lower}, {"S": upper}]
        }})
    };
    assert_eq!(legacy_filtered(&db, between("t1", "t3")), ["1", "2", "3"]);
    assert_eq!(legacy_filtered(&db, between("t2", "t2")), ["2"]);
}
