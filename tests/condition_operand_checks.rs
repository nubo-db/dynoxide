//! What DynamoDB refuses about the operands of a condition before it looks at
//! any item, and in what words: operands with no order, an operand repeated,
//! a type or function name it doesn't have, more than 300 operators and an
//! `IN` with more than 100 operands.
//!
//! Each rule is tested on every operation that takes a condition. What was
//! captured on DynamoDB (eu-west-2, 2026-11-29), each time in a request with
//! nothing else wrong, is narrower:
//!
//! - an operand with no order: on all nine operations, with every ordering
//!   comparison and each kind of value on PutItem, most of them in a Scan
//!   filter, three comparisons in a Query filter and `>` with a BOOL on the
//!   rest;
//! - an operand repeated: on DeleteItem and in a Scan filter;
//! - a type name DynamoDB doesn't have: on DeleteItem, in a Query filter and
//!   on a transaction's ConditionCheck;
//! - a filter's BETWEEN bounds: the wrong way round on Scan and Query, of two
//!   types on Scan;
//! - `Size` and `SIZE`, and `size()` in parentheses: in a Scan filter;
//! - `attribute_exists((`: on PutItem and on a transaction's Put;
//! - the operator limit in a Scan filter, and the IN limit in a Query filter.
//!
//! The same rule on the other operations is inferred from those, and so is
//! whatever else a test's comment says is.
//!
//! A ConditionExpression on PutItem, UpdateItem and DeleteItem answers in the
//! request-validation envelope; a FilterExpression on Query and Scan answers
//! bare and names itself.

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
    // on a ConditionExpression. Captured: bounds the wrong way round in a
    // Scan filter and in a Query filter, and bounds of two types in a Scan
    // filter. Bounds of two types in a Query filter are inferred.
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

/// The refusal of `expr` as the ConditionExpression of each kind of action in
/// a TransactWriteItems of one action: Put, Update, Delete, ConditionCheck.
fn transaction_refusals(db: &Database, expr: &str, names: &Value, values: &Value) -> [String; 4] {
    let key = json!({"pk": {"S": "p"}, "sk": {"S": "1"}});
    let mut update_values = if values.is_null() {
        json!({})
    } else {
        values.clone()
    };
    update_values[":written"] = json!({"S": "w"});
    let actions = [
        (
            "Put",
            json!({"TableName": "Tbl", "Item": key, "ConditionExpression": expr}),
            values.clone(),
        ),
        (
            "Update",
            json!({
                "TableName": "Tbl", "Key": key,
                "UpdateExpression": "SET written = :written",
                "ConditionExpression": expr
            }),
            update_values,
        ),
        (
            "Delete",
            json!({"TableName": "Tbl", "Key": key, "ConditionExpression": expr}),
            values.clone(),
        ),
        (
            "ConditionCheck",
            json!({"TableName": "Tbl", "Key": key, "ConditionExpression": expr}),
            values.clone(),
        ),
    ];
    actions.map(|(kind, body, values)| {
        let action = with_placeholders(body, names, &values);
        refusal(
            db.transact_write_items(request(json!({"TransactItems": [{kind: action}]}))),
            &format!("TransactWriteItems {kind} {expr:?}"),
        )
    })
}

/// `expr` is refused with `detail` on every surface: enveloped on the three
/// single-item writes, bare on a Query and a Scan filter and in each kind of
/// transaction action.
fn assert_refused_everywhere(
    db: &Database,
    expr: &str,
    names: &Value,
    values: &Value,
    detail: &str,
) {
    let enveloped = format!("1 validation error detected: Invalid ConditionExpression: {detail}");
    for got in write_refusals(db, expr, names, values) {
        assert_eq!(got, enveloped, "{expr:?}");
    }
    let filter = format!("Invalid FilterExpression: {detail}");
    for got in filter_refusals(db, expr, names, values) {
        assert_eq!(got, filter, "{expr:?}");
    }
    let bare = format!("Invalid ConditionExpression: {detail}");
    for got in transaction_refusals(db, expr, names, values) {
        assert_eq!(got, bare, "{expr:?}");
    }
}

fn operand_type(operator: &str, kind: &str) -> String {
    format!(
        "Incorrect operand type for operator or function; operator or function: {operator}, \
         operand type: {kind}"
    )
}

/// (expression, values, operator named, operand type named).
fn unordered_operand_cases() -> Vec<(&'static str, Value, &'static str, &'static str)> {
    let boolean = || json!({":v": {"BOOL": true}});
    let number_and_boolean = || json!({":x": {"N": "1"}, ":v": {"BOOL": true}});
    vec![
        ("score < :v", boolean(), "<", "BOOL"),
        ("score <= :v", json!({":v": {"NULL": true}}), "<=", "NULL"),
        ("score > :v", json!({":v": {"SS": ["a", "b"]}}), ">", "SS"),
        ("score >= :v", json!({":v": {"NS": ["1", "2"]}}), ">=", "NS"),
        (
            "payload > :v",
            json!({":v": {"BS": ["eA==", "eQ=="]}}),
            ">",
            "BS",
        ),
        ("score < :v", json!({":v": {"L": [{"N": "1"}]}}), "<", "L"),
        (
            "score > :v",
            json!({":v": {"M": {"a": {"N": "1"}}}}),
            ">",
            "M",
        ),
        // On either side, and with no attribute in the comparison at all.
        (":x > :v", number_and_boolean(), ">", "BOOL"),
        (":v > :x", number_and_boolean(), ">", "BOOL"),
        // Wherever the comparison sits, including a branch nothing would
        // have evaluated, and against an attribute no item has.
        (
            "attribute_not_exists(zzz) OR score > :v",
            boolean(),
            ">",
            "BOOL",
        ),
        (
            "attribute_exists(zzz) AND score > :v",
            boolean(),
            ">",
            "BOOL",
        ),
        ("NOT (score > :v)", boolean(), ">", "BOOL"),
        ("nope > :v", boolean(), ">", "BOOL"),
        ("size(tag) > :v", boolean(), ">", "BOOL"),
        (
            "score BETWEEN :lo AND :hi",
            json!({":lo": {"BOOL": false}, ":hi": {"BOOL": true}}),
            "BETWEEN",
            "BOOL",
        ),
        (
            "payload BETWEEN :lo AND :hi",
            json!({":lo": {"BS": ["eA=="]}, ":hi": {"BS": ["eQ=="]}}),
            "BETWEEN",
            "BS",
        ),
        (
            "score BETWEEN :lo AND :hi",
            json!({":lo": {"NS": ["1"]}, ":hi": {"NS": ["2"]}}),
            "BETWEEN",
            "NS",
        ),
    ]
}

#[test]
fn an_ordering_comparison_with_an_unordered_value_is_refused() {
    // Dynoxide ran these: the write's condition failed and the read returned
    // nothing.
    let db = db();
    for (expr, values, operator, kind) in unordered_operand_cases() {
        let detail = operand_type(operator, kind);
        assert_refused_everywhere(&db, expr, &json!(null), &values, &detail);
    }
    assert_item_untouched(&db);
}

#[test]
fn equality_takes_a_value_of_any_type() {
    let db = db();
    let scan = db
        .scan(request(json!({
            "TableName": "Tbl",
            "FilterExpression": "info = :m AND score <> :b",
            "ExpressionAttributeValues": {
                ":m": {"M": {"label": {"S": "x"}}}, ":b": {"BOOL": true}
            }
        })))
        .unwrap();
    assert_eq!(scan.count, 1);
}

fn not_distinct(operator: &str, first: &str) -> String {
    format!(
        "The first operand must be distinct from the remaining operands for this operator or \
         function; operator: {operator}, first operand: [{first}]"
    )
}

/// (expression, names, values, operator named, first operand named).
fn repeated_operand_cases() -> Vec<(&'static str, Value, Value, &'static str, &'static str)> {
    let none = || json!(null);
    vec![
        ("score = score", none(), none(), "=", "score"),
        ("score <> score", none(), none(), "<>", "score"),
        ("score > score", none(), none(), ">", "score"),
        // Two names for one attribute are one operand.
        (
            "#n = #v",
            json!({"#n": "score", "#v": "score"}),
            none(),
            "=",
            "score",
        ),
        ("#q <> #q", json!({"#q": "score"}), none(), "<>", "score"),
        (
            "info.label = info.label",
            none(),
            none(),
            "=",
            "info, label",
        ),
        (
            "(tag = :c) OR (score > score)",
            none(),
            json!({":c": {"S": "t"}}),
            ">",
            "score",
        ),
        (
            "begins_with(tag, tag)",
            none(),
            none(),
            "begins_with",
            "tag",
        ),
        (
            "begins_with(info.label, info.label)",
            none(),
            none(),
            "begins_with",
            "info, label",
        ),
        (
            "begins_with(#i.#l, #i.#l)",
            json!({"#i": "info", "#l": "label"}),
            none(),
            "begins_with",
            "info, label",
        ),
        (
            "attribute_type(info.label, info.label)",
            none(),
            none(),
            "attribute_type",
            "info, label",
        ),
        ("contains(tag, tag)", none(), none(), "contains", "tag"),
    ]
}

#[test]
fn an_operator_given_the_same_path_twice_is_refused() {
    // Only `contains` was checked; the rest ran, and `score = score` held for
    // every item that has a score. Captured on DeleteItem (`=` and
    // `begins_with`) and in a Scan filter (`<>`, `>`, `begins_with` and
    // `attribute_type`, with a top-level attribute, `info.label` and
    // `#names`). The other seven operations, the other comparisons and a
    // path ending in a list index, which is written `[l, [0]]` by analogy
    // with the captured `[info, label]`, are inferred.
    let db = db();
    for (expr, names, values, operator, first) in repeated_operand_cases() {
        let detail = not_distinct(operator, first);
        assert_refused_everywhere(&db, expr, &names, &values, &detail);
    }
    assert_item_untouched(&db);
}

#[test]
fn a_path_and_its_size_are_different_operands() {
    let db = db();
    let scan = db
        .scan(request(json!({
            "TableName": "Tbl",
            "FilterExpression": "score <> size(tag) AND info.label <> info.lbl2"
        })))
        .unwrap();
    assert_eq!(scan.count, 1);
}

#[test]
fn attribute_type_refuses_a_type_name_dynamodb_does_not_have() {
    // The names are matched as written. Dynoxide compared whatever it was
    // given and found no item of that type.
    let db = db();
    for name in ["STRING", "XX", "n", "X", "s"] {
        let detail = format!(
            "Invalid attribute type name found; type: {name}, valid types: \
             {{S,SS,N,NS,B,BS,BOOL,NULL,L,M}}"
        );
        assert_refused_everywhere(
            &db,
            "attribute_type(tag, :t)",
            &json!(null),
            &json!({":t": {"S": name}}),
            &detail,
        );
    }
    assert_item_untouched(&db);
}

#[test]
fn attribute_type_with_a_real_type_name_is_a_condition_like_any_other() {
    let db = db();
    let key = json!({"pk": {"S": "p"}, "sk": {"S": "1"}});
    for (name, holds) in [("S", true), ("N", false)] {
        let scan = db
            .scan(request(json!({
                "TableName": "Tbl",
                "FilterExpression": "attribute_type(tag, :t)",
                "ExpressionAttributeValues": {":t": {"S": name}}
            })))
            .unwrap();
        assert_eq!(scan.count == 1, holds, "{name}");
        let check = db.transact_write_items(request(json!({"TransactItems": [{
            "ConditionCheck": {
                "TableName": "Tbl", "Key": key,
                "ConditionExpression": "attribute_type(tag, :t)",
                "ExpressionAttributeValues": {":t": {"S": name}}
            }
        }]})));
        match check {
            Ok(_) => assert!(holds, "{name}"),
            Err(err) => {
                assert!(!holds, "{name}: {err:?}");
                assert!(
                    err.error_type().ends_with("#TransactionCanceledException"),
                    "{err:?}"
                );
            }
        }
    }
}

#[test]
fn a_function_name_in_another_case_is_not_that_function() {
    // Captured for `Size` and `SIZE` on the left of a Scan filter's
    // comparison. The other functions, and `Size` on the right, are inferred
    // from it; Dynoxide matched all of them in any case.
    let db = db();
    let one = || json!({":v": {"N": "1"}});
    let text = || json!({":v": {"S": "t"}});
    let cases = [
        ("Size(tag) = :v", one(), "Size"),
        ("SIZE(tag) = :v", one(), "SIZE"),
        (":v = Size(tag)", one(), "Size"),
        ("ATTRIBUTE_EXISTS(tag)", json!(null), "ATTRIBUTE_EXISTS"),
        (
            "Attribute_Not_Exists(tag)",
            json!(null),
            "Attribute_Not_Exists",
        ),
        ("Attribute_Type(tag, :v)", text(), "Attribute_Type"),
        ("BEGINS_WITH(tag, :v)", text(), "BEGINS_WITH"),
        ("Contains(tag, :v)", text(), "Contains"),
    ];
    for (expr, values, name) in cases {
        let detail = format!("Invalid function name; function: {name}");
        assert_refused_everywhere(&db, expr, &json!(null), &values, &detail);
    }
}

/// Not captured: a wrongly cased name beside another fault. Every fault a
/// condition was refused for before this rule is still reported in its
/// place, so the name is looked at once the rest has passed.
#[test]
fn a_function_name_in_another_case_is_reported_after_every_other_fault() {
    let db = db();
    let cases = [
        (
            "BEGINS_WITH(tag, :v)",
            json!({":v": {"N": "1"}}),
            "Incorrect operand type for operator or function; operator or function: \
             begins_with, operand type: N",
        ),
        (
            "Contains(tag, :w)",
            json!({":v": {"S": "t"}}),
            "An expression attribute value used in expression is not defined; attribute \
             value: :w",
        ),
        (
            "Size(tag) = :v AND",
            json!({":v": {"N": "1"}}),
            r#"Syntax error; token: "<EOF>", near: "AND""#,
        ),
    ];
    for (expr, values, detail) in cases {
        assert_refused_everywhere(&db, expr, &json!(null), &values, detail);
    }
}

/// The capture itself (DynamoDB in eu-west-2, 2026-11-29): `Size` and `SIZE`
/// on the left of a comparison in a Scan's FilterExpression, each refused by
/// the name it was written with, while `size` runs.
#[test]
fn size_in_another_case_is_refused_in_a_scan_filter_as_captured() {
    let db = db();
    let scan = |filter: &str| {
        db.scan(request(json!({
            "TableName": "Tbl", "ConsistentRead": true, "FilterExpression": filter,
            "ExpressionAttributeValues": {":n": {"N": "1"}}
        })))
    };
    assert_eq!(
        refusal(scan("Size(tag) = :n"), "Size"),
        "Invalid FilterExpression: Invalid function name; function: Size"
    );
    assert_eq!(
        refusal(scan("SIZE(tag) = :n"), "SIZE"),
        "Invalid FilterExpression: Invalid function name; function: SIZE"
    );
    assert_eq!(scan("size(tag) = :n").unwrap().count, 1);
}

/// Not captured: DynamoDB was asked about `Size(tag)`, not about the word on
/// its own. Dynoxide read `size` in any case as the start of the function and
/// reported whatever followed where the `(` should be, and that answer is
/// kept.
#[test]
fn size_with_no_argument_list_is_a_syntax_error_at_what_follows() {
    let db = db();
    let one = json!({":n": {"N": "1"}});
    for (expr, detail) in [
        (
            "size = :n",
            r#"Syntax error; token: "=", near: "size = :n""#,
        ),
        (
            "Size = :n",
            r#"Syntax error; token: "=", near: "Size = :n""#,
        ),
        (
            "SIZE <> :n",
            r#"Syntax error; token: "<>", near: "SIZE <> :n""#,
        ),
        (":n = size", r#"Syntax error; token: "<EOF>", near: "size""#),
        (
            "size IN (:n)",
            r#"Syntax error; token: "IN", near: "size IN (""#,
        ),
    ] {
        assert_refused_everywhere(&db, expr, &json!(null), &one, detail);
    }
}

/// The capture itself (DynamoDB in eu-west-2, 2026-11-29): `size()` of a
/// string, a binary, a set, a list and a map, each in parentheses of its own
/// on the left of `=` in a Scan's FilterExpression, selecting the item whose
/// attribute is that size. Dynoxide answered each with a syntax error at the
/// second `)`.
#[test]
fn size_in_parentheses_runs_in_a_scan_filter_as_captured() {
    let db = Database::memory().unwrap();
    db.create_table(request(json!({
        "TableName": "Sizes",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST"
    })))
    .unwrap();
    for (pk, s, b, ss, l, m) in [
        (
            "match",
            "abc",
            "WFk=",
            json!(["p", "q", "r"]),
            json!([{"N": "1"}, {"N": "2"}]),
            json!({"x": {"N": "1"}, "y": {"N": "2"}}),
        ),
        (
            "other",
            "abcdef",
            "WFlaQUI=",
            json!(["p", "q", "r", "s"]),
            json!([{"N": "1"}, {"N": "2"}, {"N": "3"}]),
            json!({"x": {"N": "1"}, "y": {"N": "2"}, "z": {"N": "3"}}),
        ),
    ] {
        db.put_item(request(json!({
            "TableName": "Sizes",
            "Item": {
                "pk": {"S": pk}, "s": {"S": s}, "b": {"B": b}, "ss": {"SS": ss},
                "l": {"L": l}, "m": {"M": m}
            }
        })))
        .unwrap();
    }
    for (attribute, size) in [("s", 3), ("b", 2), ("ss", 3), ("l", 2), ("m", 2)] {
        let filter = format!("(size({attribute})) = :n");
        let scan = db
            .scan(request(json!({
                "TableName": "Sizes", "ConsistentRead": true, "FilterExpression": filter,
                "ExpressionAttributeValues": {":n": {"N": size.to_string()}}
            })))
            .unwrap_or_else(|err| panic!("{filter}: {err:?}"));
        let found: Vec<Value> = scan
            .items
            .unwrap()
            .iter()
            .map(|item| serde_json::to_value(&item["pk"]).unwrap())
            .collect();
        assert_eq!(found, [json!({"S": "match"})], "{filter}");
    }
}

/// Inferred from the capture above, which is of `(size(x)) = :n` in a Scan's
/// FilterExpression only: `size()` in parentheses on either side of a
/// comparison and as BETWEEN's or IN's first operand.
#[test]
fn size_may_stand_in_parentheses() {
    let db = db();
    for (expr, values) in [
        ("(size(tag)) = :n", json!({":n": {"N": "1"}})),
        (":n = (size(tag))", json!({":n": {"N": "1"}})),
        (
            "(size(tag)) BETWEEN :lo AND :hi",
            json!({":lo": {"N": "1"}, ":hi": {"N": "2"}}),
        ),
        (
            "(size(tag)) IN (:n, :m)",
            json!({":n": {"N": "1"}, ":m": {"N": "5"}}),
        ),
        (
            "(score > :n) AND ((size(tag)) < (size(info)) OR tag = :t)",
            json!({":n": {"N": "10"}, ":t": {"S": "t"}}),
        ),
    ] {
        let scan = db
            .scan(request(json!({
                "TableName": "Tbl", "FilterExpression": expr,
                "ExpressionAttributeValues": values
            })))
            .unwrap_or_else(|err| panic!("{expr:?}: {err:?}"));
        assert_eq!(scan.count, 1, "{expr:?}");
    }
    // size() of a number has no value, so nothing equals it.
    let scan = db
        .scan(request(json!({
            "TableName": "Tbl", "FilterExpression": "(size(score)) = :n",
            "ExpressionAttributeValues": {":n": {"N": "2"}}
        })))
        .unwrap();
    assert_eq!(scan.count, 0);
}

/// Nothing captured says DynamoDB reads any other operand in parentheses, so
/// each of these is the syntax error at the `(` or `)` it always was.
#[test]
fn no_other_operand_may_stand_in_parentheses() {
    let db = db();
    for (expr, values, at) in [
        (
            "(score) > :n",
            json!({":n": {"N": "10"}}),
            r#"token: ")", near: "score) >""#,
        ),
        (
            "score BETWEEN (:lo) AND :hi",
            json!({":lo": {"N": "10"}, ":hi": {"N": "20"}}),
            r#"token: "(", near: "BETWEEN (:lo""#,
        ),
        (
            "tag IN ((:a), :b)",
            json!({":a": {"S": "t"}, ":b": {"S": "u"}}),
            r#"token: "(", near: "((:a""#,
        ),
        (
            "begins_with((tag), :p)",
            json!({":p": {"S": "t"}}),
            r#"token: "(", near: "((tag""#,
        ),
        (
            "contains(tag, (:p))",
            json!({":p": {"S": "t"}}),
            r#"token: "(", near: ", (:p""#,
        ),
        ("a = ((", json!(null), r#"token: "(", near: "= ((""#),
        ("a = (", json!(null), r#"token: "(", near: "= (""#),
    ] {
        assert_refused_everywhere(
            &db,
            expr,
            &json!(null),
            &values,
            &format!("Syntax error; {at}"),
        );
    }
}

/// Only `attribute_exists((` was captured; every other function's path
/// argument that opens with `(` is the syntax error at that `(`.
#[test]
fn another_function_argument_left_open_is_a_syntax_error_at_the_parenthesis() {
    let db = db();
    for expr in ["attribute_not_exists((", "attribute_type((", "size(("] {
        assert_refused_everywhere(
            &db,
            expr,
            &json!(null),
            &json!(null),
            r#"Syntax error; token: "(", near: "((""#,
        );
    }
}

#[test]
fn a_function_argument_left_open_in_a_parenthesis_runs_out_of_input() {
    let db = db();
    assert_refused_everywhere(
        &db,
        "attribute_exists((",
        &json!(null),
        &json!(null),
        r#"Syntax error; token: "<EOF>", near: "(""#,
    );
}

/// `clauses` copies of `score = :v` joined by AND: `2 * clauses - 1`
/// operators.
fn equals_chain(clauses: usize) -> String {
    vec!["score = :v"; clauses].join(" AND ")
}

/// An IN of `operands` values, none of them the stored score, with the
/// values it names.
fn in_clause(operands: usize) -> (String, Value) {
    let names: Vec<String> = (0..operands).map(|n| format!(":w{n}")).collect();
    let values: serde_json::Map<String, Value> = names
        .iter()
        .enumerate()
        .map(|(n, name)| (name.clone(), json!({"N": format!("{}", 1000 + n)})))
        .collect();
    (
        format!("score IN ({})", names.join(", ")),
        Value::Object(values),
    )
}

const TOO_MANY_OPERATORS: &str = "The expression contains too many operators; operator count: 301";

#[test]
fn an_expression_with_more_than_300_operators_is_refused() {
    // Captured in a Scan filter, as a chain of comparisons joined by AND:
    // 150 run and 151 are refused. Every other operation here is held to the
    // limit because DynamoDB's documentation gives it for an expression, not
    // because it was captured there. Dynoxide had no limit.
    let db = db();
    let fifteen = json!({":v": {"N": "15"}});
    assert_refused_everywhere(
        &db,
        &equals_chain(151),
        &json!(null),
        &fifteen,
        TOO_MANY_OPERATORS,
    );

    // 150 comparisons are 299 operators, and run.
    let scan = db
        .scan(request(json!({
            "TableName": "Tbl", "FilterExpression": equals_chain(150),
            "ExpressionAttributeValues": fifteen
        })))
        .unwrap();
    assert_eq!(scan.count, 1);

    // NOT and a function each count one: 100 of `NOT contains(tag, :v) AND`
    // are 299, and the 101st clause makes 302, refused on reaching 301.
    let negated = |clauses: usize| vec!["NOT contains(tag, :v)"; clauses].join(" AND ");
    let absent = json!({":v": {"S": "absent"}});
    let scan = db
        .scan(request(json!({
            "TableName": "Tbl", "FilterExpression": negated(100),
            "ExpressionAttributeValues": absent
        })))
        .unwrap();
    assert_eq!(scan.count, 1);
    assert_refused_everywhere(
        &db,
        &negated(101),
        &json!(null),
        &absent,
        TOO_MANY_OPERATORS,
    );
    assert_item_untouched(&db);
}

#[test]
fn an_in_counts_as_one_operator_however_many_operands_it_has() {
    // Captured in a Scan filter; the other operations are inferred.
    let db = db();
    let (in_100, mut values) = in_clause(100);
    values[":v"] = json!({"N": "15"});
    // 150 comparisons and the IN are 151 clauses: 301 operators.
    let refused = format!("{} AND {in_100}", equals_chain(150));
    assert_refused_everywhere(&db, &refused, &json!(null), &values, TOO_MANY_OPERATORS);
    // 149 comparisons and the IN are 299, and run.
    let scan = db
        .scan(request(json!({
            "TableName": "Tbl",
            "FilterExpression": format!("{} AND {in_100}", equals_chain(149)),
            "ExpressionAttributeValues": values
        })))
        .unwrap();
    assert_eq!((scan.count, scan.scanned_count), (0, 1));
}

#[test]
fn an_in_with_more_than_100_operands_is_refused() {
    // Captured in a Query filter only. Every other operation here is held to
    // the limit because DynamoDB's documentation gives it for an expression.
    // Dynoxide had no limit.
    let db = db();
    let (in_101, values) = in_clause(101);
    assert_refused_everywhere(
        &db,
        &in_101,
        &json!(null),
        &values,
        "The IN operator is provided with too many operands; number of operands: 101",
    );
    assert_item_untouched(&db);

    let (in_100, mut values) = in_clause(100);
    values[":w99"] = json!({"N": "15"});
    let query_values = {
        let mut all = values.clone();
        all[":p"] = json!({"S": "p"});
        all
    };
    let query = db
        .query(request(json!({
            "TableName": "Tbl", "KeyConditionExpression": "pk = :p",
            "FilterExpression": in_100,
            "ExpressionAttributeValues": query_values
        })))
        .unwrap();
    assert_eq!(query.count, 1);
}
