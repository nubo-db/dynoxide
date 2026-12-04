//! Which fault a request is refused for when it has two and one of them is an
//! operand rule: a comparison with a value that has no order, an operand
//! compared with itself, a type name DynamoDB doesn't have, or a filter's
//! BETWEEN bounds.
//!
//! None of this was captured. DynamoDB was asked about each operand rule in a
//! request with nothing else wrong, so nothing says which fault it reports
//! when there is a second. Dynoxide reported the other fault before it had
//! these rules, and still does: an operand rule refuses only a request that
//! would otherwise have run, whether to a write, a page of results or a
//! failed condition.

use dynoxide::Database;
use serde_json::{Value, json};

fn request<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

/// `Tbl` and `Empty`, both keyed on string `pk` and `sk`. `Tbl` holds one
/// item, at `p`/`1`; `Empty` holds none.
fn db() -> Database {
    let db = Database::memory().unwrap();
    for table in ["Tbl", "Empty"] {
        db.create_table(request(json!({
            "TableName": table,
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
    }
    db.put_item(request(json!({
        "TableName": "Tbl",
        "Item": {"pk": {"S": "p"}, "sk": {"S": "1"}, "score": {"N": "15"}, "tag": {"S": "t"}}
    })))
    .unwrap();
    db
}

/// The three single-item writes, the two reads, and the four kinds of action
/// a TransactWriteItems takes (sent as a transaction of that one action).
const OPERATIONS: [&str; 9] = [
    "PutItem",
    "UpdateItem",
    "DeleteItem",
    "Scan",
    "Query",
    "Put",
    "Update",
    "Delete",
    "ConditionCheck",
];

fn stored_key() -> Value {
    json!({"pk": {"S": "p"}, "sk": {"S": "1"}})
}

/// The body of `operation` on `table` with `expr` as its condition or filter.
fn build(
    operation: &str,
    table: &str,
    key: &Value,
    expr: &str,
    names: &Value,
    values: &Value,
) -> Value {
    let mut values = if values.is_null() {
        json!({})
    } else {
        values.clone()
    };
    let mut body = match operation {
        "PutItem" | "Put" => json!({"TableName": table, "Item": key, "ConditionExpression": expr}),
        "UpdateItem" | "Update" => {
            values[":written"] = json!({"S": "w"});
            json!({
                "TableName": table, "Key": key,
                "UpdateExpression": "SET written = :written",
                "ConditionExpression": expr
            })
        }
        "DeleteItem" | "Delete" | "ConditionCheck" => {
            json!({"TableName": table, "Key": key, "ConditionExpression": expr})
        }
        "Scan" => json!({"TableName": table, "FilterExpression": expr}),
        "Query" => {
            values[":partition"] = json!({"S": "p"});
            json!({
                "TableName": table,
                "KeyConditionExpression": "pk = :partition",
                "FilterExpression": expr
            })
        }
        other => panic!("no such operation: {other}"),
    };
    if !names.is_null() {
        body["ExpressionAttributeNames"] = names.clone();
    }
    if values.as_object().is_some_and(|map| !map.is_empty()) {
        body["ExpressionAttributeValues"] = values;
    }
    body
}

/// What `operation` answers `body` with: `accepted`, or the error's type and
/// message.
fn answer(db: &Database, operation: &str, body: Value) -> String {
    let result = match operation {
        "PutItem" => db.put_item(request(body)).map(drop),
        "UpdateItem" => db.update_item(request(body)).map(drop),
        "DeleteItem" => db.delete_item(request(body)).map(drop),
        "Scan" => db.scan(request(body)).map(drop),
        "Query" => db.query(request(body)).map(drop),
        action => transaction(db, json!([{action: body}])),
    };
    described(result)
}

fn transaction(db: &Database, actions: Value) -> Result<(), dynoxide::DynoxideError> {
    db.transact_write_items(request(json!({"TransactItems": actions})))
        .map(drop)
}

fn described(result: Result<(), dynoxide::DynoxideError>) -> String {
    match result {
        Ok(()) => "accepted".to_string(),
        Err(err) => {
            let kind = err.error_type();
            format!("{}: {err}", kind.rsplit('#').next().unwrap_or(kind))
        }
    }
}

/// `message` as `operation` words a refusal made from the request alone: the
/// three single-item writes put it in the request-validation envelope.
fn worded(operation: &str, message: &str) -> String {
    match operation {
        "PutItem" | "UpdateItem" | "DeleteItem" => {
            format!("ValidationException: 1 validation error detected: {message}")
        }
        _ => format!("ValidationException: {message}"),
    }
}

/// A fault in the expression itself, which a read calls its FilterExpression
/// and everything else its ConditionExpression.
fn expression_fault(operation: &str, detail: &str) -> String {
    let member = if matches!(operation, "Scan" | "Query") {
        "FilterExpression"
    } else {
        "ConditionExpression"
    };
    worded(operation, &format!("Invalid {member}: {detail}"))
}

/// (expression, values, what the operand rule says of it). The stored item's
/// `score` is a number and its `tag` a string.
fn operand_faults() -> Vec<(&'static str, Value, &'static str)> {
    vec![
        (
            "score < :b",
            json!({":b": {"BOOL": true}}),
            "Incorrect operand type for operator or function; operator or function: <, operand \
             type: BOOL",
        ),
        (
            "score = score",
            json!(null),
            "The first operand must be distinct from the remaining operands for this operator or \
             function; operator: =, first operand: [score]",
        ),
        (
            "attribute_type(score, :b)",
            json!({":b": {"S": "STRING"}}),
            "Invalid attribute type name found; type: STRING, valid types: \
             {S,SS,N,NS,B,BS,BOOL,NULL,L,M}",
        ),
    ]
}

/// The faults above are faults: alone in a request, each is what the request
/// is refused for, whether or not the table holds anything for the condition
/// to be evaluated against.
#[test]
fn an_operand_rule_alone_refuses_the_request_whatever_the_table_holds() {
    let db = db();
    let absent_key = json!({"pk": {"S": "q"}, "sk": {"S": "9"}});
    let mut checked = 0;
    for (expr, values, detail) in operand_faults() {
        for operation in OPERATIONS {
            for (table, key) in [
                ("Tbl", stored_key()),
                ("Tbl", absent_key.clone()),
                ("Empty", stored_key()),
            ] {
                let body = build(operation, table, &key, expr, &json!(null), &values);
                assert_eq!(
                    answer(&db, operation, body),
                    expression_fault(operation, detail),
                    "{operation} on {table} at {key}: {expr}"
                );
                checked += 1;
            }
        }
    }
    assert_eq!(checked, 3 * 9 * 3);
    // Nothing was written by a refused write.
    let scan = db.scan(request(json!({"TableName": "Empty"}))).unwrap();
    assert_eq!(scan.count, 0);
    let stored = db
        .get_item(request(json!({"TableName": "Tbl", "Key": stored_key()})))
        .unwrap();
    let item = serde_json::to_value(stored.item.unwrap()).unwrap();
    assert_eq!(item["score"], json!({"N": "15"}));
    assert!(item.get("written").is_none(), "{item}");
}

#[test]
fn a_name_or_value_the_request_gets_wrong_is_reported_ahead_of_an_operand_rule() {
    let db = db();
    let mut checked = 0;
    for (expr, values, _) in operand_faults() {
        let mut with_unused = if values.is_null() {
            json!({})
        } else {
            values.clone()
        };
        with_unused[":x"] = json!({"S": "y"});
        let undefined_name = format!("{expr} AND #u = score");
        let undefined_value = format!("{expr} AND tag = :u");
        for operation in OPERATIONS {
            let send = |expr: &str, names: Value, values: &Value| {
                let body = build(operation, "Tbl", &stored_key(), expr, &names, values);
                answer(&db, operation, body)
            };
            assert_eq!(
                send(expr, json!({"#x": "y"}), &values),
                worded(
                    operation,
                    "Value provided in ExpressionAttributeNames unused in expressions: keys: {#x}"
                ),
                "{operation}: {expr} with a name nothing uses"
            );
            assert_eq!(
                send(expr, json!(null), &with_unused),
                worded(
                    operation,
                    "Value provided in ExpressionAttributeValues unused in expressions: keys: {:x}"
                ),
                "{operation}: {expr} with a value nothing uses"
            );
            assert_eq!(
                send(&undefined_name, json!(null), &values),
                expression_fault(
                    operation,
                    "An expression attribute name used in the document path is not defined; \
                     attribute name: #u"
                ),
                "{operation}: {undefined_name}"
            );
            assert_eq!(
                send(&undefined_value, json!(null), &values),
                expression_fault(
                    operation,
                    "An expression attribute value used in expression is not defined; attribute \
                     value: :u"
                ),
                "{operation}: {undefined_value}"
            );
            checked += 4;
        }
    }
    assert_eq!(checked, 3 * 9 * 4);
}

/// The name nobody defined is the operand the rule would be about.
#[test]
fn an_operand_nobody_defined_is_reported_as_that() {
    let db = db();
    let undefined = "An expression attribute name used in the document path is not defined; \
                     attribute name: #u";
    for (expr, values) in [
        ("#u = #u", json!(null)),
        ("attribute_type(#u, #u)", json!(null)),
        ("#u < :b", json!({":b": {"BOOL": true}})),
    ] {
        for operation in OPERATIONS {
            let body = build(operation, "Tbl", &stored_key(), expr, &json!(null), &values);
            assert_eq!(
                answer(&db, operation, body),
                expression_fault(operation, undefined),
                "{operation}: {expr}"
            );
        }
    }
}

/// `begins_with` with a value that is no string, and BETWEEN with bounds of
/// two types, are rules Dynoxide already had. Each is reported ahead of a
/// newer rule the same expression breaks.
#[test]
fn an_older_operand_rule_is_reported_ahead_of_a_newer_one() {
    let db = db();
    for (expr, values, detail) in [
        (
            "tag = tag AND begins_with(tag, :n)",
            json!({":n": {"N": "1"}}),
            "Incorrect operand type for operator or function; operator or function: begins_with, \
             operand type: N",
        ),
        (
            "tag BETWEEN :lo AND :hi",
            json!({":lo": {"BOOL": true}, ":hi": {"S": "z"}}),
            "The BETWEEN operator requires same data type for lower and upper bounds; lower \
             bound operand: AttributeValue: {BOOL:true}, upper bound operand: AttributeValue: \
             {S:z}",
        ),
    ] {
        for operation in OPERATIONS {
            let body = build(operation, "Tbl", &stored_key(), expr, &json!(null), &values);
            assert_eq!(
                answer(&db, operation, body),
                expression_fault(operation, detail),
                "{operation}: {expr}"
            );
        }
    }
}

#[test]
fn a_missing_table_is_reported_ahead_of_an_operand_rule() {
    let db = db();
    for (expr, values, _) in operand_faults() {
        for operation in OPERATIONS {
            let body = build(
                operation,
                "Nope",
                &stored_key(),
                expr,
                &json!(null),
                &values,
            );
            assert_eq!(
                answer(&db, operation, body),
                "ResourceNotFoundException: Requested resource not found",
                "{operation}: {expr}"
            );
        }
    }
}

#[test]
fn a_key_that_does_not_fit_the_table_is_reported_ahead_of_an_operand_rule() {
    let db = db();
    let mismatch = "ValidationException: The provided key element does not match the schema";
    let wrong_type = json!({"pk": {"N": "1"}, "sk": {"S": "1"}});
    let no_sort_key = json!({"pk": {"S": "p"}});
    for (expr, values, _) in operand_faults() {
        for (operation, key, message) in [
            (
                "PutItem",
                &wrong_type,
                "ValidationException: One or more parameter values were invalid: Type mismatch \
                 for key pk expected: S actual: N",
            ),
            (
                "PutItem",
                &no_sort_key,
                "ValidationException: One or more parameter values were invalid: Missing the key \
                 sk in the item",
            ),
            ("UpdateItem", &wrong_type, mismatch),
            ("UpdateItem", &no_sort_key, mismatch),
            ("DeleteItem", &wrong_type, mismatch),
            ("DeleteItem", &no_sort_key, mismatch),
        ] {
            let body = build(operation, "Tbl", key, expr, &json!(null), &values);
            assert_eq!(
                answer(&db, operation, body),
                message,
                "{operation} {key}: {expr}"
            );
        }
    }
}

#[test]
fn what_else_a_read_refuses_is_reported_ahead_of_an_operand_rule() {
    let db = db();
    for (expr, values, _) in operand_faults() {
        for operation in ["Scan", "Query"] {
            let with = |change: &dyn Fn(&mut Value)| {
                let mut body = build(operation, "Tbl", &stored_key(), expr, &json!(null), &values);
                change(&mut body);
                answer(&db, operation, body)
            };
            assert_eq!(
                with(&|body| body["ExclusiveStartKey"] = json!({"zz": {"S": "a"}})),
                "ValidationException: The provided starting key is invalid",
                "{operation}: {expr}"
            );
            assert_eq!(
                with(&|body| body["IndexName"] = json!("nope")),
                "ValidationException: The table does not have the specified index: nope",
                "{operation}: {expr}"
            );
            assert_eq!(
                with(&|body| body["ProjectionExpression"] = json!("a,,b")),
                "ValidationException: Invalid ProjectionExpression: Syntax error; token: \",\", \
                 near: \",,b\"",
                "{operation}: {expr}"
            );
        }
        // A filter may not test a key attribute's inside on a Scan, or a key
        // attribute at all on a Query.
        let scan = build(
            "Scan",
            "Tbl",
            &stored_key(),
            &format!("{expr} AND attribute_exists(pk.a)"),
            &json!(null),
            &values,
        );
        assert_eq!(
            answer(&db, "Scan", scan),
            "ValidationException: Key attributes must be scalars; list random access '[]' and \
             map lookup '.' are not allowed: Key: pk",
            "{expr}"
        );
        let query = build(
            "Query",
            "Tbl",
            &stored_key(),
            &format!("{expr} AND sk = :partition"),
            &json!(null),
            &values,
        );
        assert_eq!(
            answer(&db, "Query", query),
            "ValidationException: Filter Expression can only contain non-primary key attributes: \
             Primary key attribute: sk",
            "{expr}"
        );
        let mut query = build("Query", "Tbl", &stored_key(), expr, &json!(null), &values);
        query["KeyConditionExpression"] = json!("zz = :partition");
        assert_eq!(
            answer(&db, "Query", query),
            "ValidationException: Query condition missed key schema element: pk",
            "{expr}"
        );
    }
}

/// A transaction applies the operand rules to each action in turn once every
/// check it makes before it starts has passed, so another action's fault of
/// that kind is the one reported, whichever comes first in the request.
///
/// What DynamoDB was shown to do is the last case here, one way round: an
/// action with an operand fault followed by a Put with nothing wrong is a
/// ValidationException for the whole request, not a cancellation, and the Put
/// is not written (captured in eu-west-2, 2026-11-29, for `n > :v` with a
/// BOOL). The Put coming first, and an action whose condition merely fails in
/// its place, are inferred from that.
#[test]
fn another_actions_fault_is_reported_ahead_of_an_operand_rule_in_a_transaction() {
    let db = db();
    let other_key = json!({"pk": {"S": "q"}, "sk": {"S": "9"}});
    for (expr, values, detail) in operand_faults() {
        let faulty = json!({"ConditionCheck": build(
            "ConditionCheck", "Tbl", &stored_key(), expr, &json!(null), &values
        )});
        let operand_rule = format!("ValidationException: Invalid ConditionExpression: {detail}");
        let cases = [
            (
                json!({"ConditionCheck": {
                    "TableName": "Tbl", "Key": other_key, "ConditionExpression": "tag = = tag"
                }}),
                "ValidationException: Invalid ConditionExpression: Syntax error; token: \"=\", \
                 near: \"= = tag\""
                    .to_string(),
            ),
            (
                json!({"Put": {"TableName": "Nope", "Item": other_key}}),
                "ResourceNotFoundException: Requested resource not found".to_string(),
            ),
            (
                json!({"Put": {"TableName": "Tbl", "Item": stored_key()}}),
                "ValidationException: Transaction request cannot include multiple operations on \
                 one item"
                    .to_string(),
            ),
            (
                json!({"Put": {
                    "TableName": "Tbl", "Item": other_key,
                    "ConditionExpression": "attribute_exists(tag)",
                    "ExpressionAttributeValues": {":x": {"S": "y"}}
                }}),
                "ValidationException: Value provided in ExpressionAttributeValues unused in \
                 expressions: keys: {:x}"
                    .to_string(),
            ),
            (
                json!({"Put": {
                    "TableName": "Tbl", "Item": other_key,
                    "ConditionExpression": "attribute_exists(tag)"
                }}),
                operand_rule.clone(),
            ),
            (
                json!({"Put": {"TableName": "Tbl", "Item": other_key}}),
                operand_rule.clone(),
            ),
        ];
        for (other, message) in cases {
            for actions in [
                json!([faulty.clone(), other.clone()]),
                json!([other.clone(), faulty.clone()]),
            ] {
                assert_eq!(
                    described(transaction(&db, actions.clone())),
                    message,
                    "{expr}: {actions}"
                );
            }
        }
    }
    // No refused transaction wrote its other action.
    let got = db
        .get_item(request(json!({
            "TableName": "Tbl", "Key": {"pk": {"S": "q"}, "sk": {"S": "9"}}
        })))
        .unwrap();
    assert!(got.item.is_none());
}

/// An update can be refused after its condition has held: for a SET on a key
/// attribute, or an operand of the wrong type. It was refused for that before
/// the operand rules existed, and still is.
#[test]
fn what_stops_an_update_whose_condition_holds_is_reported_ahead_of_an_operand_rule() {
    let db = db();
    let update = |condition: &str, update: &str, values: Value| {
        answer(
            &db,
            "UpdateItem",
            json!({
                "TableName": "Tbl", "Key": stored_key(),
                "UpdateExpression": update, "ConditionExpression": condition,
                "ExpressionAttributeValues": values
            }),
        )
    };
    let stopped = [
        (
            "SET sk = :x",
            json!({":x": {"S": "z"}}),
            "ValidationException: One or more parameter values were invalid: Cannot update \
             attribute sk. This attribute is part of the key",
        ),
        (
            "SET tag = tag + :x",
            json!({":x": {"N": "1"}}),
            "ValidationException: An operand in the update expression has an incorrect data type",
        ),
    ];
    for (expression, values, message) in stopped {
        // `score = score` holds for the stored item when it is run, so the
        // update goes on to what stops it.
        assert_eq!(
            update("score = score", expression, values.clone()),
            message,
            "{expression}"
        );
        // `score < :b` fails when it is run, so nothing else is found wrong
        // with the request and the operand rule is what refuses it.
        let mut with_bool = values;
        with_bool[":b"] = json!({"BOOL": true});
        assert_eq!(
            update("score < :b", expression, with_bool),
            "ValidationException: 1 validation error detected: Invalid ConditionExpression: \
             Incorrect operand type for operator or function; operator or function: <, operand \
             type: BOOL",
            "{expression}"
        );
    }
    let stored = db
        .get_item(request(json!({"TableName": "Tbl", "Key": stored_key()})))
        .unwrap();
    let item = serde_json::to_value(stored.item.unwrap()).unwrap();
    assert_eq!(item["tag"], json!({"S": "t"}));
}

/// An action a transaction cannot run at all cancels it with a
/// `ValidationError` reason, and an empty key value refuses the request. Both
/// did so before the operand rules existed, and still do, in the faulty
/// action itself or in another, whichever comes first.
#[test]
fn an_action_that_cannot_be_run_stops_a_transaction_ahead_of_an_operand_rule() {
    let db = db();
    let cancelled = |codes: &str| {
        format!(
            "TransactionCanceledException: Transaction cancelled, please refer cancellation \
             reasons for specific reasons [{codes}]"
        )
    };
    let wrong_type = json!({"pk": {"N": "1"}, "sk": {"S": "9"}});
    let no_sort_key = json!({"pk": {"S": "q"}});
    let empty_value = json!({"pk": {"S": ""}, "sk": {"S": "9"}});
    let empty_refused = "ValidationException: One or more parameter values are not valid. The \
                         AttributeValue for a key attribute cannot contain an empty string value. \
                         Key: pk";
    let mut checked = 0;
    for (expr, values, _) in operand_faults() {
        // The faulty action itself has the key that doesn't fit.
        for action in ["Put", "Update", "Delete", "ConditionCheck"] {
            for key in [&wrong_type, &no_sort_key] {
                let body = build(action, "Tbl", key, expr, &json!(null), &values);
                assert_eq!(
                    answer(&db, action, body),
                    cancelled("ValidationError"),
                    "{action} {key}: {expr}"
                );
                checked += 1;
            }
            let body = build(action, "Tbl", &empty_value, expr, &json!(null), &values);
            assert_eq!(answer(&db, action, body), empty_refused, "{action}: {expr}");
            checked += 1;
        }
        // Another action has it. The faulty one is given the reason it had
        // before its operands were checked: its condition is run, and fails
        // or holds.
        let faulty = json!({"ConditionCheck": build(
            "ConditionCheck", "Tbl", &stored_key(), expr, &json!(null), &values
        )});
        let when_run = if expr == "score = score" {
            "None"
        } else {
            "ConditionalCheckFailed"
        };
        // A key that doesn't match its table's schema leaves every other action
        // reported `None`, whatever its condition does (run on DynamoDB in
        // eu-west-2, 2026-11-29, for a Delete key of the wrong type beside a
        // failing ConditionCheck).
        let unrunnable = [
            (
                json!({"Delete": {"TableName": "Tbl", "Key": wrong_type}}),
                "None",
            ),
            (
                json!({"Put": {"TableName": "Tbl", "Item": no_sort_key}}),
                when_run,
            ),
            (
                json!({"Update": {
                    "TableName": "Tbl", "Key": {"pk": {"S": "q"}, "sk": {"S": "9"}},
                    "UpdateExpression": "SET tag = tag + :x",
                    "ExpressionAttributeValues": {":x": {"N": "1"}}
                }}),
                when_run,
            ),
        ];
        for (other, beside) in unrunnable {
            assert_eq!(
                described(transaction(&db, json!([faulty.clone(), other.clone()]))),
                cancelled(&format!("{beside}, ValidationError")),
                "{expr}: {other}"
            );
            assert_eq!(
                described(transaction(&db, json!([other.clone(), faulty.clone()]))),
                cancelled(&format!("ValidationError, {beside}")),
                "{expr}: {other}"
            );
            checked += 2;
        }
        let empty = json!({"Delete": {"TableName": "Tbl", "Key": empty_value}});
        for actions in [
            json!([faulty.clone(), empty.clone()]),
            json!([empty.clone(), faulty.clone()]),
        ] {
            assert_eq!(
                described(transaction(&db, actions)),
                empty_refused,
                "{expr}"
            );
            checked += 1;
        }
    }
    assert_eq!(checked, 3 * (4 * 3 + 3 * 2 + 2));
}

/// An update of a key that holds no item, made only of REMOVE and DELETE
/// clauses, stores nothing and is answered as a success. Its condition's
/// operands are still checked: nothing else stops it, so the operand rule is
/// what refuses it, on UpdateItem and on a transaction's Update alike.
#[test]
fn an_update_that_would_store_nothing_is_refused_for_its_operands() {
    let db = db();
    let absent_key = json!({"pk": {"S": "q"}, "sk": {"S": "9"}});
    // `attribute_not_exists(score)` holds for the absent item, so the
    // condition holds when it is run.
    let condition = "attribute_not_exists(score) OR score = score";
    let detail = "The first operand must be distinct from the remaining operands for this \
                  operator or function; operator: =, first operand: [score]";
    let mut checked = 0;
    for clauses in ["REMOVE tag", "DELETE tags :s", "REMOVE tag DELETE tags :s"] {
        let mut body = json!({
            "TableName": "Tbl", "Key": absent_key,
            "UpdateExpression": clauses, "ConditionExpression": condition
        });
        if clauses.contains(":s") {
            body["ExpressionAttributeValues"] = json!({":s": {"SS": ["x"]}});
        }
        for operation in ["UpdateItem", "Update"] {
            assert_eq!(
                answer(&db, operation, body.clone()),
                expression_fault(operation, detail),
                "{operation} {clauses}"
            );
            checked += 1;
        }
    }
    assert_eq!(checked, 6);
    let got = db
        .get_item(request(json!({"TableName": "Tbl", "Key": absent_key})))
        .unwrap();
    assert!(got.item.is_none());
}
