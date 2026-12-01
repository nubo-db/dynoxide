//! What a Query refuses about its key condition, and in what words.
//!
//! Captured on DynamoDB in eu-west-2, 2026-11-29, except where a case says it
//! is inferred from its neighbours. Dynoxide answered most of these with a
//! wording of its own (`Unexpected operator in KeyConditionExpression: <>`),
//! or without the `Invalid KeyConditionExpression: ` prefix, and ran the two
//! empty key values.

use dynoxide::Database;
use serde_json::{Value, json};

fn request<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

/// `Tbl` keyed on string `pk` and `sk` with one item, and `Solo` keyed on
/// string `pk` alone with three.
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
        "TableName": "Tbl", "Item": {"pk": {"S": "p"}, "sk": {"S": "s"}}
    })))
    .unwrap();
    db.create_table(request(json!({
        "TableName": "Solo",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST"
    })))
    .unwrap();
    for pk in ["a", "b", "c"] {
        db.put_item(request(
            json!({"TableName": "Solo", "Item": {"pk": {"S": pk}}}),
        ))
        .unwrap();
    }
    db
}

/// The message a Query of `table` with this key condition is refused with.
fn refusal(db: &Database, table: &str, expr: &str, values: Value, names: Value) -> String {
    let mut query = json!({
        "TableName": table, "KeyConditionExpression": expr,
        "ExpressionAttributeValues": values
    });
    if !names.is_null() {
        query["ExpressionAttributeNames"] = names;
    }
    match db.query(request(query)) {
        Ok(response) => panic!("{expr:?} was accepted: {response:?}"),
        Err(err) => {
            assert_eq!(
                err.error_type(),
                "com.amazon.coral.validate#ValidationException",
                "{expr:?}: {err:?}"
            );
            err.to_string()
        }
    }
}

fn p_and_s() -> Value {
    json!({":p": {"S": "p"}, ":s": {"S": "s"}})
}

#[test]
fn size_in_a_key_condition_is_a_nested_operation() {
    let db = db();
    let nested = "Invalid KeyConditionExpression: KeyConditionExpressions cannot contain nested \
                  operations";
    assert_eq!(
        refusal(
            &db,
            "Tbl",
            "size(pk) = :n",
            json!({":n": {"N": "1"}}),
            json!(null)
        ),
        nested
    );
    // Inferred: on the sort key, and on the right of the comparison.
    for expr in ["pk = :p AND size(sk) > :s", "pk = :p AND :s < size(sk)"] {
        assert_eq!(
            refusal(&db, "Tbl", expr, p_and_s(), json!(null)),
            nested,
            "{expr}"
        );
    }
}

#[test]
fn an_operator_a_key_condition_cannot_use_is_named_as_one() {
    let db = db();
    let invalid = "Invalid KeyConditionExpression: Invalid operator used in KeyConditionExpression";
    let captured = [
        ("pk = :p AND sk <> :s", p_and_s()),
        ("pk = :p OR sk = :s", p_and_s()),
        ("attribute_type(pk, :t)", json!({":t": {"S": "S"}})),
        ("contains(pk, :v)", json!({":v": {"S": "p"}})),
    ];
    // Inferred from those: the rest of what the expression grammar reads and
    // a key condition has no use for.
    let inferred = [
        ("pk = :p AND :s <> sk", p_and_s()),
        ("pk = :p AND NOT sk = :s", p_and_s()),
        ("pk = :p AND sk IN (:s)", p_and_s()),
        (
            "pk = :p AND attribute_exists(sk)",
            json!({":p": {"S": "p"}}),
        ),
        (
            "pk = :p AND attribute_not_exists(sk)",
            json!({":p": {"S": "p"}}),
        ),
    ];
    for (expr, values) in captured.into_iter().chain(inferred) {
        assert_eq!(
            refusal(&db, "Tbl", expr, values, json!(null)),
            invalid,
            "{expr}"
        );
    }
}

#[test]
fn begins_with_is_matched_as_written() {
    // Inferred from the FilterExpression's `Size`: a function's name in
    // another case is not that function.
    let db = db();
    assert_eq!(
        refusal(
            &db,
            "Tbl",
            "pk = :p AND BEGINS_WITH(sk, :s)",
            p_and_s(),
            json!(null)
        ),
        "Invalid KeyConditionExpression: Invalid function name; function: BEGINS_WITH"
    );
    // Not captured: a wrongly cased name beside another fault. Every fault a
    // key condition was refused for before this rule is still reported in its
    // place, so the name is looked at once the rest has passed.
    for (table, expr, values, other) in [
        (
            "Tbl",
            "pk = :p AND BEGINS_WITH(sk, :n)",
            json!({":p": {"S": "p"}, ":n": {"N": "1"}}),
            "Invalid KeyConditionExpression: Incorrect operand type for operator or function; \
             operator or function: begins_with, operand type: N",
        ),
        (
            "Tbl",
            "pk = :p AND Begins_With(sk, :w)",
            json!({":p": {"S": "p"}}),
            "Invalid KeyConditionExpression: An expression attribute value used in expression \
             is not defined; attribute value: :w",
        ),
        (
            "Tbl",
            "pk = :p AND begins_With(sk, :s)",
            json!({":p": {"S": "p"}, ":s": {"S": "s"}, ":u": {"S": "u"}}),
            "Value provided in ExpressionAttributeValues unused in expressions: keys: {:u}",
        ),
        (
            "Tbl",
            "pk = :p AND BEGINS_WITH(zz, :s)",
            p_and_s(),
            "Query condition missed key schema element: sk",
        ),
        (
            "Tbl",
            "pk = :p AND BEGINS_WITH(sk, :s, :s)",
            p_and_s(),
            r#"Invalid KeyConditionExpression: Syntax error; token: ",", near: ":s, :s""#,
        ),
        (
            "Tbl",
            "pk = :p AND SIZE(sk)",
            json!({":p": {"S": "p"}}),
            r#"Invalid KeyConditionExpression: Syntax error; token: "<EOF>", near: ")""#,
        ),
        (
            "Tbl",
            "pk = :p AND Contains(sk, :s)",
            p_and_s(),
            "Unexpected operator in KeyConditionExpression: (",
        ),
    ] {
        assert_eq!(
            refusal(&db, table, expr, values, json!(null)),
            other,
            "{expr}"
        );
    }
    let query = db
        .query(request(json!({
            "TableName": "Tbl",
            "KeyConditionExpression": "pk = :p AND begins_with(sk, :s)",
            "ExpressionAttributeValues": p_and_s()
        })))
        .unwrap();
    assert_eq!(query.count, 1);
}

#[test]
fn a_reserved_word_is_reported_with_the_prefix_and_ahead_of_a_nested_path() {
    let db = db();
    let reserved = "Invalid KeyConditionExpression: Attribute name is a reserved keyword; \
                    reserved keyword: data";
    for expr in ["data.foo = :v", "data = :v", "pk = :v AND data[0] = :v"] {
        assert_eq!(
            refusal(&db, "Tbl", expr, json!({":v": {"S": "u"}}), json!(null)),
            reserved,
            "{expr}"
        );
    }
}

/// Dynoxide already answered this way before the messages above were matched
/// to DynamoDB's. The test is kept so that matching them doesn't move it: a
/// reserved word and `size()` are both looked for in the same text.
#[test]
fn a_condition_on_a_nested_attribute_is_refused() {
    let db = db();
    let nested = "Invalid KeyConditionExpression: KeyConditionExpressions cannot have conditions \
                  on nested attributes";
    let one = || json!({":v": {"S": "u"}});
    let two = || json!({":p": {"S": "u"}, ":v": {"S": "m"}});
    let cases = [
        ("pk.foo = :v", one(), json!(null)),
        ("pk[0] = :v", one(), json!(null)),
        ("pk = :p AND sk.foo = :v", two(), json!(null)),
        ("pk = :p AND sk[0] = :v", two(), json!(null)),
        ("pk = :p AND begins_with(sk.foo, :v)", two(), json!(null)),
        (
            "pk = :p AND sk.foo BETWEEN :v AND :w",
            json!({":p": {"S": "u"}, ":v": {"S": "a"}, ":w": {"S": "z"}}),
            json!(null),
        ),
        ("pk = :p AND :v < sk.foo", two(), json!(null)),
        ("pk.foo > :v", one(), json!(null)),
        ("foo.bar = :v", one(), json!(null)),
        ("#d.foo = :v", one(), json!({"#d": "pk"})),
    ];
    for (expr, values, names) in cases {
        assert_eq!(refusal(&db, "Tbl", expr, values, names), nested, "{expr}");
    }
}

/// Dynoxide already answered this way before the messages above were matched
/// to DynamoDB's. The test is kept so that matching them doesn't move it: a
/// key condition is read with the expression grammar first, and text that
/// breaks it is reported as that.
#[test]
fn a_key_condition_that_breaks_the_grammar_is_a_syntax_error() {
    let db = db();
    for (expr, detail) in [
        (
            "pk = :p AND",
            r#"Syntax error; token: "<EOF>", near: "AND""#,
        ),
        ("pk = = :p", r#"Syntax error; token: "=", near: "= = :p""#),
    ] {
        assert_eq!(
            refusal(&db, "Tbl", expr, json!({":p": {"S": "p"}}), json!(null)),
            format!("Invalid KeyConditionExpression: {detail}"),
            "{expr}"
        );
    }
}

/// Not captured. A FilterExpression's operand may stand in parentheses, which
/// DynamoDB showed for `(size(s)) = :n` on a Scan. Nobody asked it the same of
/// a key condition, so these are answered as they were before that was
/// learnt: as text the grammar doesn't read, stopping at the parenthesis.
#[test]
fn an_operand_in_parentheses_is_a_syntax_error_in_a_key_condition() {
    let db = db();
    for (expr, detail) in [
        ("pk = (:p)", r#"Syntax error; token: "(", near: "= (:p""#),
        ("(pk) = :p", r#"Syntax error; token: ")", near: "pk) =""#),
        (
            "pk = :p AND sk = (:s)",
            r#"Syntax error; token: "(", near: "= (:s""#,
        ),
        (
            "pk = :p AND (sk) = :s",
            r#"Syntax error; token: ")", near: "sk) =""#,
        ),
        (
            "pk = :p AND sk BETWEEN (:p) AND (:s)",
            r#"Syntax error; token: "(", near: "BETWEEN (:p""#,
        ),
        (
            "pk = :p AND begins_with((sk), :s)",
            r#"Syntax error; token: "(", near: "((sk""#,
        ),
    ] {
        assert_eq!(
            refusal(&db, "Tbl", expr, p_and_s(), json!(null)),
            format!("Invalid KeyConditionExpression: {detail}"),
            "{expr}"
        );
    }
    // A whole condition in parentheses is read, as it always was.
    for expr in ["(pk = :p) AND sk = :s", "pk = :p AND (sk = :s)"] {
        let query = db
            .query(request(json!({
                "TableName": "Tbl",
                "KeyConditionExpression": expr,
                "ExpressionAttributeValues": p_and_s()
            })))
            .unwrap();
        assert_eq!(query.count, 1, "{expr}");
    }
}

/// Not captured: DynamoDB was asked about each of these faults alone. Where an
/// expression holds two, the one met first reading left to right is reported,
/// which is where Dynoxide's key condition parser stopped before its messages
/// were matched to DynamoDB's.
#[test]
fn the_first_of_two_faults_in_a_key_condition_is_the_one_reported() {
    let db = db();
    let undefined = "Invalid KeyConditionExpression: An expression attribute name used in the \
                     document path is not defined; attribute name: #u";
    let invalid = "Invalid KeyConditionExpression: Invalid operator used in KeyConditionExpression";
    let nested = "Invalid KeyConditionExpression: KeyConditionExpressions cannot contain nested \
                  operations";
    let reserved = "Invalid KeyConditionExpression: Attribute name is a reserved keyword; \
                    reserved keyword: data";
    let n = || json!({":p": {"S": "p"}, ":s": {"S": "s"}, ":n": {"N": "1"}});
    for (expr, message) in [
        // A name nobody defined, then an operator a key condition can't use.
        ("pk = :p AND #u <> :s", undefined),
        ("#u = :p OR sk = :s", undefined),
        // The other way round.
        ("pk = :p AND sk <> #u", invalid),
        // A value nobody defined is looked for after the whole text is read.
        ("pk = :u AND sk <> :s", invalid),
        // An operator, then `size()`; and `size()`, then an operator.
        ("pk = :p AND sk <> :s AND size(zz) = :n", invalid),
        ("size(pk) = :n OR pk = :p", nested),
        // A reserved word on either side of them.
        ("data = :p AND sk <> :s", reserved),
        ("pk = :p AND sk <> data", invalid),
        ("pk = :p AND sk < size(data)", nested),
    ] {
        let values = match expr {
            e if e.contains(":n") && e.contains(":s") => n(),
            e if e.contains(":n") => json!({":p": {"S": "p"}, ":n": {"N": "1"}}),
            e if e.contains(":s") => p_and_s(),
            _ => json!({":p": {"S": "p"}}),
        };
        assert_eq!(
            refusal(&db, "Tbl", expr, values, json!(null)),
            message,
            "{expr}"
        );
    }
}

#[test]
fn an_empty_string_for_a_table_key_value_is_refused() {
    let db = db();
    let empty = |key: &str| {
        format!(
            "One or more parameter values are not valid. The AttributeValue for a key attribute \
             cannot contain an empty string value. Key: {key}"
        )
    };
    assert_eq!(
        refusal(&db, "Tbl", "pk = :v", json!({":v": {"S": ""}}), json!(null)),
        empty("pk")
    );
    assert_eq!(
        refusal(
            &db,
            "Tbl",
            "pk = :p AND sk = :v",
            json!({":p": {"S": "p"}, ":v": {"S": ""}}),
            json!(null)
        ),
        empty("sk")
    );
    // Inferred: the same value through the legacy member is the same equality.
    let legacy = db
        .query(request(json!({
            "TableName": "Tbl",
            "KeyConditions": {
                "pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": ""}]}
            }
        })))
        .unwrap_err();
    assert_eq!(legacy.to_string(), empty("pk"));
}

/// Captured on a table with no sort key, which is the table used here. A
/// table with one, and an index's partition key, are answered the same by
/// inference.
#[test]
fn a_range_comparison_on_a_partition_key_reports_a_value_of_the_wrong_type_first() {
    let db = db();
    let mismatch = "One or more parameter values were invalid: Condition parameter type does not \
                    match schema type";
    // (value first, its operator as written, key first, its operator).
    let pairs = [
        (":v >= pk", ">=", "pk <= :v", "<="),
        (":v <= pk", "<=", "pk >= :v", ">="),
        (":v > pk", ">", "pk < :v", "<"),
        (":v < pk", "<", "pk > :v", ">"),
    ];
    for (value_first, value_first_op, key_first, key_first_op) in pairs {
        for (expr, operator) in [(value_first, value_first_op), (key_first, key_first_op)] {
            // A string is the key's own type: the comparison is what's wrong.
            assert_eq!(
                refusal(&db, "Solo", expr, json!({":v": {"S": "x"}}), json!(null)),
                "Query key condition not supported",
                "{expr} S"
            );
            // A number is a type the operator takes and the key doesn't have.
            assert_eq!(
                refusal(&db, "Solo", expr, json!({":v": {"N": "1"}}), json!(null)),
                mismatch,
                "{expr} N"
            );
            // A boolean is a type the operator never takes.
            assert_eq!(
                refusal(
                    &db,
                    "Solo",
                    expr,
                    json!({":v": {"BOOL": true}}),
                    json!(null)
                ),
                format!(
                    "Invalid KeyConditionExpression: Incorrect operand type for operator or \
                     function; operator or function: {operator}, operand type: BOOL"
                ),
                "{expr} BOOL"
            );
        }
    }
    let query = db
        .query(request(json!({
            "TableName": "Solo", "KeyConditionExpression": "pk = :p",
            "ExpressionAttributeValues": {":p": {"S": "b"}}
        })))
        .unwrap();
    assert_eq!(query.count, 1);
}

#[test]
fn a_legacy_key_condition_operator_no_key_can_take_is_not_indexable() {
    // Captured for NE, CONTAINS and NULL on a table's sort key; IN, NOT_NULL
    // and NOT_CONTAINS are inferred from them. The same operators on a
    // partition key, on an index's keys or on an attribute that is no key
    // get the same answer from Dynoxide, and nobody asked DynamoDB about
    // those.
    let db = db();
    let on_pk = json!({"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "p"}]});
    for (operator, values) in [
        ("NE", json!([{"S": "beta"}])),
        ("CONTAINS", json!([{"S": "e"}])),
        ("NULL", json!([])),
        ("IN", json!([{"S": "beta"}])),
        ("NOT_NULL", json!([])),
        ("NOT_CONTAINS", json!([{"S": "e"}])),
    ] {
        let err = db
            .query(request(json!({
                "TableName": "Tbl",
                "KeyConditions": {
                    "pk": on_pk,
                    "sk": {"ComparisonOperator": operator, "AttributeValueList": values}
                }
            })))
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "One or more parameter values were invalid: Attempted conditional constraint is not \
             an indexable operation",
            "{operator}"
        );
    }
    let query = db
        .query(request(
            json!({"TableName": "Tbl", "KeyConditions": {"pk": on_pk}}),
        ))
        .unwrap();
    assert_eq!(query.count, 1);
}
