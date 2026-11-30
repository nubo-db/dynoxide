//! PartiQL statements DynamoDB refuses as it reads them, and the words it
//! refuses each in.
//!
//! - A string that never closes, and a backslash before a quote, are not well
//!   formed and get nothing after the envelope.
//! - A statement with a clause missing names what is missing: `SELECT *` has no
//!   FROM, an UPDATE with no SET or REMOVE has no data manipulation, and an
//!   INSERT with no VALUE has no term. `DROP TABLE` is an unsupported operation.
//! - An UPDATE with a FROM after its table has no data manipulation either.
//! - INSERT takes a table name in double quotes, not single, and an attribute
//!   name that is a keyword has to be quoted.
//! - A point with no digit after it is not a number.
//! - A bare word is not a value an INSERT can store.
//! - `LIMIT` is an unsupported clause, placed at the token after it.
//! - `RETURNING` is not supported on INSERT.
//! - Two paths in a SELECT list that would come back under one name are
//!   duplicate identifiers.
//! - A negative list index in an UPDATE is out of range, placed at its digits.
//!
//! Run on DynamoDB in eu-west-2, 2026-11-29.

use dynoxide::Database;
use dynoxide::actions::batch_execute_statement::{
    BatchExecuteStatementRequest, BatchStatementRequest,
};
use dynoxide::actions::create_table::CreateTableRequest;
use dynoxide::actions::execute_statement::{ExecuteStatementRequest, ExecuteStatementResponse};
use dynoxide::actions::put_item::PutItemRequest;
use dynoxide::actions::scan::ScanRequest;
use dynoxide::errors::DynoxideError;
use dynoxide::types::{
    AttributeDefinition, AttributeValue, KeySchemaElement, KeyType, ScalarAttributeType,
};
use std::collections::HashMap;

const NOT_WELL_FORMED: &str = "Statement wasn't well formed, can't be processed: ";

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

fn n(v: &str) -> AttributeValue {
    AttributeValue::N(v.to_string())
}

fn key(name: &str, key_type: KeyType) -> KeySchemaElement {
    KeySchemaElement {
        attribute_name: name.to_string(),
        key_type,
    }
}

fn string_attribute(name: &str) -> AttributeDefinition {
    AttributeDefinition {
        attribute_name: name.to_string(),
        attribute_type: ScalarAttributeType::S,
    }
}

/// `Things`, keyed on `pk`, and `Pairs`, keyed on `pk` and `sk`, each holding
/// one item.
fn db() -> Database {
    let db = Database::memory().unwrap();
    db.create_table(CreateTableRequest {
        table_name: "Things".to_string(),
        key_schema: vec![key("pk", KeyType::HASH)],
        attribute_definitions: vec![string_attribute("pk")],
        ..Default::default()
    })
    .unwrap();
    db.create_table(CreateTableRequest {
        table_name: "Pairs".to_string(),
        key_schema: vec![key("pk", KeyType::HASH), key("sk", KeyType::RANGE)],
        attribute_definitions: vec![string_attribute("pk"), string_attribute("sk")],
        ..Default::default()
    })
    .unwrap();
    db.put_item(PutItemRequest {
        table_name: "Things".to_string(),
        item: HashMap::from([
            ("pk".to_string(), s("seed")),
            ("tags".to_string(), AttributeValue::L(vec![s("a"), s("b")])),
            (
                "m".to_string(),
                AttributeValue::M(HashMap::from([
                    (
                        "a".to_string(),
                        AttributeValue::M(HashMap::from([("b".to_string(), n("1"))])),
                    ),
                    (
                        "l".to_string(),
                        AttributeValue::L(vec![AttributeValue::M(HashMap::from([
                            ("x".to_string(), n("2")),
                            ("b".to_string(), n("3")),
                        ]))]),
                    ),
                ])),
            ),
            (
                "l".to_string(),
                AttributeValue::L(vec![s("zero"), s("one")]),
            ),
        ]),
        ..Default::default()
    })
    .unwrap();
    db.put_item(PutItemRequest {
        table_name: "Pairs".to_string(),
        item: HashMap::from([
            ("pk".to_string(), s("p1")),
            ("sk".to_string(), s("s1")),
            ("status".to_string(), s("as-seeded")),
        ]),
        ..Default::default()
    })
    .unwrap();
    db
}

fn run(
    db: &Database,
    statement: &str,
    parameters: Option<Vec<AttributeValue>>,
) -> Result<ExecuteStatementResponse, DynoxideError> {
    db.execute_statement(ExecuteStatementRequest {
        statement: statement.to_string(),
        parameters,
        ..Default::default()
    })
}

fn refusal(db: &Database, statement: &str, parameters: Option<Vec<AttributeValue>>) -> String {
    match run(db, statement, parameters) {
        Err(DynoxideError::ValidationException(message)) => message,
        other => panic!("{statement}: expected a ValidationException, got {other:?}"),
    }
}

/// How many items both tables hold, to show a refused statement wrote nothing.
fn stored(db: &Database) -> usize {
    ["Things", "Pairs"]
        .iter()
        .map(|table| {
            db.scan(ScanRequest {
                table_name: table.to_string(),
                ..Default::default()
            })
            .unwrap()
            .count
        })
        .sum()
}

/// The 1-based column of the first place `needle` is written in `statement`.
fn column_of(statement: &str, needle: &str) -> usize {
    statement.find(needle).unwrap() + 1
}

/// Statements that are not well formed, with what DynamoDB says after the
/// envelope.
const NOT_WELL_FORMED_CASES: &[(&str, &str)] = &[
    // A string that never closes.
    (r#"SELECT * FROM "Things" WHERE pk = 'abc"#, ""),
    (r#"INSERT INTO "Pairs" VALUE {'pk': 'px, 'sk': 'sx'}"#, ""),
    (r#"SELECT * FROM "Pairs" WHERE pk = 'acme, AND sk='eu'"#, ""),
    // A backslash does not escape a quote; two quotes do.
    (
        r#"INSERT INTO "Things" VALUE {'pk': 'backslash', 'val': 'rock\'n\'roll'}"#,
        "",
    ),
    // An exponent with no digits.
    (r#"INSERT INTO "Things" VALUE {'pk': 'py', 'n': 1e}"#, ""),
    // A literal left open.
    (
        r#"INSERT INTO "Things" VALUE {'pk': 'pz'"#,
        "Expected RIGHT_CURLY",
    ),
    (
        r#"INSERT INTO "Things" VALUE {'pk': 'pw', 'tags': <<'a', 'b'}"#,
        "Expected RIGHT_DOUBLE_ANGLE_BRACKET",
    ),
    // A clause missing.
    ("SELECT *", "Expected FROM after SELECT list"),
    (
        r#"UPDATE "Things" WHERE pk='seed'"#,
        "Expected data manipulation",
    ),
    (r#"INSERT INTO "Things""#, "Unexpected term"),
    (r#"SELECT * FROM "Things" WHERE"#, "Unexpected term"),
    (r#"SELCT * FROM "Things""#, "Expected data manipulation"),
    (
        r#"SELECT * FROM "Things";;"#,
        "Unexpected token after semicolon. (Only one query is allowed.)",
    ),
    // A FROM after an UPDATE's table.
    (
        r#"UPDATE "Pairs" FROM "Pairs" SET status = 'changed' WHERE pk = 'p1' AND sk = 's1'"#,
        "Expected data manipulation",
    ),
    // A table name in single quotes, and a keyword as an attribute name.
    (
        r#"INSERT INTO 'Things' VALUE {'pk': 'single-quoted'}"#,
        "Expected identifier for simple path",
    ),
    (
        r#"INSERT INTO "Things" VALUE {'pk': 'reserved-attr', size: 'x'}"#,
        "Unexpected keyword",
    ),
    // A point with no digit after it.
    (
        r#"INSERT INTO "Things" VALUE {'pk': 'bad', 'n': .e5}"#,
        "Unexpected term",
    ),
];

#[test]
fn a_statement_that_is_not_well_formed_says_what_dynamodb_says() {
    let db = db();
    for (statement, detail) in NOT_WELL_FORMED_CASES {
        assert_eq!(
            refusal(&db, statement, None),
            format!("{NOT_WELL_FORMED}{detail}"),
            "{statement}"
        );
    }
    assert_eq!(stored(&db), 2, "a refused statement wrote something");
}

/// Statements DynamoDB reads and then refuses, in its own words with no
/// envelope.
const REFUSED_CASES: &[(&str, &str)] = &[
    (r#"DROP TABLE "Things""#, "Unsupported operation: DropTable"),
    (
        r#"DELETE FROM "Things""#,
        "Where clause does not contain a mandatory equality on all key attributes",
    ),
    (
        r#"INSERT INTO "Pairs" VALUE {'pk':'p3','sk':'s3'} RETURNING ALL OLD *"#,
        "RETURNING is not supported in INSERT",
    ),
    (
        r#"SELECT m.a.b, m.l[0].b FROM "Things" WHERE pk = 'seed'"#,
        "Duplicate identifiers in select clause: b",
    ),
];

#[test]
fn a_statement_dynamodb_reads_and_refuses_says_why_without_the_envelope() {
    let db = db();
    for (statement, message) in REFUSED_CASES {
        assert_eq!(refusal(&db, statement, None), *message, "{statement}");
    }
    assert_eq!(stored(&db), 2, "a refused statement wrote something");
}

#[test]
fn limit_is_an_unsupported_clause_placed_at_the_token_after_it() {
    let db = db();
    for statement in [
        r#"SELECT * FROM "Things" LIMIT 1"#,
        r#"SELECT * FROM "Things" WHERE pk = 'seed' LIMIT 1"#,
    ] {
        let column = column_of(statement, "LIMIT") + "LIMIT ".len();
        assert_eq!(
            refusal(&db, statement, None),
            format!("Unsupported clause: LIMIT at 1:{column}:1"),
            "{statement}"
        );
    }
}

#[test]
fn a_bare_word_is_not_a_value_an_insert_can_store() {
    let db = db();
    let statement = r#"INSERT INTO "Things" VALUE {'pk': 'bareword', 'flag': yes}"#;
    let column = column_of(statement, "yes");
    assert_eq!(
        refusal(&db, statement, None),
        format!("Unsupported data type: yes under key root at 1:{column}:3")
    );
    assert_eq!(stored(&db), 2, "the refused INSERT wrote something");

    run(
        &db,
        r#"INSERT INTO "Things" VALUE {'pk': 'literal', 'flag': true}"#,
        None,
    )
    .unwrap();
    let items = run(
        &db,
        r#"SELECT flag FROM "Things" WHERE pk = 'literal'"#,
        None,
    )
    .unwrap()
    .items
    .unwrap();
    assert_eq!(
        items,
        vec![HashMap::from([(
            "flag".to_string(),
            AttributeValue::BOOL(true)
        )])]
    );
}

#[test]
fn a_negative_list_index_in_an_update_is_out_of_range_at_its_digits() {
    let db = db();
    let statement = r#"UPDATE "Things" SET tags[-1] = ? WHERE pk = ? RETURNING MODIFIED NEW *"#;
    let column = column_of(statement, "-1]") + 1;
    assert_eq!(
        refusal(&db, statement, Some(vec![s("y"), s("seed")])),
        format!("List index is not within the allowable range; index: [-1] at 1:{column}:1")
    );
    let tags = |db: &Database| {
        run(db, r#"SELECT tags FROM "Things" WHERE pk = 'seed'"#, None)
            .unwrap()
            .items
            .unwrap()
    };
    assert_eq!(
        tags(&db),
        vec![HashMap::from([(
            "tags".to_string(),
            AttributeValue::L(vec![s("a"), s("b")])
        )])],
        "the refused UPDATE changed the list"
    );

    let returned = run(
        &db,
        r#"UPDATE "Things" SET tags[0] = ? WHERE pk = ? RETURNING MODIFIED NEW *"#,
        Some(vec![s("y"), s("seed")]),
    )
    .unwrap()
    .items
    .unwrap();
    assert_eq!(
        returned,
        vec![HashMap::from([(
            "tags".to_string(),
            AttributeValue::L(vec![s("y")])
        )])]
    );
    assert_eq!(
        tags(&db),
        vec![HashMap::from([(
            "tags".to_string(),
            AttributeValue::L(vec![s("y"), s("b")])
        )])]
    );
}

#[test]
fn paths_that_come_back_under_different_names_are_not_duplicates() {
    let db = db();
    let items = run(
        &db,
        r#"SELECT m.a.b, l[1], m.l[0].x FROM "Things" WHERE pk = 'seed'"#,
        None,
    )
    .unwrap()
    .items
    .unwrap();
    assert_eq!(
        items,
        vec![HashMap::from([
            ("b".to_string(), n("1")),
            ("l[1]".to_string(), s("one")),
            ("x".to_string(), n("2")),
        ])]
    );
}

#[test]
fn what_dynamodb_accepts_beside_those_refusals_still_runs() {
    let db = db();
    // A point can start a number when a digit follows it.
    run(
        &db,
        r#"INSERT INTO "Things" VALUE {'pk': 'point', 'n': .5}"#,
        None,
    )
    .unwrap();
    let items = run(&db, r#"SELECT n FROM "Things" WHERE pk = 'point'"#, None)
        .unwrap()
        .items
        .unwrap();
    assert_eq!(items, vec![HashMap::from([("n".to_string(), n("0.5"))])]);

    // Two quotes are one quote inside a string.
    run(
        &db,
        r#"INSERT INTO "Things" VALUE {'pk': 'doubled', 'val': 'rock''n''roll'}"#,
        None,
    )
    .unwrap();
    let items = run(
        &db,
        r#"SELECT val FROM "Things" WHERE pk = 'doubled'"#,
        None,
    )
    .unwrap()
    .items
    .unwrap();
    assert_eq!(
        items,
        vec![HashMap::from([("val".to_string(), s("rock'n'roll"))])]
    );

    // A double-quoted word in a WHERE clause is a name, so this compares the
    // keys with attributes no item has and matches nothing.
    let items = run(
        &db,
        r#"SELECT * FROM "Pairs" WHERE pk = "seed-pk" AND sk = "seed-sk""#,
        None,
    )
    .unwrap()
    .items
    .unwrap();
    assert!(items.is_empty(), "{items:?}");
}

#[test]
fn an_insert_with_returning_in_a_batch_fails_its_own_slot_and_names_no_table() {
    let db = db();
    let statement = |text: &str| {
        let mut member = BatchStatementRequest::default();
        member.statement = text.to_string();
        member
    };
    let responses = db
        .batch_execute_statement(BatchExecuteStatementRequest {
            statements: vec![
                statement(
                    r#"DELETE FROM "Pairs" WHERE pk = 'p1' AND sk = 's1' RETURNING ALL OLD *"#,
                ),
                statement(r#"INSERT INTO "Pairs" VALUE {'pk':'p3','sk':'s3'} RETURNING ALL OLD *"#),
            ],
            ..Default::default()
        })
        .unwrap()
        .responses;
    assert_eq!(responses.len(), 2);

    assert!(responses[0].error.is_none(), "{:?}", responses[0].error);
    assert_eq!(responses[0].table_name.as_deref(), Some("Pairs"));
    assert_eq!(
        responses[0]
            .item
            .as_ref()
            .and_then(|item| item.get("status")),
        Some(&s("as-seeded"))
    );

    let error = responses[1].error.as_ref().expect("the INSERT slot failed");
    assert_eq!(
        (error.code.as_str(), error.message.as_str()),
        ("ValidationError", "RETURNING is not supported in INSERT")
    );
    assert!(responses[1].item.is_none());
    assert!(responses[1].table_name.is_none());
    assert_eq!(stored(&db), 1, "only the Things item is left");
}
