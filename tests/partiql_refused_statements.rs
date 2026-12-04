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
//! Run on DynamoDB in eu-west-2, 2026-11-29. Each list and test says whether
//! its statements were run there as written, or extend one that was and were
//! not run themselves.

use dynoxide::Database;
use dynoxide::actions::batch_execute_statement::{
    BatchExecuteStatementRequest, BatchStatementRequest,
};
use dynoxide::actions::create_table::CreateTableRequest;
use dynoxide::actions::execute_statement::{ExecuteStatementRequest, ExecuteStatementResponse};
use dynoxide::actions::execute_transaction::{ExecuteTransactionRequest, ParameterizedStatement};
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
        billing_mode: Some("PAY_PER_REQUEST".to_string()),
        key_schema: vec![key("pk", KeyType::HASH)],
        attribute_definitions: vec![string_attribute("pk")],
        ..Default::default()
    })
    .unwrap();
    db.create_table(CreateTableRequest {
        table_name: "Pairs".to_string(),
        billing_mode: Some("PAY_PER_REQUEST".to_string()),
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
/// envelope. Each was run as written.
const NOT_WELL_FORMED_CASES: &[(&str, &str)] = &[
    // A string that never closes.
    (r#"SELECT * FROM "Things" WHERE pk = 'abc"#, ""),
    (r#"INSERT INTO "Pairs" VALUE {'pk': 'px, 'sk': 'sx'}"#, ""),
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

/// Not run on DynamoDB: each statement extends one in the list above, and is
/// answered as that one was.
const NOT_WELL_FORMED_EXTENSIONS: &[(&str, &str)] = &[
    // A string that never closes, with more of the statement inside it.
    (r#"SELECT * FROM "Pairs" WHERE pk = 'acme, AND sk='eu'"#, ""),
    // A backslash outside a string. The one that was run stood before a quote
    // inside one.
    (r#"SELECT * FROM "Things" WHERE pk = 'a' \"#, ""),
    (r#"SELECT * FROM "Things" WHERE \pk = 'a'"#, ""),
    // A sign with no number after it, as the point with no digit after it.
    (
        r#"INSERT INTO "Things" VALUE {'pk': 'bad', 'n': -}"#,
        "Unexpected term",
    ),
    (
        r#"INSERT INTO "Things" VALUE {'pk': 'bad', 'n': +}"#,
        "Unexpected term",
    ),
];

#[test]
fn statements_like_the_ones_that_are_not_well_formed_are_answered_as_they_were() {
    let db = db();
    for (statement, detail) in NOT_WELL_FORMED_EXTENSIONS {
        assert_eq!(
            refusal(&db, statement, None),
            format!("{NOT_WELL_FORMED}{detail}"),
            "{statement}"
        );
    }
    assert_eq!(stored(&db), 2, "a refused statement wrote something");
}

/// Statements DynamoDB reads and then refuses, in its own words with no
/// envelope. Each was run as written; the SELECT with its key as a parameter.
#[test]
fn a_statement_dynamodb_reads_and_refuses_says_why_without_the_envelope() {
    let db = db();
    assert_eq!(
        refusal(&db, r#"DROP TABLE "Things""#, None),
        "Unsupported operation: DropTable"
    );
    assert_eq!(
        refusal(&db, r#"DELETE FROM "Things""#, None),
        "Where clause does not contain a mandatory equality on all key attributes"
    );
    assert_eq!(
        refusal(
            &db,
            r#"SELECT m.a.b, m.l[0].b FROM "Things" WHERE pk = ?"#,
            Some(vec![s("seed")])
        ),
        "Duplicate identifiers in select clause: b"
    );
    assert_eq!(stored(&db), 2, "a refused statement wrote something");
}

/// Run as written: `SELECT * FROM "t" LIMIT 1`, the first statement here.
/// The others were not run. Each is refused the same way, at whatever token
/// follows `LIMIT` and for that token's length.
#[test]
fn limit_is_an_unsupported_clause_placed_at_the_token_after_it() {
    let db = db();
    for (statement, length) in [
        (r#"SELECT * FROM "Things" LIMIT 1"#, 1),
        (r#"SELECT * FROM "Things" WHERE pk = 'seed' LIMIT 1"#, 1),
        (r#"SELECT * FROM "Things" LIMIT 10"#, 2),
        (r#"SELECT * FROM "Things" LIMIT 'a'"#, 3),
        (r#"SELECT * FROM "Things" LIMIT x"#, 1),
        (r#"SELECT * FROM "Things" LIMIT ?"#, 1),
        (
            r#"SELECT * FROM "Things" WHERE pk = 'seed' ORDER BY pk LIMIT 1"#,
            1,
        ),
    ] {
        let column = column_of(statement, "LIMIT") + "LIMIT ".len();
        assert_eq!(
            refusal(&db, statement, None),
            format!("Unsupported clause: LIMIT at 1:{column}:{length}"),
            "{statement}"
        );
    }
}

fn transaction(db: &Database, statements: &[&str]) -> Result<(), DynoxideError> {
    db.execute_transaction(ExecuteTransactionRequest {
        transact_statements: statements
            .iter()
            .map(|text| ParameterizedStatement {
                statement: text.to_string(),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    })
    .map(|_| ())
}

/// Not run on DynamoDB: a `LIMIT` inside the `EXISTS(SELECT ...)` of a
/// transaction. It was refused before, in other words, and is refused as a
/// SELECT's is, against its statement.
#[test]
fn a_limit_inside_an_exists_check_is_refused_as_a_selects_is() {
    let db = db();
    let outcome = transaction(
        &db,
        &[
            r#"EXISTS(SELECT * FROM "Things" WHERE pk = 'seed' AND n = 1 LIMIT 1)"#,
            r#"UPDATE "Pairs" SET z = 1 WHERE pk = 'p1' AND sk = 's1'"#,
        ],
    );
    match outcome {
        Err(DynoxideError::ValidationException(message)) => assert_eq!(
            message,
            "Validation failed in TransactStatements[0]: Unsupported clause: LIMIT at 1:65:1"
        ),
        other => panic!("expected a ValidationException, got {other:?}"),
    }
}

/// Not run on DynamoDB through ExecuteStatement: an INSERT with RETURNING was
/// run as a member of a BatchExecuteStatement, where it got this message as
/// its own error (see the last test). ExecuteStatement is taken to say the
/// same.
#[test]
fn an_insert_with_returning_is_refused_by_execute_statement_in_the_same_words() {
    let db = db();
    assert_eq!(
        refusal(
            &db,
            r#"INSERT INTO "Pairs" VALUE {'pk':'p3','sk':'s3'} RETURNING ALL OLD *"#,
            None
        ),
        "RETURNING is not supported in INSERT"
    );
    assert_eq!(stored(&db), 2, "the refused INSERT wrote something");
}

/// Not run on DynamoDB: an INSERT with RETURNING and something else wrong
/// with it. Nothing captured says which DynamoDB reports, so each statement
/// is refused for what it was refused for before RETURNING had words of its
/// own: a bare word written ahead of the clause, and otherwise the clause,
/// which was refused where it stood ahead of a missing key and a missing
/// table.
#[test]
fn an_insert_with_returning_and_another_fault_reports_the_fault_it_always_did() {
    let db = db();
    let statement = r#"INSERT INTO "Things" VALUE {'pk': 'r', 'flag': yes} RETURNING ALL OLD *"#;
    assert_eq!(
        refusal(&db, statement, None),
        format!(
            "Unsupported data type: yes under key root at 1:{}:3",
            column_of(statement, "yes")
        )
    );
    for statement in [
        r#"INSERT INTO "Things" VALUE {'x': 1} RETURNING ALL OLD *"#,
        r#"INSERT INTO "Nope" VALUE {'pk': 'r'} RETURNING ALL OLD *"#,
        r#"INSERT INTO "Things" VALUE {'pk': 'r', size: 1} RETURNING ALL OLD *"#,
    ] {
        assert_eq!(
            refusal(&db, statement, None),
            "RETURNING is not supported in INSERT",
            "{statement}"
        );
    }
    assert_eq!(stored(&db), 2, "a refused INSERT wrote something");
}

/// Run as written: the INSERT with `yes`, and the one with `true`.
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

/// Run as written: a key that isn't a string in single quotes, and a name as
/// a value inside the item, each refused where it stands. A nested name's
/// path runs from the top-level attribute's value.
#[test]
fn a_name_or_a_key_that_is_not_a_string_in_an_inserts_item_is_refused_where_it_stands() {
    let db = db();
    let insert = |member: &str| format!(r#"INSERT INTO "Things" VALUE {{'pk': 'n', {member}}}"#);
    let at =
        |statement: &str, token: &str| format!("1:{}:{}", column_of(statement, token), token.len());
    for (key, kind) in [
        ("null", "NULL"),
        ("true", "BOOL"),
        ("false", "BOOL"),
        ("missing", "Missing"),
        ("foo", "Id"),
        ("1", "INT"),
        ("\"value\"", "Id"),
    ] {
        let statement = insert(&format!("{key}: 'x'"));
        assert_eq!(
            refusal(&db, &statement, None),
            format!(
                "Tuple keys must be of type String. Actual type: {kind} under root at {}",
                at(&statement, key)
            ),
            "{statement}"
        );
    }
    let statement = insert("'m': {foo: 1}");
    assert_eq!(
        refusal(&db, &statement, None),
        format!(
            "Tuple keys must be of type String. Actual type: Id under root at {}",
            at(&statement, "foo")
        )
    );

    for (member, token, kind, path) in [
        ("'m': {'a': foo}", "foo", "Id", "root.a"),
        ("'m': {'a': 1, 'b': foo}", "foo", "Id", "root.b"),
        ("'m': {'a': {'b': foo}}", "foo", "Id", "root.a.b"),
        ("'l': [foo]", "foo", "Id", "root[0]"),
        ("'l': [1, foo]", "foo", "Id", "root[1]"),
        ("'l': [[foo]]", "foo", "Id", "root[0][0]"),
        ("'m': {'a': [foo]}", "foo", "Id", "root.a[0]"),
        ("'l': [{'a': foo}]", "foo", "Id", "root[0].a"),
        ("'m': {'a': \"foo\"}", "\"foo\"", "Id", "root.a"),
        ("'m': {'a': foo.bar}", "foo", "Path", "root.a"),
        ("'m': {'a': missing}", "missing", "Missing", "root.a"),
    ] {
        let statement = insert(member);
        assert_eq!(
            refusal(&db, &statement, None),
            format!(
                "Unsupported data type: {kind} under key {path} at {}",
                at(&statement, token)
            ),
            "{statement}"
        );
    }
    let statement = insert("'m': {'a': ?}");
    assert_eq!(
        refusal(&db, &statement, Some(vec![s("param")])),
        format!(
            "Unsupported data type: Parameter under key root.a at {}",
            at(&statement, "?")
        )
    );
    let statement = insert("'f': \"foo\"");
    assert_eq!(
        refusal(&db, &statement, None),
        format!(
            "Unsupported data type: foo under key root at {}",
            at(&statement, "\"foo\"")
        )
    );
    let statement = insert("'s': <<'a', foo>>");
    assert_eq!(
        refusal(&db, &statement, None),
        format!(
            "Unsupported data type: Id under key root at {}",
            at(&statement, "foo")
        )
    );
    assert_eq!(stored(&db), 2, "a refused INSERT wrote something");
}

/// Not run on DynamoDB: a bare word beside something else. The statement that
/// was run held one bare word and nothing else wrong.
#[test]
fn a_bare_word_beside_another_fault_or_nested_is_answered_as_it_always_was() {
    let db = db();
    // The first of two words is the one refused, as it always was, and in
    // the captured words; so is a word written ahead of a number DynamoDB
    // can't hold, a literal left open or a token left over, and one in an
    // INSERT into a table that isn't there or named in single quotes.
    for statement in [
        r#"INSERT INTO "Things" VALUE {'pk': 'w', 'f': yes, 'g': no}"#,
        r#"INSERT INTO "Things" VALUE {'pk': 'w', 'f': yes, 'g': maybe}"#,
        r#"INSERT INTO "Things" VALUE {'pk': 'w', 'n': 1e999, 'f': yes}"#,
        r#"INSERT INTO "Things" VALUE {'pk': 'w', 'f': yes, 'm': {'g': maybe}}"#,
        r#"INSERT INTO "Things" VALUE {'pk': 'w', 'f': yes"#,
        r#"INSERT INTO "Things" VALUE {'pk': 'w', 'f': yes} extra"#,
        r#"INSERT INTO "Things" VALUE {'pk': 'w', size: 1, 'f': yes}"#,
        r#"INSERT INTO "Nope" VALUE {'pk': 'w', 'f': yes}"#,
        r#"INSERT INTO 'Things' VALUE {'pk': 'w', 'f': yes}"#,
    ] {
        assert_eq!(
            refusal(&db, statement, None),
            format!(
                "Unsupported data type: yes under key root at 1:{}:3",
                column_of(statement, "yes")
            ),
            "{statement}"
        );
    }
    // A word inside a nested map is refused as a name under its path within
    // the top-level attribute's value.
    let statement = r#"INSERT INTO "Things" VALUE {'pk': 'w', 'm': {'f': yes}}"#;
    assert_eq!(
        refusal(&db, statement, None),
        format!(
            "Unsupported data type: Id under key root.f at 1:{}:3",
            column_of(statement, "yes")
        )
    );
    assert_eq!(stored(&db), 2, "a refused INSERT wrote something");
}

/// Run as written: `size`, `value` and `select` as attribute names at the top
/// of the item, and `foo` and `"value"` as keys that are names rather than
/// strings. The nested ones were not run. A keyword is refused in the words
/// DynamoDB uses for that keyword (`select` is an unexpected term), and any
/// other key that isn't a single-quoted string is a tuple key of the wrong
/// type.
#[test]
fn a_keyword_as_an_attribute_name_is_refused_anywhere_in_an_inserts_item() {
    let db = db();
    for (literal, expected) in [
        ("{'pk': 'k', select: 1}", "Unexpected term"),
        ("{'pk': 'k', VALUE: 1}", "Unexpected keyword"),
        ("{'pk': 'k', 'm': {size: 1}}", "Unexpected keyword"),
        ("{'pk': 'k', 'l': [{size: 1}]}", "Unexpected keyword"),
        ("{'pk': 'k', 'l': [{'a': {size: 1}}]}", "Unexpected keyword"),
    ] {
        assert_eq!(
            refusal(
                &db,
                &format!(r#"INSERT INTO "Things" VALUE {literal}"#),
                None
            ),
            format!("{NOT_WELL_FORMED}{expected}"),
            "{literal}"
        );
    }
    for (literal, name) in [
        ("{'pk': 'k3', year: 1}", "year"),
        ("{'pk': 'k2', \"size\": 1}", "\"size\""),
    ] {
        let statement = format!(r#"INSERT INTO "Things" VALUE {literal}"#);
        assert_eq!(
            refusal(&db, &statement, None),
            format!(
                "Tuple keys must be of type String. Actual type: Id under root at 1:{}:{}",
                column_of(&statement, name),
                name.len()
            ),
            "{literal}"
        );
    }
    assert_eq!(stored(&db), 2, "a refused INSERT wrote something");

    for literal in [
        "{'pk': 'k1', 'size': 1}",
        "{'pk': 'k4', 'l': [{'size': 1}, {'year': 1}]}",
    ] {
        run(
            &db,
            &format!(r#"INSERT INTO "Things" VALUE {literal}"#),
            None,
        )
        .unwrap_or_else(|e| panic!("{literal}: {e}"));
    }
    assert_eq!(stored(&db), 4);

    // A map written in a SET or a WHERE clause is not an INSERT's item:
    // neither was run, and both read as they always did.
    run(
        &db,
        r#"UPDATE "Things" SET h = {size: 1} WHERE pk = 'seed'"#,
        None,
    )
    .unwrap();
    let items = run(&db, r#"SELECT pk FROM "Things" WHERE h = {size: 1}"#, None)
        .unwrap()
        .items
        .unwrap();
    assert_eq!(items, vec![HashMap::from([("pk".to_string(), s("seed"))])]);
}

/// Not run on DynamoDB: an INSERT DynamoDB says is not well formed, for a
/// table name in single quotes or a keyword as an attribute name, with
/// something else wrong with it. Both statements that were run had nothing
/// else wrong. Each of these is refused for what it was refused for when the
/// name was read as written, and the refusal that is new is made only of a
/// statement that would have been carried out.
#[test]
fn an_insert_that_is_not_well_formed_and_has_another_fault_reports_the_fault_it_always_did() {
    let db = db();
    let message = |statement: &str| run(&db, statement, None).expect_err(statement).to_string();
    for (statement, expected) in [
        (
            r#"INSERT INTO "Nope" VALUE {'pk': 'q', size: 1}"#,
            "Requested resource not found",
        ),
        (
            r#"INSERT INTO 'Nope' VALUE {'pk': 'q'}"#,
            "Requested resource not found",
        ),
        (
            r#"INSERT INTO "Things" VALUE {size: 1}"#,
            "One or more parameter values were invalid: Missing the key pk in the item",
        ),
        (
            r#"INSERT INTO 'Things' VALUE {'pk': 1}"#,
            "Key attribute's data type should match its data type in table's schema: Key pk",
        ),
        (
            r#"INSERT INTO "Things" VALUE {'pk': 'q', size: 1, 'n': 1e999}"#,
            "Number overflow. Attempting to store a number with magnitude larger than \
             supported range under root",
        ),
        (
            r#"INSERT INTO "Things" VALUE {'pk': 'q', size: <<>>}"#,
            "Empty bags are not supported",
        ),
        (
            r#"INSERT INTO "Things" VALUE {'pk': 'q', size: ?}"#,
            "Number of parameters in request and statement don't match.",
        ),
        (
            r#"INSERT INTO 'Things'.'idx' VALUE {'pk': 'q'}"#,
            "FROM clause may only contain a single table name in data manipulation \
             statements at 1:13:8",
        ),
        // An item already there.
        (
            r#"INSERT INTO 'Things' VALUE {'pk': 'seed'}"#,
            "Duplicate primary key exists in table",
        ),
    ] {
        let said = message(statement);
        assert!(said.ends_with(expected), "{statement}: {said}");
    }
    // With nothing else wrong, and where the statement would have run and
    // written nothing, the refusal is made.
    for statement in [
        r#"INSERT INTO 'Things' VALUE {'pk': 'q'}"#,
        r#"INSERT INTO 'Things' VALUE {'pk': 'seed'} IF NOT EXISTS"#,
    ] {
        assert_eq!(
            refusal(&db, statement, None),
            format!("{NOT_WELL_FORMED}Expected identifier for simple path"),
            "{statement}"
        );
    }
    assert_eq!(stored(&db), 2, "a refused INSERT wrote something");

    // In a transaction the refusal is the request's, against its statement,
    // when every statement would have been carried out; nothing is written.
    let outcome = transaction(
        &db,
        &[
            r#"INSERT INTO "Things" VALUE {'pk': 't1'}"#,
            r#"INSERT INTO "Things" VALUE {'pk': 't2', size: 1}"#,
        ],
    );
    match outcome {
        Err(DynoxideError::ValidationException(message)) => assert_eq!(
            message,
            format!(
                "Validation failed in TransactStatements[1]: {NOT_WELL_FORMED}Unexpected keyword"
            )
        ),
        other => panic!("expected a ValidationException, got {other:?}"),
    }
    assert_eq!(stored(&db), 2, "the refused transaction wrote something");
    // Beside a statement that is cancelled, the transaction is cancelled as
    // it was.
    let outcome = transaction(
        &db,
        &[
            r#"INSERT INTO "Things" VALUE {'pk': 'seed'}"#,
            r#"INSERT INTO "Things" VALUE {'pk': 't2', size: 1}"#,
        ],
    );
    assert!(
        matches!(
            outcome,
            Err(DynoxideError::TransactionCanceledException { .. })
        ),
        "{outcome:?}"
    );
    assert_eq!(stored(&db), 2, "the cancelled transaction wrote something");
}

/// Run as written: `SET tags[-1] = ?` with RETURNING, and `SET tags[0] = ?`.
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

/// Not run on DynamoDB: a negative index written other ways, and one in a
/// REMOVE. Each is refused as `SET tags[-1]` was, naming what is written
/// after the sign and placed there.
#[test]
fn other_negative_list_indexes_are_refused_the_same_way() {
    let db = db();
    for (written, named) in [
        ("-1", "-1"),
        ("-0", "-0"),
        ("- 1", "-1"),
        ("-1.5", "-1.5"),
        ("-1e2", "-1e2"),
        ("-01", "-01"),
    ] {
        let digits = written.trim_start_matches(['-', ' ']);
        for clause in ["SET tags[{}] = 'z'", "REMOVE tags[{}]"] {
            let statement = format!(
                r#"UPDATE "Things" {} WHERE pk = 'seed'"#,
                clause.replace("{}", written)
            );
            let column =
                column_of(&statement, &format!("{written}]")) + written.len() - digits.len();
            assert_eq!(
                refusal(&db, &statement, None),
                format!(
                    "List index is not within the allowable range; index: [{named}] at \
                     1:{column}:{}",
                    digits.len()
                ),
                "{statement}"
            );
        }
    }
}

/// Not run on DynamoDB: other pairs of paths that come back under one name.
/// The statement that was run named `m.a.b` beside `m.l[0].b`.
#[test]
fn any_two_paths_that_come_back_under_one_name_are_duplicate_identifiers() {
    let db = db();
    for (list, name) in [
        ("pk, pk", "pk"),
        (r#""tags", tags"#, "tags"),
        ("m.a, a", "a"),
        ("m.a.b, m.b", "b"),
        ("tags, m.a.b, m.l[0].b", "b"),
    ] {
        assert_eq!(
            refusal(&db, &format!(r#"SELECT {list} FROM "Things""#), None),
            format!("Duplicate identifiers in select clause: {name}"),
            "{list}"
        );
    }
}

/// Run as written: a list index repeated, and paths that overlap, each named
/// as DynamoDB named them, the later path first.
#[test]
fn a_repeated_list_index_and_overlapping_paths_are_refused_in_a_select_list() {
    let db = db();
    assert_eq!(
        refusal(
            &db,
            r#"SELECT l[0], l[0] FROM "Things" WHERE pk = 'seed'"#,
            None
        ),
        "Duplicate identifiers in select clause: l[0]"
    );
    for (list, one, two) in [
        ("a, a.b", "[a, b]", "[a]"),
        ("a.b, a", "[a]", "[a, b]"),
        ("l, l[0]", "[l, [0]]", "[l]"),
    ] {
        assert_eq!(
            refusal(
                &db,
                &format!(r#"SELECT {list} FROM "Things" WHERE pk = 'seed'"#),
                None
            ),
            format!(
                "Two document paths overlap with each other; must remove or rewrite one of \
                 these paths; path one: {one}, path two: {two}"
            ),
            "{list}"
        );
    }
    assert_eq!(
        refusal(&db, r#"SELECT *, pk FROM "Things""#, None),
        format!(
            "{NOT_WELL_FORMED}Other expressions may not be present in the select list when \
             '*' is used without dot notation."
        )
    );
}

/// Not run on DynamoDB: a star and a comma with no name after it. Nothing
/// captured says whether DynamoDB reports the star or what is missing, so the
/// statement is refused for what it was refused for before.
#[test]
fn a_star_and_a_comma_with_no_name_after_it_report_the_fault_they_always_did() {
    let db = db();
    for statement in [
        "SELECT * ,",
        r#"SELECT *, FROM "Things""#,
        r#"SELECT *, , pk FROM "Things""#,
        r#"SELECT *, * FROM "Things""#,
        r#"SELECT *, WHERE FROM "Things""#,
    ] {
        assert_eq!(
            refusal(&db, statement, None),
            format!("{NOT_WELL_FORMED}Expected 'FROM' but got ','"),
            "{statement}"
        );
    }
}

/// Not run on DynamoDB: duplicate identifiers in a statement with something
/// else wrong with it. Nothing captured says which DynamoDB reports, so the
/// statement is refused for what it was refused for before.
#[test]
fn duplicate_identifiers_beside_another_fault_report_the_fault_they_always_did() {
    let db = Database::memory().unwrap();
    db.create_table(
        serde_json::from_value(serde_json::json!({
            "TableName": "Indexed",
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"}
            ],
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"},
                {"AttributeName": "g", "AttributeType": "S"}
            ],
            "GlobalSecondaryIndexes": [{
                "IndexName": "g-keys",
                "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "KEYS_ONLY"}
            }],
            "BillingMode": "PAY_PER_REQUEST"
        }))
        .unwrap(),
    )
    .unwrap();
    let message = |statement: &str| run(&db, statement, None).expect_err(statement).to_string();
    for (statement, expected) in [
        // A table that isn't there, and an index that isn't.
        (
            r#"SELECT m.a.b, m.l[0].b FROM "Nope""#,
            "Requested resource not found",
        ),
        (
            r#"SELECT m.a.b, m.l[0].b FROM "Indexed"."nope""#,
            "The table does not have the specified index",
        ),
        // Attributes the index does not carry.
        (
            r#"SELECT x.b, y.b FROM "Indexed"."g-keys""#,
            "does not project [x, y]",
        ),
        // A number DynamoDB can't hold, and a function it doesn't have.
        (
            r#"SELECT m.a.b, m.l[0].b FROM "Indexed" WHERE n = 1e999"#,
            "Number overflow. Attempting to store a number with magnitude larger than \
             supported range under root",
        ),
        (
            r#"SELECT m.a.b, m.l[0].b FROM "Indexed" WHERE foo(n)"#,
            "Unrecognized function: foo at 1:45:3",
        ),
        // An ORDER BY that is refused.
        (
            r#"SELECT m.a.b, m.l[0].b FROM "Indexed" ORDER BY n"#,
            "Must have WHERE clause in the statement when using ORDER BY clause.",
        ),
        (
            r#"SELECT m.a.b, m.l[0].b FROM "Indexed" WHERE pk = 'k' ORDER BY n"#,
            "Attribute n in ORDER BY clause must be part of the primary key",
        ),
        // A LIMIT clause.
        (
            r#"SELECT m.a.b, m.l[0].b FROM "Indexed" LIMIT 1"#,
            "Unsupported clause: LIMIT at 1:45:1",
        ),
        // With nothing else wrong, the duplicate is what is refused.
        (
            r#"SELECT m.a.b, m.l[0].b FROM "Indexed""#,
            "Duplicate identifiers in select clause: b",
        ),
    ] {
        let said = message(statement);
        assert!(said.ends_with(expected), "{statement}: {said}");
    }
}

/// Not run on DynamoDB: duplicate identifiers in a transaction and in a
/// batch. The statement was run through ExecuteStatement. A transaction
/// reports the refusal against its statement, as it does one made while
/// reading a statement, and a batch as the member's own error. Where another
/// statement is at fault, or the batch names an item twice, the request is
/// answered as it always was. An `EXISTS(SELECT ...)` returns nothing under
/// any name, and runs as it did.
#[test]
fn duplicate_identifiers_in_a_transaction_or_a_batch_are_the_statements_own_refusal() {
    let db = db();
    let duplicate = r#"SELECT m.a.b, m.l[0].b FROM "Things" WHERE pk = 'seed'"#;
    match transaction(
        &db,
        &[
            r#"SELECT * FROM "Pairs" WHERE pk = 'p1' AND sk = 's1'"#,
            duplicate,
        ],
    ) {
        Err(DynoxideError::ValidationException(message)) => assert_eq!(
            message,
            "Validation failed in TransactStatements[1]: Duplicate identifiers in select \
             clause: b"
        ),
        other => panic!("expected a ValidationException, got {other:?}"),
    }
    let outcome = transaction(&db, &[r#"SELECT * FROM "Nope" WHERE pk = 'p1'"#, duplicate]);
    assert!(
        !matches!(outcome, Err(DynoxideError::ValidationException(_)) | Ok(())),
        "{outcome:?}"
    );
    transaction(
        &db,
        &[
            r#"EXISTS(SELECT m.a.b, m.l[0].b FROM "Things" WHERE pk = 'seed' AND tags IS NOT MISSING)"#,
            r#"UPDATE "Pairs" SET z = 1 WHERE pk = 'p1' AND sk = 's1'"#,
        ],
    )
    .unwrap();

    let member = |text: &str| {
        let mut member = BatchStatementRequest::default();
        member.statement = text.to_string();
        member
    };
    let responses = db
        .batch_execute_statement(BatchExecuteStatementRequest {
            statements: vec![
                member(duplicate),
                member(r#"SELECT * FROM "Pairs" WHERE pk = 'p1' AND sk = 's1'"#),
            ],
            ..Default::default()
        })
        .unwrap()
        .responses;
    let error = responses[0].error.as_ref().expect("the first slot failed");
    assert_eq!(
        (error.code.as_str(), error.message.as_str()),
        (
            "ValidationError",
            "Duplicate identifiers in select clause: b"
        )
    );
    assert!(responses[0].item.is_none());
    assert!(responses[1].error.is_none(), "{:?}", responses[1].error);
    assert_eq!(responses[1].table_name.as_deref(), Some("Pairs"));

    let twice = db.batch_execute_statement(BatchExecuteStatementRequest {
        statements: vec![
            member(duplicate),
            member(r#"SELECT * FROM "Things" WHERE pk = 'seed'"#),
        ],
        ..Default::default()
    });
    match twice {
        Err(DynoxideError::ValidationException(message)) => {
            assert_eq!(message, "Provided list of item keys contains duplicates")
        }
        other => panic!("expected a ValidationException, got {other:?}"),
    }
}

/// Run as written, with the key as a parameter.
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

/// Run as written.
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

/// Run as written, with an UPDATE as a third member.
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
