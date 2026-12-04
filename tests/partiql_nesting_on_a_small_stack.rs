//! A PartiQL statement nested as deeply as the parser reads is read and run
//! on a 512 KB stack, and one nested further is refused as too deep to parse,
//! whatever does the nesting: brackets and NOT in a WHERE clause, ANDs and ORs
//! inside brackets, list, map and bag literals, a SET right-hand side's
//! brackets and `list_append` and `if_not_exists` calls, and a statement with
//! no verb. The parser keeps what it has open in a list rather than in one
//! call per level, so the stack it uses doesn't grow with the nesting.
//!
//! The tests run in debug builds, whose frames are larger than a release
//! build's, on a thread with a stack of 512 KB.

use dynoxide::Database;
use dynoxide::actions::execute_statement::ExecuteStatementRequest;
use dynoxide::actions::execute_transaction::ExecuteTransactionRequest;
use dynoxide::errors::DynoxideError;
use serde_json::json;

const SMALL_STACK: usize = 512 * 1024;

const TOO_DEEP: &str = "Statement is nested too deeply to parse";

/// Levels past the parser's limit, still well inside the 8,192-character
/// statement limit.
const DEEP: usize = 120;

fn on_a_small_stack<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
    std::thread::Builder::new()
        .stack_size(SMALL_STACK)
        .spawn(work)
        .unwrap()
        .join()
        .unwrap()
}

fn db() -> Database {
    let db = Database::memory().unwrap();
    db.create_table(
        serde_json::from_value(json!({
            "TableName": "Tbl",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST"
        }))
        .unwrap(),
    )
    .unwrap();
    db.put_item(
        serde_json::from_value(json!({
            "TableName": "Tbl",
            "Item": {
                "pk": {"S": "a"},
                "v": {"N": "1"},
                "s": {"SS": ["x"]},
                "l": {"L": [{"N": "0"}]}
            }
        }))
        .unwrap(),
    )
    .unwrap();
    db
}

fn wrap(open: &str, inner: &str, close: &str, n: usize) -> String {
    format!("{}{}{}", open.repeat(n), inner, close.repeat(n))
}

/// A shape: what it nests, the statement nested `n` levels, and the deepest
/// nesting of it the parser reads.
type Shape = (&'static str, fn(usize) -> String, usize);

fn shapes() -> Vec<Shape> {
    vec![
        (
            "brackets around a WHERE condition",
            |n| {
                format!(
                    r#"SELECT * FROM "Tbl" WHERE {}"#,
                    wrap("(", "pk = 'a'", ")", n)
                )
            },
            64,
        ),
        (
            "NOT and a bracket around a WHERE condition",
            |n| {
                format!(
                    r#"SELECT * FROM "Tbl" WHERE {}"#,
                    wrap("NOT (", "pk = 'b'", ")", n)
                )
            },
            64,
        ),
        (
            "brackets around a function call",
            |n| {
                format!(
                    r#"SELECT * FROM "Tbl" WHERE pk = 'a' AND {}"#,
                    wrap("(", "attribute_exists(v)", ")", n)
                )
            },
            64,
        ),
        (
            "ANDs inside brackets",
            |n| {
                format!(
                    r#"SELECT * FROM "Tbl" WHERE {}"#,
                    wrap("pk = 'a' AND (", "v = 1", ")", n)
                )
            },
            64,
        ),
        (
            "ORs inside brackets",
            |n| {
                format!(
                    r#"SELECT * FROM "Tbl" WHERE pk = 'a' AND ({})"#,
                    wrap("v = 2 OR (", "v = 1", ")", n)
                )
            },
            63,
        ),
        (
            "NOT before ANDs inside brackets",
            |n| {
                format!(
                    r#"SELECT * FROM "Tbl" WHERE pk = 'a' AND {}"#,
                    wrap("NOT (v = 2 AND ", "v = 3", ")", n)
                )
            },
            64,
        ),
        (
            "brackets around an UPDATE's WHERE condition",
            |n| {
                format!(
                    r#"UPDATE "Tbl" SET w = 1 WHERE {}"#,
                    wrap("(", "pk = 'a'", ")", n)
                )
            },
            64,
        ),
        (
            "brackets around a DELETE's WHERE condition",
            |n| {
                format!(
                    r#"DELETE FROM "Tbl" WHERE {}"#,
                    wrap("(", "pk = 'zz'", ")", n)
                )
            },
            64,
        ),
        (
            "a list in a WHERE operand",
            |n| {
                format!(
                    r#"SELECT * FROM "Tbl" WHERE pk = 'a' AND v = {}"#,
                    wrap("[", "1", "]", n)
                )
            },
            64,
        ),
        (
            "a map in a WHERE operand",
            |n| {
                format!(
                    r#"SELECT * FROM "Tbl" WHERE pk = 'a' AND v = {}"#,
                    wrap("{'x': ", "1", "}", n)
                )
            },
            64,
        ),
        (
            "a list in an IN list",
            |n| {
                format!(
                    r#"SELECT * FROM "Tbl" WHERE pk = 'a' AND v IN [{}]"#,
                    wrap("[", "1", "]", n)
                )
            },
            64,
        ),
        (
            "a list in a contains call",
            |n| {
                format!(
                    r#"SELECT * FROM "Tbl" WHERE pk = 'a' AND contains(l, {})"#,
                    wrap("[", "1", "]", n)
                )
            },
            63,
        ),
        (
            "a list in a SET value",
            |n| {
                format!(
                    r#"UPDATE "Tbl" SET w = {} WHERE pk = 'a'"#,
                    wrap("[", "1", "]", n)
                )
            },
            64,
        ),
        (
            "a map in a SET value",
            |n| {
                format!(
                    r#"UPDATE "Tbl" SET w = {} WHERE pk = 'a'"#,
                    wrap("{'x': ", "1", "}", n)
                )
            },
            64,
        ),
        (
            "nested list_append calls in a SET value",
            |n| {
                format!(
                    r#"UPDATE "Tbl" SET w = {} WHERE pk = 'a'"#,
                    wrap("list_append(", "l", ", [1])", n)
                )
            },
            64,
        ),
        (
            "nested if_not_exists calls in a SET value",
            |n| {
                format!(
                    r#"UPDATE "Tbl" SET w = {} WHERE pk = 'a'"#,
                    wrap("if_not_exists(v, ", "1", ")", n)
                )
            },
            64,
        ),
        (
            "brackets in a SET sum",
            |n| {
                format!(
                    r#"UPDATE "Tbl" SET w = {} WHERE pk = 'a'"#,
                    wrap("v - (", "v", ")", n)
                )
            },
            64,
        ),
        (
            "a list in an INSERT's item",
            |n| {
                format!(
                    r#"INSERT INTO "Tbl" VALUE {{'pk': 'i{n}', 'w': {}}}"#,
                    wrap("[", "1", "]", n)
                )
            },
            63,
        ),
        (
            "a map in an INSERT's item",
            |n| {
                format!(
                    r#"INSERT INTO "Tbl" VALUE {{'pk': 'j{n}', 'w': {}}}"#,
                    wrap("{'x': ", "1", "}", n)
                )
            },
            64,
        ),
        (
            "maps in lists in an INSERT's item",
            |n| {
                format!(
                    r#"INSERT INTO "Tbl" VALUE {{'pk': 'k{n}', 'w': {}}}"#,
                    wrap("[{'x': ", "1", "}]", n)
                )
            },
            31,
        ),
        ("brackets with no verb", |n| wrap("(", "1", ")", n), 64),
        ("a list with no verb", |n| wrap("[", "1", "]", n), 64),
        ("a struct with no verb", |n| wrap("{'a': ", "1", "}", n), 64),
    ]
}

fn answer(db: &Database, statement: &str) -> Result<(), DynoxideError> {
    let request: ExecuteStatementRequest =
        serde_json::from_value(json!({"Statement": statement})).unwrap();
    db.execute_statement(request).map(|_| ())
}

fn answer_in_a_transaction(db: &Database, statement: &str) -> Result<(), DynoxideError> {
    let request: ExecuteTransactionRequest = serde_json::from_value(json!({
        "TransactStatements": [{"Statement": statement}]
    }))
    .unwrap();
    db.execute_transaction(request).map(|_| ())
}

fn answer_under_a_token(db: &Database, statement: &str, token: &str) -> Result<(), DynoxideError> {
    let request: ExecuteTransactionRequest = serde_json::from_value(json!({
        "TransactStatements": [{"Statement": statement}],
        "ClientRequestToken": token
    }))
    .unwrap();
    db.execute_transaction(request).map(|_| ())
}

fn too_deep(answer: &Result<(), DynoxideError>) -> bool {
    matches!(answer, Err(DynoxideError::ValidationException(message)) if message.contains(TOO_DEEP))
}

#[test]
fn a_statement_nested_to_the_parsers_limit_runs_on_a_small_stack() {
    let checked = on_a_small_stack(|| {
        let db = db();
        let mut checked = 0;
        for (what, shape, deepest) in shapes() {
            for n in [deepest / 2, deepest] {
                let statement = shape(n);
                let single = answer(&db, &statement);
                assert!(!too_deep(&single), "{what}, {n} levels: {single:?}");
                let transaction = answer_in_a_transaction(&db, &statement);
                assert!(
                    !too_deep(&transaction),
                    "{what}, {n} levels, in a transaction: {transaction:?}"
                );
                checked += 1;
            }
        }
        checked
    });
    assert_eq!(checked, 2 * shapes().len());
}

/// A transaction that carries a ClientRequestToken reads its statement once
/// more for the token, with its keywords in upper case, to tell whether the
/// case of a keyword changes what it means. That read runs on a small stack
/// too, and a replay whose only change is the case of its first keyword is
/// answered as the first call was.
#[test]
fn a_statement_nested_to_the_parsers_limit_runs_on_a_small_stack_under_a_token() {
    let checked = on_a_small_stack(|| {
        let db = db();
        let mut checked = 0;
        for (n, (what, shape, deepest)) in shapes().into_iter().enumerate() {
            let statement = shape(deepest);
            let first_word = statement
                .split(|c: char| !c.is_ascii_alphabetic())
                .next()
                .unwrap_or_default()
                .to_string();
            let lowered = statement.replacen(&first_word, &first_word.to_lowercase(), 1);
            let token = format!("nested-{n}");
            let first = answer_under_a_token(&db, &lowered, &token);
            assert!(!too_deep(&first), "{what}: {first:?}");
            let replay = answer_under_a_token(&db, &statement, &token);
            assert_eq!(
                format!("{replay:?}"),
                format!("{first:?}"),
                "{what}: a replay in another case"
            );
            checked += 1;
        }
        checked
    });
    assert_eq!(checked, shapes().len());
}

#[test]
fn a_statement_nested_past_the_parsers_limit_is_refused_on_a_small_stack() {
    let checked = on_a_small_stack(|| {
        let db = db();
        let mut checked = 0;
        for (what, shape, deepest) in shapes() {
            for n in [deepest + 1, DEEP] {
                let statement = shape(n);
                assert!(statement.chars().count() <= 8192, "{what} fits the limit");
                let single = answer(&db, &statement);
                assert!(too_deep(&single), "{what}, {n} levels: {single:?}");
                let transaction = answer_in_a_transaction(&db, &statement);
                assert!(
                    too_deep(&transaction),
                    "{what}, {n} levels, in a transaction: {transaction:?}"
                );
                checked += 1;
            }
        }
        checked
    });
    assert_eq!(checked, 2 * shapes().len());
}
