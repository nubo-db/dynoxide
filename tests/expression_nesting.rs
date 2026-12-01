//! Expressions nested as deeply as their limits allow.
//!
//! A condition, filter or key condition has no nesting limit of its own.
//! What bounds it is the 4,096 bytes of its text and the 300 operators it may
//! hold, so the deepest condition that runs is one of 300 operators, and one
//! operator more is refused with the operator count whatever its shape. Text
//! that is not an expression at all is a syntax error, however long the run
//! of parentheses or NOTs it opens with.
//!
//! The right-hand side of a SET action in an UpdateExpression is not held to
//! the operator limit, so it has a nesting limit instead: 300 levels. That
//! limit and its message are Dynoxide's own and were not captured from
//! DynamoDB.
//!
//! Every request here runs on a thread with a 512 KB stack, the size an
//! embedding application might give a worker.

use dynoxide::Database;
use dynoxide::DynoxideError;
use serde_json::{Value, json};

const SMALL_STACK: usize = 512 * 1024;

/// The most operators an expression may hold.
const MAX_OPERATORS: usize = 300;

/// The deepest a SET value may nest.
const MAX_SET_NESTING: usize = 300;

const TOO_MANY_OPERATORS: &str = "The expression contains too many operators; operator count: 301";
const NESTED_TOO_DEEPLY: &str =
    "Invalid UpdateExpression: The expression is nested too deeply; maximum depth: 300";

fn request<T: serde::de::DeserializeOwned>(value: Value) -> Result<T, String> {
    serde_json::from_value(value).map_err(|e| e.to_string())
}

/// Run `work` on a thread with a 512 KB stack.
fn on_a_small_stack<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
    std::thread::Builder::new()
        .stack_size(SMALL_STACK)
        .spawn(work)
        .unwrap()
        .join()
        .expect("the request panicked")
}

/// Table `Tbl` keyed on `pk`, holding one item whose `a` is 1.
fn db() -> Database {
    let db = Database::memory().unwrap();
    db.create_table(
        request(json!({
            "TableName": "Tbl",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST"
        }))
        .unwrap(),
    )
    .unwrap();
    db.put_item(
        request(json!({
            "TableName": "Tbl",
            "Item": {"pk": {"S": "p"}, "a": {"N": "1"}, "l": {"L": [{"N": "0"}]}}
        }))
        .unwrap(),
    )
    .unwrap();
    db
}

/// What a request with a condition came to.
#[derive(Debug, PartialEq)]
enum Outcome {
    /// The condition held: the write happened, or the item was returned.
    Held,
    /// The condition was evaluated and did not hold.
    DidNotHold,
    /// The request was refused before anything was evaluated.
    Refused(String),
}

fn outcome<T>(result: Result<T, DynoxideError>, held: impl FnOnce(&T) -> bool) -> Outcome {
    match result {
        Ok(response) if held(&response) => Outcome::Held,
        Ok(_) => Outcome::DidNotHold,
        Err(DynoxideError::ConditionalCheckFailedException(..))
        | Err(DynoxideError::TransactionCanceledException(..)) => Outcome::DidNotHold,
        Err(err) => Outcome::Refused(err.to_string()),
    }
}

/// The values every condition here uses: `:v` is what `a` holds, `:w` is not.
fn values() -> Value {
    json!({":v": {"N": "1"}, ":w": {"N": "2"}})
}

/// Only the values `expr` uses, since an unused one is its own refusal.
fn values_used(expr: &str) -> Value {
    let mut used = serde_json::Map::new();
    for (name, value) in values().as_object().unwrap() {
        if expr.contains(name.as_str()) {
            used.insert(name.clone(), value.clone());
        }
    }
    Value::Object(used)
}

fn with_values(mut body: Value, expr: &str) -> Value {
    let used = values_used(expr);
    if !used.as_object().unwrap().is_empty() {
        body["ExpressionAttributeValues"] = used;
    }
    body
}

/// The routes that take a condition and evaluate it against the item.
const CONDITION_ROUTES: [&str; 9] = [
    "Scan FilterExpression",
    "Query FilterExpression",
    "PutItem ConditionExpression",
    "UpdateItem ConditionExpression",
    "DeleteItem ConditionExpression",
    "TransactWriteItems ConditionCheck",
    "TransactWriteItems Put",
    "TransactWriteItems Update",
    "TransactWriteItems Delete",
];

/// The two routes that delete. Each adds a guard to the condition it is
/// given, so that the item is still there for the route after it.
const DELETE_ROUTES: [&str; 2] = [
    "DeleteItem ConditionExpression",
    "TransactWriteItems Delete",
];

fn run_condition(db: &Database, route: &str, expr: &str) -> Outcome {
    let key = json!({"pk": {"S": "p"}});
    let item = json!({"pk": {"S": "p"}, "a": {"N": "1"}, "l": {"L": [{"N": "0"}]}});
    let refused = |e: String| Outcome::Refused(e);
    match route {
        "Scan FilterExpression" => {
            let body = with_values(json!({"TableName": "Tbl", "FilterExpression": expr}), expr);
            match request(body) {
                Ok(r) => outcome(db.scan(r), |r| r.count == 1),
                Err(e) => refused(e),
            }
        }
        "Query FilterExpression" => {
            let mut body = with_values(
                json!({
                    "TableName": "Tbl",
                    "KeyConditionExpression": "pk = :p",
                    "FilterExpression": expr
                }),
                expr,
            );
            body["ExpressionAttributeValues"][":p"] = json!({"S": "p"});
            match request(body) {
                Ok(r) => outcome(db.query(r), |r| r.count == 1),
                Err(e) => refused(e),
            }
        }
        "PutItem ConditionExpression" => {
            let body = with_values(
                json!({"TableName": "Tbl", "Item": item, "ConditionExpression": expr}),
                expr,
            );
            match request(body) {
                Ok(r) => outcome(db.put_item(r), |_| true),
                Err(e) => refused(e),
            }
        }
        "UpdateItem ConditionExpression" => {
            let mut body = with_values(
                json!({
                    "TableName": "Tbl",
                    "Key": key,
                    "UpdateExpression": "SET a = :one",
                    "ConditionExpression": expr
                }),
                expr,
            );
            body["ExpressionAttributeValues"][":one"] = json!({"N": "1"});
            match request(body) {
                Ok(r) => outcome(db.update_item(r), |_| true),
                Err(e) => refused(e),
            }
        }
        "DeleteItem ConditionExpression" => {
            // The condition is written so that a delete never goes through:
            // the item has to be there for the next route.
            let guarded = format!("{expr} AND attribute_not_exists(pk)");
            let body = with_values(
                json!({"TableName": "Tbl", "Key": key, "ConditionExpression": guarded}),
                expr,
            );
            match request(body) {
                Ok(r) => outcome(db.delete_item(r), |_| true),
                Err(e) => refused(e),
            }
        }
        "TransactWriteItems ConditionCheck" => {
            let action = with_values(
                json!({"TableName": "Tbl", "Key": key, "ConditionExpression": expr}),
                expr,
            );
            match request(json!({"TransactItems": [{"ConditionCheck": action}]})) {
                Ok(r) => outcome(db.transact_write_items(r), |_| true),
                Err(e) => refused(e),
            }
        }
        "TransactWriteItems Put" => {
            let action = with_values(
                json!({"TableName": "Tbl", "Item": item, "ConditionExpression": expr}),
                expr,
            );
            match request(json!({"TransactItems": [{"Put": action}]})) {
                Ok(r) => outcome(db.transact_write_items(r), |_| true),
                Err(e) => refused(e),
            }
        }
        "TransactWriteItems Update" => {
            let mut action = with_values(
                json!({
                    "TableName": "Tbl",
                    "Key": key,
                    "UpdateExpression": "SET a = :one",
                    "ConditionExpression": expr
                }),
                expr,
            );
            action["ExpressionAttributeValues"][":one"] = json!({"N": "1"});
            match request(json!({"TransactItems": [{"Update": action}]})) {
                Ok(r) => outcome(db.transact_write_items(r), |_| true),
                Err(e) => refused(e),
            }
        }
        "TransactWriteItems Delete" => {
            // Guarded as the DeleteItem route is.
            let guarded = format!("{expr} AND attribute_not_exists(pk)");
            let action = with_values(
                json!({"TableName": "Tbl", "Key": key, "ConditionExpression": guarded}),
                expr,
            );
            match request(json!({"TransactItems": [{"Delete": action}]})) {
                Ok(r) => outcome(db.transact_write_items(r), |_| true),
                Err(e) => refused(e),
            }
        }
        other => panic!("no such route: {other}"),
    }
}

/// A condition of `operators` operators in each shape that nests: a run of
/// NOTs, NOTs each in parentheses, a chain of ANDs, and ANDs and ORs each
/// nested in the right-hand side of the one before. With each is whether it
/// holds for an item whose `a` equals `:v` and not `:w`.
///
/// A comparison counts one, as do NOT, AND and OR.
fn conditions_of(operators: usize) -> Vec<(&'static str, String, bool)> {
    let nots = operators - 1;
    // One comparison and one joining operator per level, and one comparison
    // more: an even count has no shape made only of those, so a NOT is put in
    // front of the last comparison.
    let pairs = (operators - 1) / 2;
    let last = if operators.is_multiple_of(2) {
        "NOT a = :w"
    } else {
        "a = :v"
    };
    vec![
        (
            "a run of NOTs",
            format!("{}a = :v", "NOT ".repeat(nots)),
            nots.is_multiple_of(2),
        ),
        (
            "NOTs in parentheses",
            format!("{}a = :v{}", "NOT (".repeat(nots), ")".repeat(nots)),
            nots.is_multiple_of(2),
        ),
        (
            "a chain of ANDs",
            format!("{}{last}", "a = :v AND ".repeat(pairs)),
            true,
        ),
        (
            "ANDs nested to the right",
            format!(
                "{}{last}{}",
                "(a = :v AND ".repeat(pairs),
                ")".repeat(pairs)
            ),
            true,
        ),
        (
            "ORs nested to the right",
            format!("{}{last}{}", "(a = :w OR ".repeat(pairs), ")".repeat(pairs)),
            true,
        ),
    ]
}

/// 300 operators is the most DynamoDB documents for an expression, and the
/// most each route here takes. That an expression of exactly 300 runs is from
/// the documentation, not a capture: the capture (eu-west-2, 2026-11-29) is
/// of a Scan filter of 150 comparisons joined by AND, which is 299, running,
/// and of one clause more, 301, being refused.
#[test]
fn a_condition_of_300_operators_runs_however_it_nests() {
    let checked = on_a_small_stack(|| {
        let db = db();
        let mut checked = 0;
        for route in CONDITION_ROUTES {
            for (shape, expr, holds) in conditions_of(MAX_OPERATORS) {
                assert!(expr.len() <= 4096, "{shape} is {} bytes", expr.len());
                // A delete is guarded by a condition that never holds, which
                // costs it two more operators than this test is about.
                if DELETE_ROUTES.contains(&route) {
                    continue;
                }
                let expected = if holds {
                    Outcome::Held
                } else {
                    Outcome::DidNotHold
                };
                assert_eq!(
                    run_condition(&db, route, &expr),
                    expected,
                    "{route}: {shape}"
                );
                checked += 1;
            }
        }
        // A delete route's guard is an AND and a function, two operators, so
        // 298 here make exactly 300 and 299 make 301.
        for route in DELETE_ROUTES {
            for (shape, expr, _) in conditions_of(MAX_OPERATORS - 2) {
                assert_eq!(
                    run_condition(&db, route, &expr),
                    Outcome::DidNotHold,
                    "{route}: {shape}"
                );
                checked += 1;
            }
            for (shape, expr, _) in conditions_of(MAX_OPERATORS - 1) {
                match run_condition(&db, route, &expr) {
                    Outcome::Refused(message) => assert!(
                        message.ends_with(TOO_MANY_OPERATORS),
                        "{route}: {shape}: {message}"
                    ),
                    other => panic!("{route}: {shape}: {other:?}"),
                }
            }
        }
        checked
    });
    assert_eq!(checked, 9 * 5);
}

/// One operator past the limit is refused with the count, on every route and
/// in every shape, and so is anything longer: the text can hold about a
/// thousand NOTs.
#[test]
fn a_condition_of_more_than_300_operators_is_refused_however_it_nests() {
    let checked = on_a_small_stack(|| {
        let db = db();
        let mut checked = 0;
        for route in CONDITION_ROUTES {
            let mut shapes = conditions_of(MAX_OPERATORS + 1);
            shapes.push((
                "as many NOTs as the text holds",
                format!("{}a = :v", "NOT ".repeat(1022)),
                false,
            ));
            shapes.push((
                "as many NOTs in parentheses as the text holds",
                format!("{}a = :v{}", "NOT(".repeat(817), ")".repeat(817)),
                false,
            ));
            shapes.push((
                "as many ANDs as the text holds",
                format!("{}a=:v", "a=:v AND ".repeat(454)),
                false,
            ));
            for (shape, expr, _) in shapes {
                assert!(expr.len() <= 4096, "{shape} is {} bytes", expr.len());
                if DELETE_ROUTES.contains(&route) && expr.len() > 4060 {
                    // The guard this route adds would take it past 4,096 bytes.
                    continue;
                }
                match run_condition(&db, route, &expr) {
                    Outcome::Refused(message) => assert!(
                        message.ends_with(TOO_MANY_OPERATORS),
                        "{route}: {shape}: {message}"
                    ),
                    other => panic!("{route}: {shape}: {other:?}"),
                }
                checked += 1;
            }
        }
        checked
    });
    assert_eq!(checked, 9 * 8 - 2 * 3);
}

/// Text that opens more than it closes is a syntax error, at its end or at
/// the first `(` the grammar has no place for, however much of it there is,
/// on every route that reads a condition.
#[test]
fn text_that_never_closes_is_a_syntax_error_at_any_length() {
    let checked = on_a_small_stack(|| {
        let db = db();
        let shapes: Vec<(String, &str)> = vec![
            ("(".repeat(4096), "token: \"<EOF>\", near: \"(\""),
            // An operand may not open with `(` unless `size(` follows, so
            // these stop at the first `(` where an operand belongs.
            (
                format!("a = {}", "(".repeat(4092)),
                "token: \"(\", near: \"= ((\"",
            ),
            (
                format!("a IN ({}", "(".repeat(4090)),
                "token: \"(\", near: \"(((\"",
            ),
            (
                format!("attribute_exists({}", "(".repeat(4079)),
                "token: \"<EOF>\", near: \"(\"",
            ),
            (
                format!("contains(a, {}", "(".repeat(4084)),
                "token: \"(\", near: \", ((\"",
            ),
            ("NOT ".repeat(1024), "token: \"<EOF>\", near: \"NOT\""),
            ("(NOT ".repeat(819), "token: \"<EOF>\", near: \"NOT\""),
            (
                "(a = :v AND ".repeat(341),
                "token: \"<EOF>\", near: \"AND\"",
            ),
            (
                format!("{}a = = :v", "NOT ".repeat(1022)),
                "token: \"=\", near: \"= = :v\"",
            ),
        ];
        let mut checked = 0;
        for route in CONDITION_ROUTES {
            for (expr, at) in &shapes {
                assert!(expr.len() <= 4096);
                if DELETE_ROUTES.contains(&route) {
                    // Its guard changes what follows the text.
                    continue;
                }
                match run_condition(&db, route, expr) {
                    Outcome::Refused(message) => assert!(
                        message.contains("Syntax error; ") && message.ends_with(at),
                        "{route}: {} bytes starting {:?}: {message}",
                        expr.len(),
                        &expr[..12]
                    ),
                    other => panic!("{route}: {:?}: {other:?}", &expr[..12]),
                }
                checked += 1;
            }
        }
        checked
    });
    assert_eq!(checked, 7 * 9);
}

fn key_condition_refusal(db: &Database, expr: &str) -> String {
    let body = with_values(
        json!({"TableName": "Tbl", "KeyConditionExpression": expr}),
        expr,
    );
    match request(body) {
        Ok(r) => match db.query(r) {
            Ok(response) => panic!("accepted: {response:?}"),
            Err(err) => err.to_string(),
        },
        Err(e) => e,
    }
}

/// A key condition takes one comparison for each key attribute, so there is
/// nothing deep for it to accept: one pair of parentheses round a clause or
/// round the whole runs, and anything nested further is refused in the words
/// a condition would be.
#[test]
fn a_key_condition_nested_at_any_depth_is_answered() {
    on_a_small_stack(|| {
        let db = db();
        let body = json!({
            "TableName": "Tbl",
            "KeyConditionExpression": "((pk = :p))",
            "ExpressionAttributeValues": {":p": {"S": "p"}}
        });
        assert_eq!(
            db.query(request(body).unwrap()).unwrap_err().to_string(),
            "Invalid KeyConditionExpression: The expression has redundant parentheses;"
        );
        let body = json!({
            "TableName": "Tbl",
            "KeyConditionExpression": "(pk = :p)",
            "ExpressionAttributeValues": {":p": {"S": "p"}}
        });
        assert_eq!(db.query(request(body).unwrap()).unwrap().count, 1);

        for (expr, message) in [
            (
                "(".repeat(4096),
                "Invalid KeyConditionExpression: Syntax error; token: \"<EOF>\", near: \"(\"",
            ),
            // A key condition's operand doesn't stand in parentheses, so
            // the first one is where the text stops being read.
            (
                format!("pk = {}", "(".repeat(4091)),
                "Invalid KeyConditionExpression: Syntax error; token: \"(\", near: \"= ((\"",
            ),
            (
                "NOT ".repeat(1024),
                "Invalid KeyConditionExpression: Syntax error; token: \"<EOF>\", near: \"NOT\"",
            ),
            (
                format!("{}pk = :v", "NOT ".repeat(1022)),
                "Invalid KeyConditionExpression: Invalid operator used in KeyConditionExpression",
            ),
            (
                format!("{}pk = :v{}", "NOT(".repeat(817), ")".repeat(817)),
                "Invalid KeyConditionExpression: Invalid operator used in KeyConditionExpression",
            ),
            // The first thing in the text that a key condition may not hold
            // is the one named.
            (
                format!("{}size(pk) = :v", "NOT ".repeat(1020)),
                "Invalid KeyConditionExpression: Invalid operator used in KeyConditionExpression",
            ),
            (
                format!("size(pk) = :v AND {}pk = :v", "NOT ".repeat(1017)),
                "Invalid KeyConditionExpression: KeyConditionExpressions cannot contain nested operations",
            ),
        ] {
            assert!(expr.len() <= 4096);
            assert_eq!(
                key_condition_refusal(&db, &expr),
                message,
                "{:?}",
                &expr[..12]
            );
        }
    });
}

/// SearchVectors reads its condition with the same grammar and the same
/// limits, before it looks for the table.
#[test]
fn a_search_condition_nested_at_any_depth_is_answered() {
    on_a_small_stack(|| {
        let db = db();
        let refusal = |expr: String| {
            let body = with_values(
                json!({
                    "TableName": "Tbl",
                    "IndexName": "vix",
                    "SearchVector": [{"N": "1"}],
                    "TopK": 1,
                    "SearchConditionExpression": expr
                }),
                &expr,
            );
            match request(body) {
                Ok(r) => match db.search_vectors(r) {
                    Ok(response) => panic!("accepted: {response:?}"),
                    Err(err) => err.to_string(),
                },
                Err(e) => e,
            }
        };
        assert!(
            refusal("(".repeat(4096)).ends_with("Syntax error; token: \"<EOF>\", near: \"(\""),
            "{}",
            refusal("(".repeat(4096))
        );
        assert!(
            refusal("NOT ".repeat(1024)).ends_with("Syntax error; token: \"<EOF>\", near: \"NOT\""),
            "{}",
            refusal("NOT ".repeat(1024))
        );
        for (shape, expr, _) in conditions_of(MAX_OPERATORS + 1) {
            let message = refusal(expr);
            assert!(message.ends_with(TOO_MANY_OPERATORS), "{shape}: {message}");
        }
        // Within the limit the condition is read, and the request goes on to
        // find that the table has no such index.
        for (shape, expr, _) in conditions_of(MAX_OPERATORS) {
            let message = refusal(expr);
            assert!(
                !message.contains("too many operators") && !message.contains("Syntax error"),
                "{shape}: {message}"
            );
        }
    });
}

/// Run an UpdateItem that sets `x` and say what `x` came to.
fn set_x(db: &Database, update: &str) -> Result<Value, String> {
    let mut body = json!({
        "TableName": "Tbl",
        "Key": {"pk": {"S": "p"}},
        "UpdateExpression": update,
        "ReturnValues": "ALL_NEW"
    });
    let mut used = serde_json::Map::new();
    for (name, value) in [
        (":v", json!({"N": "1"})),
        (":l", json!({"L": [{"N": "9"}]})),
    ] {
        if update.contains(name) {
            used.insert(name.to_string(), value);
        }
    }
    if !used.is_empty() {
        body["ExpressionAttributeValues"] = Value::Object(used);
    }
    let response = db
        .update_item(request(body)?)
        .map_err(|err| err.to_string())?;
    let attributes = serde_json::to_value(response.attributes).unwrap();
    Ok(attributes["x"].clone())
}

/// A SET value nested `levels` deep in each way the UpdateExpression grammar
/// lets it nest, with what it comes to for an item whose `a` is 1 and whose
/// `l` is `[0]`, given `:v` of 1 and `:l` of `[9]`.
///
/// Three ways of nesting are refused before any depth is counted, each as
/// DynamoDB refuses it (captured eu-west-2, 2026-11-29): parentheses holding
/// nothing but another pair, a sum in parentheses with more added to it, and
/// a `list_append` as the first operand of another.
fn set_values_nested(levels: usize) -> Vec<(&'static str, String, Value)> {
    let nines: Vec<Value> = std::iter::repeat_n(json!({"N": "9"}), levels)
        .chain(std::iter::once(json!({"N": "0"})))
        .collect();
    vec![
        (
            "parentheses around a sum",
            format!("SET x = {}:v{}", "(a + ".repeat(levels), ")".repeat(levels)),
            json!({"N": (levels + 1).to_string()}),
        ),
        (
            "a sum nested on the right",
            format!("SET x = {}a{}", "a + (".repeat(levels), ")".repeat(levels)),
            json!({"N": (levels + 1).to_string()}),
        ),
        (
            "list_append in its second operand",
            format!(
                "SET x = {}l{}",
                "list_append(:l, ".repeat(levels),
                ")".repeat(levels)
            ),
            json!({"L": nines}),
        ),
    ]
}

/// The nesting limit on a SET value is Dynoxide's own, as is its message:
/// neither was captured from DynamoDB. It is set at 300 because DynamoDB
/// documents 300 operators and functions as the most an expression may hold.
#[test]
fn a_set_value_nests_300_levels_and_no_further() {
    on_a_small_stack(|| {
        let db = db();
        for (shape, update, expected) in set_values_nested(MAX_SET_NESTING) {
            assert!(update.len() <= 4096 || shape.starts_with("list_append"));
            if update.len() > 4096 {
                continue;
            }
            assert_eq!(set_x(&db, &update), Ok(expected), "{shape}");
        }
        for (shape, update, _) in set_values_nested(MAX_SET_NESTING + 1) {
            if update.len() > 4096 {
                continue;
            }
            let message = set_x(&db, &update).unwrap_err();
            assert!(message.ends_with(NESTED_TOO_DEEPLY), "{shape}: {message}");
        }
        // As deep as 4,096 bytes of parentheses go.
        let update = format!("SET x = {}:v{}", "(a + ".repeat(681), ")".repeat(681));
        assert_eq!(update.len(), 4096);
        let message = set_x(&db, &update).unwrap_err();
        assert!(message.ends_with(NESTED_TOO_DEEPLY), "{message}");
    });
}

/// The three ways of nesting the grammar refuses are refused at any depth, in
/// their own words, the nesting limit's included.
#[test]
fn a_set_value_the_grammar_refuses_is_refused_at_any_depth() {
    on_a_small_stack(|| {
        let db = db();
        for levels in [2, MAX_SET_NESTING, MAX_SET_NESTING + 1] {
            let cases = [
                (
                    format!("SET x = {}:v{}", "(".repeat(levels), ")".repeat(levels)),
                    "Invalid UpdateExpression: The expression has redundant parentheses;",
                ),
                (
                    format!("SET x = {}a{}", "(".repeat(levels), " + :v)".repeat(levels)),
                    "Invalid UpdateExpression: Syntax error; token: \"+\"",
                ),
                (
                    format!(
                        "SET x = {}l{}",
                        "list_append(".repeat(levels),
                        ", :l)".repeat(levels)
                    ),
                    "Invalid UpdateExpression: The function is not allowed to be used this way \
                     in an expression; function: list_append",
                ),
            ];
            for (update, refusal) in cases {
                if update.len() > 4096 {
                    continue;
                }
                let message = set_x(&db, &update).unwrap_err();
                assert!(message.contains(refusal), "{levels}: {message}");
            }
        }
    });
}

/// Function calls can't reach the nesting limit: 4,096 bytes hold fewer than
/// 300 of them, one inside another. The deepest that fit run.
#[test]
fn function_calls_nested_as_deep_as_the_text_allows_run() {
    on_a_small_stack(|| {
        let db = db();
        // `list_append(:l, ` and `)` are 17 bytes a level.
        let (_, update, expected) = set_values_nested(240).remove(2);
        assert!(update.len() <= 4096 && update.len() > 4096 - 17);
        assert_eq!(set_x(&db, &update), Ok(expected));

        // `if_not_exists(a, ` and `)` are 18 bytes a level. `a` exists, so
        // the outermost call answers.
        let update = format!(
            "SET x = {}:v{}",
            "if_not_exists(a, ".repeat(227),
            ")".repeat(227)
        );
        assert!(update.len() <= 4096 && update.len() > 4096 - 18);
        assert_eq!(set_x(&db, &update), Ok(json!({"N": "1"})));

        // `gone` does not, so every call falls through to the last.
        let update = format!(
            "SET x = {}:v{}",
            "if_not_exists(gone, ".repeat(194),
            ")".repeat(194)
        );
        assert!(update.len() <= 4096 && update.len() > 4096 - 21);
        assert_eq!(set_x(&db, &update), Ok(json!({"N": "1"})));
    });
}

/// A syntax error anywhere in an UpdateExpression is reported ahead of the
/// nesting limit, which is applied once the whole expression has been read,
/// and text that never closes is a syntax error at its end.
#[test]
fn a_syntax_error_in_an_update_comes_ahead_of_the_nesting_limit() {
    on_a_small_stack(|| {
        let db = db();
        let update = format!(
            "SET x = {}:v{} REMOVE 5",
            "(".repeat(2000),
            ")".repeat(2000)
        );
        let message = set_x(&db, &update).unwrap_err();
        assert!(
            message.ends_with(
                "Invalid UpdateExpression: Syntax error; token: \"5\", near: \"REMOVE 5\""
            ),
            "{message}"
        );
        for update in [
            format!("SET x = {}", "(".repeat(4088)),
            format!("SET x = {}", "list_append(".repeat(340)),
            format!("SET x = {}", "a + (".repeat(817)),
        ] {
            assert!(update.len() <= 4096);
            let message = set_x(&db, &update).unwrap_err();
            assert!(
                message.contains("Invalid UpdateExpression: Syntax error; token: \"<EOF>\""),
                "{message}"
            );
        }
        let message =
            set_x(&db, &format!("SET x = {}", "if_not_exists(a, ".repeat(240))).unwrap_err();
        assert!(
            message.contains("Invalid UpdateExpression: Syntax error; token: \"<EOF>\""),
            "{message}"
        );
    });
}

/// A TransactWriteItems Update reads its UpdateExpression the same way.
#[test]
fn a_transaction_update_holds_a_set_value_to_the_same_nesting() {
    on_a_small_stack(|| {
        let db = db();
        let run = |levels: usize| {
            let update = format!("SET x = {}:v{}", "(a + ".repeat(levels), ")".repeat(levels));
            let body = json!({"TransactItems": [{"Update": {
                "TableName": "Tbl",
                "Key": {"pk": {"S": "p"}},
                "UpdateExpression": update,
                "ExpressionAttributeValues": {":v": {"N": "1"}}
            }}]});
            match request(body) {
                Ok(r) => db
                    .transact_write_items(r)
                    .map(|_| ())
                    .map_err(|e| e.to_string()),
                Err(e) => Err(e),
            }
        };
        assert_eq!(run(MAX_SET_NESTING), Ok(()));
        let message = run(MAX_SET_NESTING + 1).unwrap_err();
        assert!(message.ends_with(NESTED_TOO_DEEPLY), "{message}");
    });
}
