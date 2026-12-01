//! What a key of `ExpressionAttributeNames` or `ExpressionAttributeValues`
//! must look like: its `#` or `:`, then one or more letters, digits or
//! underscores, in at most 255 bytes.
//!
//! Captured on DynamoDB in eu-west-2, 2026-11-29: name keys that are only a
//! prefix, hold a `-` or run to 256 bytes on GetItem, the same of value keys
//! on Scan, and keys without a prefix on GetItem, PutItem, UpdateItem and
//! DeleteItem. Each was a key its expression didn't use, in a request whose
//! expression had a fault of its own, and the key was the fault reported.
//! PutItem, UpdateItem and DeleteItem answer in the request-validation
//! envelope. `refused()` holds those cases and nothing else.
//!
//! The tests after it go past the captures and say so: more than one bad key
//! in a request, a bad key beside a fault in a value, and the six operations
//! that make the check. A key the expression does use, `#a.b`, `#a b`, `##a`
//! and `#a#`, and the length counted in bytes for a key outside ASCII are
//! also inferred and are not tested here.
//!
//! Each case is sent over HTTP and through the typed API, since the two read
//! the values map separately.

#![cfg(feature = "http-server")]

use dynoxide::Database;
use serde_json::{Value, json};

const ENVELOPE: &str = "1 validation error detected: ";

fn request<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

/// Table `Tbl` keyed on `pk`, holding one item.
fn db() -> Database {
    let db = Database::memory().unwrap();
    db.create_table(request(json!({
        "TableName": "Tbl",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST"
    })))
    .unwrap();
    db.put_item(request(json!({
        "TableName": "Tbl",
        "Item": {"pk": {"S": "k1"}, "foo": {"S": "a"}, "bar": {"S": "b"}}
    })))
    .unwrap();
    db
}

fn names_syntax(key: &str) -> String {
    format!(r#"ExpressionAttributeNames contains invalid key: Syntax error; key: "{key}""#)
}

fn values_syntax(key: &str) -> String {
    format!(r#"ExpressionAttributeValues contains invalid key: Syntax error; key: "{key}""#)
}

fn too_long(map: &str, size: usize) -> String {
    format!(
        "{map} contains invalid key: The expression attribute map contains a key that is too \
         long; size of key: {size}"
    )
}

fn get(projection: &str, names: Value) -> (&'static str, Value) {
    (
        "GetItem",
        json!({
            "TableName": "Tbl", "Key": {"pk": {"S": "k1"}},
            "ProjectionExpression": projection, "ExpressionAttributeNames": names
        }),
    )
}

fn scan(filter: &str, values: Value) -> (&'static str, Value) {
    (
        "Scan",
        json!({
            "TableName": "Tbl", "FilterExpression": filter,
            "ExpressionAttributeValues": values
        }),
    )
}

/// The requests DynamoDB refuses, with the message it gives each.
fn refused() -> Vec<((&'static str, Value), String)> {
    let long_name = format!("#{}", "a".repeat(255));
    let long_bad_name = format!("#{}-x", "a".repeat(255));
    let long_value = format!(":{}", "a".repeat(255));
    let new_item = json!({"pk": {"S": "new"}});
    let key = json!({"pk": {"S": "k1"}});
    vec![
        (get("#", json!({"#": "foo"})), names_syntax("#")),
        (get("#a", json!({"#a-b": "foo"})), names_syntax("#a-b")),
        (
            get("#a", json!({long_name.as_str(): "foo"})),
            too_long("ExpressionAttributeNames", 256),
        ),
        (
            get("#a", json!({long_bad_name.as_str(): "foo"})),
            too_long("ExpressionAttributeNames", 258),
        ),
        (get("foo", json!({"nohash": "foo"})), names_syntax("nohash")),
        (
            scan("foo = :", json!({":": {"S": "x"}})),
            values_syntax(":"),
        ),
        (
            scan("foo = :v", json!({":a-b": {"S": "x"}})),
            values_syntax(":a-b"),
        ),
        (
            scan("foo = :v", json!({long_value.as_str(): {"S": "x"}})),
            too_long("ExpressionAttributeValues", 256),
        ),
        (
            (
                "PutItem",
                json!({
                    "TableName": "Tbl", "Item": new_item,
                    "ConditionExpression": "attribute_not_exists(pk)",
                    "ExpressionAttributeNames": {"bad": "pk"}
                }),
            ),
            format!("{ENVELOPE}{}", names_syntax("bad")),
        ),
        (
            (
                "UpdateItem",
                json!({
                    "TableName": "Tbl", "Key": key, "UpdateExpression": "SET foo = :val",
                    "ExpressionAttributeNames": {"missing_hash": "foo"},
                    "ExpressionAttributeValues": {":val": {"S": "new"}}
                }),
            ),
            format!("{ENVELOPE}{}", names_syntax("missing_hash")),
        ),
        (
            (
                "DeleteItem",
                json!({
                    "TableName": "Tbl", "Key": key,
                    "ConditionExpression": "attribute_exists(foo)",
                    "ExpressionAttributeNames": {"nope": "foo"}
                }),
            ),
            format!("{ENVELOPE}{}", names_syntax("nope")),
        ),
        (
            (
                "PutItem",
                json!({
                    "TableName": "Tbl", "Item": new_item,
                    "ConditionExpression": "attribute_not_exists(pk)",
                    "ExpressionAttributeValues": {"nocolon": {"S": "x"}}
                }),
            ),
            format!("{ENVELOPE}{}", values_syntax("nocolon")),
        ),
        (
            (
                "UpdateItem",
                json!({
                    "TableName": "Tbl", "Key": key, "UpdateExpression": "SET foo = :val",
                    "ExpressionAttributeValues": {"val": {"S": "new"}}
                }),
            ),
            format!("{ENVELOPE}{}", values_syntax("val")),
        ),
        (
            (
                "DeleteItem",
                json!({
                    "TableName": "Tbl", "Key": key, "ConditionExpression": "foo = :v",
                    "ExpressionAttributeValues": {"nocolon": {"S": "a"}}
                }),
            ),
            format!("{ENVELOPE}{}", values_syntax("nocolon")),
        ),
    ]
}

/// Requests with nothing wrong with their keys: an underscore and a digit,
/// and a key of exactly 255 bytes.
fn accepted() -> Vec<(&'static str, Value)> {
    let longest_name = format!("#{}", "a".repeat(254));
    let longest_value = format!(":{}", "a".repeat(254));
    vec![
        get("#a_1", json!({"#a_1": "foo"})),
        scan("foo = :v_1", json!({":v_1": {"S": "a"}})),
        get(&longest_name, json!({longest_name.as_str(): "foo"})),
        scan(
            &format!("foo = {longest_value}"),
            json!({longest_value.as_str(): {"S": "a"}}),
        ),
    ]
}

/// What the typed API answers: the response as JSON, or the error's message.
fn typed(db: &Database, operation: &str, body: Value) -> Result<Value, String> {
    fn settle<T: serde::Serialize>(
        result: Result<T, dynoxide::DynoxideError>,
    ) -> Result<Value, String> {
        match result {
            Ok(response) => Ok(serde_json::to_value(response).unwrap()),
            Err(err) => {
                assert_eq!(
                    err.error_type(),
                    "com.amazon.coral.validate#ValidationException",
                    "{err:?}"
                );
                Err(err.to_string())
            }
        }
    }
    match operation {
        "GetItem" => settle(db.get_item(request(body))),
        "Scan" => settle(db.scan(request(body))),
        "Query" => settle(db.query(request(body))),
        "PutItem" => settle(db.put_item(request(body))),
        "UpdateItem" => settle(db.update_item(request(body))),
        "DeleteItem" => settle(db.delete_item(request(body))),
        other => panic!("no typed call for {other}"),
    }
}

fn assert_table_untouched(db: &Database) {
    let all = db.scan(request(json!({"TableName": "Tbl"}))).unwrap();
    assert_eq!(
        serde_json::to_value(all.items.unwrap()).unwrap(),
        json!([{"pk": {"S": "k1"}, "foo": {"S": "a"}, "bar": {"S": "b"}}])
    );
}

#[test]
fn a_malformed_or_overlong_placeholder_key_is_refused_by_the_typed_api() {
    let db = db();
    let cases = refused();
    assert_eq!(cases.len(), 14);
    for ((operation, body), want) in cases {
        assert_eq!(
            typed(&db, operation, body.clone()),
            Err(want),
            "{operation} {body}"
        );
    }
    assert_table_untouched(&db);
}

#[test]
fn a_well_formed_placeholder_key_is_accepted_by_the_typed_api() {
    let db = db();
    for (operation, body) in accepted() {
        let response = typed(&db, operation, body.clone())
            .unwrap_or_else(|message| panic!("{operation} {body}: {message}"));
        match operation {
            "GetItem" => assert_eq!(response["Item"], json!({"foo": {"S": "a"}})),
            _ => assert_eq!(response["Count"], 1),
        }
    }
}

/// The six operations that check their keys, each with an expression that
/// uses none of the keys it is sent with.
const CHECKING: [&str; 6] = [
    "GetItem",
    "PutItem",
    "UpdateItem",
    "DeleteItem",
    "Scan",
    "Query",
];

fn with_maps(operation: &str, names: Option<&Value>, values: Option<&Value>) -> Value {
    let key = json!({"pk": {"S": "k1"}});
    let mut values = values.cloned();
    let mut body = match operation {
        "GetItem" => json!({"TableName": "Tbl", "Key": key, "ProjectionExpression": "foo"}),
        "PutItem" => json!({
            "TableName": "Tbl", "Item": {"pk": {"S": "new"}},
            "ConditionExpression": "attribute_not_exists(pk)"
        }),
        "UpdateItem" => json!({
            "TableName": "Tbl", "Key": key, "UpdateExpression": "SET written = foo",
            "ConditionExpression": "attribute_exists(foo)"
        }),
        "DeleteItem" => json!({
            "TableName": "Tbl", "Key": key, "ConditionExpression": "attribute_exists(foo)"
        }),
        "Scan" => json!({"TableName": "Tbl", "FilterExpression": "attribute_exists(foo)"}),
        "Query" => {
            values.get_or_insert_with(|| json!({}))[":partition"] = json!({"S": "k1"});
            json!({
                "TableName": "Tbl", "KeyConditionExpression": "pk = :partition",
                "FilterExpression": "attribute_exists(foo)"
            })
        }
        other => panic!("no such operation: {other}"),
    };
    if let Some(names) = names {
        body["ExpressionAttributeNames"] = names.clone();
    }
    if let Some(values) = values {
        body["ExpressionAttributeValues"] = values;
    }
    body
}

/// `message` as `operation` words it: the three writes answer in the
/// request-validation envelope.
fn worded(operation: &str, message: &str) -> String {
    match operation {
        "PutItem" | "UpdateItem" | "DeleteItem" => format!("{ENVELOPE}{message}"),
        _ => message.to_string(),
    }
}

/// How often a request with more than one bad key is sent. A map's keys come
/// out in an order that changes from one request to the next, so naming
/// whichever came first would give two bad keys' answers about evenly, and
/// the same one 40 times running about once in 2^39 runs.
const REPEATS: usize = 40;

/// Sets of name keys with more than one at fault, and the fault reported:
/// the first bad key in byte order, by its length before its spelling.
fn several_bad_name_keys() -> Vec<(Value, String)> {
    let long_first = format!("#{}", "a".repeat(255));
    let long_last = format!("#{}", "z".repeat(255));
    vec![
        (json!({"#c-d": "x", "#a-b": "y"}), names_syntax("#a-b")),
        (
            json!({"#d-1": "w", "#b-1": "x", "#a-1": "y", "#c-1": "z"}),
            names_syntax("#a-1"),
        ),
        (
            json!({long_first.as_str(): "x", "#b-c": "y"}),
            too_long("ExpressionAttributeNames", 256),
        ),
        (
            json!({"#a-b": "x", long_last.as_str(): "y"}),
            names_syntax("#a-b"),
        ),
        // A key with no prefix was refused before the rest was, and still is
        // ahead of a key that breaks a newer rule, wherever it sorts.
        (json!({"zz": "x", "#a-b": "y"}), names_syntax("zz")),
        (json!({"zz": "x", "aa": "y"}), names_syntax("aa")),
    ]
}

fn several_bad_value_keys() -> Vec<(Value, String)> {
    let text = |s: &str| json!({"S": s});
    let long_first = format!(":{}", "a".repeat(255));
    let long_last = format!(":{}", "z".repeat(255));
    vec![
        (
            json!({":c-d": text("x"), ":a-b": text("y")}),
            values_syntax(":a-b"),
        ),
        (
            json!({":d-1": text("w"), ":b-1": text("x"), ":a-1": text("y"), ":c-1": text("z")}),
            values_syntax(":a-1"),
        ),
        (
            json!({long_first.as_str(): text("x"), ":b-c": text("y")}),
            too_long("ExpressionAttributeValues", 256),
        ),
        (
            json!({":a-b": text("x"), long_last.as_str(): text("y")}),
            values_syntax(":a-b"),
        ),
        (
            json!({"zz": text("x"), ":a-b": text("y")}),
            values_syntax("zz"),
        ),
        (
            json!({"zz": text("x"), "aa": text("y")}),
            values_syntax("aa"),
        ),
    ]
}

/// Which key DynamoDB names when more than one is at fault was not captured.
/// Dynoxide named whichever its map gave it first, so the same request got
/// different answers. It now takes the keys in byte order.
#[test]
fn the_same_bad_key_is_named_every_time_a_request_has_several() {
    let db = db();
    let mut sent = 0;
    for operation in CHECKING {
        for (names, message) in several_bad_name_keys() {
            let body = with_maps(operation, Some(&names), None);
            for _ in 0..REPEATS {
                assert_eq!(
                    typed(&db, operation, body.clone()),
                    Err(worded(operation, &message)),
                    "{operation} {names}"
                );
                sent += 1;
            }
        }
        // GetItem takes no values.
        if operation == "GetItem" {
            continue;
        }
        for (values, message) in several_bad_value_keys() {
            let body = with_maps(operation, None, Some(&values));
            for _ in 0..REPEATS {
                assert_eq!(
                    typed(&db, operation, body.clone()),
                    Err(worded(operation, &message)),
                    "{operation} {values}"
                );
                sent += 1;
            }
        }
    }
    assert_eq!(sent, (6 * 6 + 5 * 6) * REPEATS);
    assert_table_untouched(&db);
}

/// Not captured either: a key that breaks one of the newer rules beside
/// another fault in the same maps. The other fault was reported before those
/// rules existed and still is, on every operation alike. Sent over HTTP, since
/// the typed API can't hold some of these values.
#[tokio::test]
async fn a_fault_in_a_value_is_reported_ahead_of_a_key_that_breaks_a_newer_rule() {
    let url = start_server().await;
    let null_false = "One or more parameter values were invalid: Null attribute value types must \
                      have the value of true";
    let empty_set = "ExpressionAttributeValues contains invalid value: One or more parameter \
                     values were invalid: An string set  may not be empty for key :e";
    // UpdateItem words an empty set without the map or the key (captured in
    // eu-west-2 and us-west-2, 2026-11-29, for a value its expression uses).
    let update_empty_set = "One or more parameter values were invalid: An string set  may not \
                            be empty";
    let cases = [
        (
            None,
            json!({":a-b": {"S": "x"}, ":n": {"NULL": false}}),
            null_false.to_string(),
        ),
        (
            None,
            json!({":a-b": {"NULL": false}}),
            null_false.to_string(),
        ),
        (
            None,
            json!({":z-b": {"S": "x"}, ":e": {"SS": []}}),
            empty_set.to_string(),
        ),
        (
            Some(json!({"#a-b": "x"})),
            json!({":n": {"NULL": false}}),
            null_false.to_string(),
        ),
        // A value key with no prefix, beside a name key that has one.
        (
            Some(json!({"#a-b": "x"})),
            json!({"zz": {"S": "y"}}),
            values_syntax("zz"),
        ),
    ];
    let mut sent = 0;
    for operation in ["PutItem", "UpdateItem", "DeleteItem", "Scan", "Query"] {
        for (names, values, message) in &cases {
            let body = with_maps(operation, names.as_ref(), Some(values));
            let message = if operation == "UpdateItem" && message == empty_set {
                update_empty_set
            } else {
                message.as_str()
            };
            for _ in 0..REPEATS {
                let (status, answer) = send(&url, operation, &body).await;
                assert_eq!(status, 400, "{operation} {body}: {answer}");
                assert_eq!(
                    answer["message"],
                    worded(operation, message),
                    "{operation} {body}"
                );
                sent += 1;
            }
        }
    }
    assert_eq!(sent, 5 * 5 * REPEATS);
    let (_, all) = send(&url, "Scan", &json!({"TableName": "Tbl"})).await;
    assert_eq!(all["Count"], 1);
}

async fn start_server() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let db = db();
    tokio::spawn(async move {
        dynoxide::server::serve_on(listener, db).await;
    });
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    url
}

/// The status and body an operation answers with.
async fn send(url: &str, operation: &str, body: &Value) -> (u16, Value) {
    let resp = reqwest::Client::new()
        .post(url)
        .header("x-amz-target", format!("DynamoDB_20120810.{operation}"))
        .header("content-type", "application/x-amz-json-1.0")
        .header(
            "authorization",
            "AWS4-HMAC-SHA256 Credential=fakekey/20260101/us-east-1/dynamodb/aws4_request, \
             SignedHeaders=host;x-amz-date;x-amz-target, Signature=fakesig",
        )
        .header("x-amz-date", "20260101T000000Z")
        .body(body.to_string())
        .send()
        .await
        .unwrap();
    let status = resp.status().as_u16();
    (status, resp.json().await.unwrap())
}

#[tokio::test]
async fn a_malformed_or_overlong_placeholder_key_is_refused_over_http() {
    let url = start_server().await;
    for ((operation, body), want) in refused() {
        let (status, answer) = send(&url, operation, &body).await;
        assert_eq!(status, 400, "{operation} {body}: {answer}");
        assert_eq!(
            answer["__type"], "com.amazon.coral.validate#ValidationException",
            "{operation} {body}"
        );
        assert_eq!(answer["message"], want, "{operation} {body}");
    }
    let (_, all) = send(&url, "Scan", &json!({"TableName": "Tbl"})).await;
    assert_eq!(
        all["Items"],
        json!([{"pk": {"S": "k1"}, "foo": {"S": "a"}, "bar": {"S": "b"}}])
    );
}

#[tokio::test]
async fn the_same_bad_key_is_named_every_time_over_http() {
    let url = start_server().await;
    let mut sent = 0;
    for operation in CHECKING {
        let names = several_bad_name_keys()
            .into_iter()
            .map(|(names, message)| (with_maps(operation, Some(&names), None), message));
        let values = several_bad_value_keys()
            .into_iter()
            .filter(|_| operation != "GetItem")
            .map(|(values, message)| (with_maps(operation, None, Some(&values)), message));
        for (body, message) in names.chain(values) {
            for _ in 0..REPEATS {
                let (status, answer) = send(&url, operation, &body).await;
                assert_eq!(status, 400, "{operation} {body}: {answer}");
                assert_eq!(
                    answer["message"],
                    worded(operation, &message),
                    "{operation} {body}"
                );
                sent += 1;
            }
        }
    }
    assert_eq!(sent, (6 * 6 + 5 * 6) * REPEATS);
}

#[tokio::test]
async fn a_well_formed_placeholder_key_is_accepted_over_http() {
    let url = start_server().await;
    for (operation, body) in accepted() {
        let (status, answer) = send(&url, operation, &body).await;
        assert_eq!(status, 200, "{operation} {body}: {answer}");
        match operation {
            "GetItem" => assert_eq!(answer["Item"], json!({"foo": {"S": "a"}})),
            _ => assert_eq!(answer["Count"], 1),
        }
    }
}

/// Not captured: a key too long for the newer rule that also makes its
/// expression longer than 4,096 bytes. That expression was refused for its
/// size before the rule existed and still is, so a long key the expression
/// uses, or any other key in the same request, is not looked at for its
/// length there. A key the older checks refuse (here one with no `:`) keeps
/// their syntax error.
fn oversized_through_a_long_key() -> Vec<(&'static str, Value, String)> {
    let size = |expression: &str| {
        format!("Invalid {expression}: Expression size has exceeded the maximum allowed size;")
    };
    // A key that brings `fixed` up to 4,097 bytes.
    let key = |prefix: char, fixed: &str| format!("{prefix}{}", "k".repeat(4096 - fixed.len()));
    let value = key(':', "x = ");
    let condition = format!("x = {value}");
    let name = key('#', "");
    let partition = key(':', "pk = ");
    let unused = format!(":{}", "u".repeat(299));
    let padded = format!("x = :x{}", " ".repeat(4091));
    assert_eq!(condition.len(), 4097);
    assert_eq!(padded.len(), 4097);
    vec![
        (
            "GetItem",
            json!({
                "TableName": "Tbl", "Key": {"pk": {"S": "k1"}},
                "ProjectionExpression": name, "ExpressionAttributeNames": {&name: "foo"}
            }),
            size("ProjectionExpression"),
        ),
        (
            "Scan",
            json!({
                "TableName": "Tbl", "FilterExpression": condition,
                "ExpressionAttributeValues": {&value: {"S": "a"}}
            }),
            size("FilterExpression"),
        ),
        (
            "Query",
            json!({
                "TableName": "Tbl", "KeyConditionExpression": format!("pk = {partition}"),
                "ExpressionAttributeValues": {&partition: {"S": "k1"}}
            }),
            size("KeyConditionExpression"),
        ),
        (
            "PutItem",
            json!({
                "TableName": "Tbl", "Item": {"pk": {"S": "new"}},
                "ConditionExpression": condition,
                "ExpressionAttributeValues": {&value: {"S": "a"}}
            }),
            format!("{ENVELOPE}{}", size("ConditionExpression")),
        ),
        (
            "DeleteItem",
            json!({
                "TableName": "Tbl", "Key": {"pk": {"S": "k1"}},
                "ConditionExpression": condition,
                "ExpressionAttributeValues": {&value: {"S": "a"}}
            }),
            format!("{ENVELOPE}{}", size("ConditionExpression")),
        ),
        (
            "UpdateItem",
            json!({
                "TableName": "Tbl", "Key": {"pk": {"S": "k1"}},
                "UpdateExpression": "SET written = :w", "ConditionExpression": condition,
                "ExpressionAttributeValues": {&value: {"S": "a"}, ":w": {"S": "w"}}
            }),
            format!("{ENVELOPE}{}", size("ConditionExpression")),
        ),
        // A long key the expression doesn't use, beside the long expression.
        (
            "Scan",
            json!({
                "TableName": "Tbl", "FilterExpression": padded,
                "ExpressionAttributeValues": {":x": {"S": "a"}, &unused: {"S": "u"}}
            }),
            size("FilterExpression"),
        ),
        // A long key with no `:` keeps the older syntax error.
        (
            "Scan",
            json!({
                "TableName": "Tbl", "FilterExpression": padded,
                "ExpressionAttributeValues": {":x": {"S": "a"}, &unused[1..]: {"S": "u"}}
            }),
            values_syntax(&unused[1..]),
        ),
    ]
}

#[test]
fn an_expression_a_long_key_makes_too_long_is_refused_for_its_size_by_the_typed_api() {
    let db = db();
    for (operation, body, want) in oversized_through_a_long_key() {
        assert_eq!(
            typed(&db, operation, body.clone()),
            Err(want),
            "{operation}"
        );
    }
    assert_table_untouched(&db);
}

#[tokio::test]
async fn an_expression_a_long_key_makes_too_long_is_refused_for_its_size_over_http() {
    let url = start_server().await;
    for (operation, body, want) in oversized_through_a_long_key() {
        let (status, answer) = send(&url, operation, &body).await;
        assert_eq!(status, 400, "{operation}: {answer}");
        assert_eq!(answer["message"], want, "{operation}");
    }
    let (_, all) = send(&url, "Scan", &json!({"TableName": "Tbl"})).await;
    assert_eq!(all["Count"], 1);
}
