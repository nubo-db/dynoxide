//! A request built in Rust whose `ReturnValues`, `ReturnItemCollectionMetrics`
//! or `ReturnValuesOnConditionCheckFailure` is outside its enum is refused as
//! the same request sent over HTTP is, in the same words and the same order
//! beside the request's other faults, by every operation that takes the
//! member. The PartiQL operations and SearchVectors are checked for
//! `ReturnConsumedCapacity` here too.
//!
//! The request decoder refuses these values as it reads a body, so a typed
//! request, which is built already, has to be checked again in the operation.
//! Each case builds a valid typed request and then sets the faulty members,
//! since the decoder would refuse them.

#![cfg(feature = "http-server")]

use dynoxide::Database;
use dynoxide::actions::*;
use serde_json::{Value, json};

fn request<T: serde::de::DeserializeOwned>(value: &Value) -> T {
    serde_json::from_value(value.clone()).unwrap()
}

fn setup() -> Database {
    let db = Database::memory().unwrap();
    db.create_table(request(&json!({
        "TableName": "Tbl",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST"
    })))
    .unwrap();
    db.put_item(request(
        &json!({"TableName": "Tbl", "Item": {"pk": {"S": "a"}}}),
    ))
    .unwrap();
    db
}

async fn start() -> String {
    let db = setup();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        dynoxide::server::serve_on(listener, db).await;
    });
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    format!("http://{addr}")
}

async fn over_http(url: &str, operation: &str, body: &Value) -> (u16, Value) {
    let resp = reqwest::Client::new()
        .post(url)
        .header("x-amz-target", format!("DynamoDB_20120810.{operation}"))
        .header("content-type", "application/x-amz-json-1.0")
        .header(
            "authorization",
            "AWS4-HMAC-SHA256 Credential=fakekey/20260101/us-east-1/dynamodb/aws4_request, SignedHeaders=host;x-amz-date;x-amz-target, Signature=fakesig",
        )
        .header("x-amz-date", "20260101T000000Z")
        .body(body.to_string())
        .send()
        .await
        .unwrap();
    let status = resp.status().as_u16();
    let text = resp.text().await.unwrap();
    (status, serde_json::from_str(&text).unwrap_or(Value::Null))
}

/// Set the member at a JSON pointer, making the last step if it is missing.
fn set(body: &mut Value, pointer: &str, value: &str) {
    let (parent, key) = pointer.rsplit_once('/').unwrap();
    let parent = body.pointer_mut(parent).unwrap();
    match parent {
        Value::Object(map) => {
            map.insert(key.to_string(), value.into());
        }
        other => panic!("no object at {pointer}: {other}"),
    }
}

type Typed = Box<dyn Fn(&Database) -> Option<String>>;

/// One request with faulty members: the body to send over HTTP, and the same
/// request built in Rust.
struct Case {
    name: String,
    operation: &'static str,
    wire: Value,
    typed: Typed,
    /// Whether the request is refused. Only UpdateItem's `ALL_NEW` is served.
    refused: bool,
}

/// The typed half of a case: build `$ty` from the valid `$body`, apply `$edit`
/// to it as `$r`, and call `$method`.
macro_rules! typed {
    ($body:expr, $ty:ty, $method:ident, |$r:ident| $edit:block) => {{
        let body: Value = $body.clone();
        Box::new(move |db: &Database| {
            #[allow(unused_mut)]
            let mut $r: $ty = request(&body);
            $edit
            db.$method($r).err().map(|e| e.to_string())
        }) as Typed
    }};
}

const RV: &str = "EVERYTHING";
const RICM: &str = "ALL";
const RVOCCF: &str = "ALL_NEW";
const RCC: &str = "TOTALS";

fn put() -> Value {
    json!({"TableName": "Tbl", "Item": {"pk": {"S": "b"}}})
}
fn put_expected() -> Value {
    json!({"TableName": "Tbl", "Item": {"pk": {"S": "b"}}, "Expected": {"pk": {"Exists": false}}})
}
fn update() -> Value {
    json!({
        "TableName": "Tbl", "Key": {"pk": {"S": "a"}},
        "UpdateExpression": "SET n = :v",
        "ExpressionAttributeValues": {":v": {"N": "1"}}
    })
}
fn delete() -> Value {
    json!({"TableName": "Tbl", "Key": {"pk": {"S": "a"}}})
}
fn delete_expected() -> Value {
    json!({"TableName": "Tbl", "Key": {"pk": {"S": "a"}}, "Expected": {"n": {"Exists": false}}})
}

/// The single-item writes, each with one faulty member, every faulty member
/// together, and every faulty member beside a bad table name.
fn single_item_cases() -> Vec<Case> {
    let mut cases = Vec::new();
    macro_rules! single {
        ($op:literal, $label:literal, $body:expr, $ty:ty, $method:ident) => {{
            let base: Value = $body;
            // (label, wire members, typed members: rv, ricm, rvoccf, rcc, name)
            let variants: [(&str, Vec<(&str, &str)>, [Option<&str>; 5]); 7] = [
                (
                    "lower-case ReturnValues",
                    vec![("/ReturnValues", "all_old")],
                    [Some("all_old"), None, None, None, None],
                ),
                (
                    "ReturnValues",
                    vec![("/ReturnValues", RV)],
                    [Some(RV), None, None, None, None],
                ),
                (
                    "ReturnItemCollectionMetrics",
                    vec![("/ReturnItemCollectionMetrics", RICM)],
                    [None, Some(RICM), None, None, None],
                ),
                (
                    "ReturnValuesOnConditionCheckFailure",
                    vec![("/ReturnValuesOnConditionCheckFailure", RVOCCF)],
                    [None, None, Some(RVOCCF), None, None],
                ),
                (
                    "ReturnValues ALL_NEW",
                    vec![("/ReturnValues", "ALL_NEW")],
                    [Some("ALL_NEW"), None, None, None, None],
                ),
                (
                    "all four",
                    vec![
                        ("/ReturnValues", RV),
                        ("/ReturnItemCollectionMetrics", RICM),
                        ("/ReturnValuesOnConditionCheckFailure", RVOCCF),
                        ("/ReturnConsumedCapacity", RCC),
                    ],
                    [Some(RV), Some(RICM), Some(RVOCCF), Some(RCC), None],
                ),
                (
                    "all four and a bad table name",
                    vec![
                        ("/ReturnValues", RV),
                        ("/ReturnItemCollectionMetrics", RICM),
                        ("/ReturnValuesOnConditionCheckFailure", RVOCCF),
                        ("/ReturnConsumedCapacity", RCC),
                        ("/TableName", "a!"),
                    ],
                    [Some(RV), Some(RICM), Some(RVOCCF), Some(RCC), Some("a!")],
                ),
            ];
            for (label, wire_members, [rv, ricm, rvoccf, rcc, name]) in variants {
                let mut wire = base.clone();
                for (pointer, value) in &wire_members {
                    set(&mut wire, pointer, value);
                }
                let (rv, ricm, rvoccf, rcc, name) = (
                    rv.map(str::to_owned),
                    ricm.map(str::to_owned),
                    rvoccf.map(str::to_owned),
                    rcc.map(str::to_owned),
                    name.map(str::to_owned),
                );
                cases.push(Case {
                    name: format!("{} ({}): {label}", $op, $label),
                    operation: $op,
                    refused: !($op == "UpdateItem" && label == "ReturnValues ALL_NEW"),
                    wire,
                    typed: typed!(base, $ty, $method, |r| {
                        r.return_values = rv.clone();
                        r.return_item_collection_metrics = ricm.clone();
                        r.return_values_on_condition_check_failure = rvoccf.clone();
                        r.return_consumed_capacity = rcc.clone();
                        if let Some(name) = &name {
                            r.table_name = name.clone();
                        }
                    }),
                });
            }
        }};
    }
    single!(
        "PutItem",
        "newer layer",
        put(),
        put_item::PutItemRequest,
        put_item
    );
    single!(
        "PutItem",
        "Expected",
        put_expected(),
        put_item::PutItemRequest,
        put_item
    );
    single!(
        "UpdateItem",
        "newer layer",
        update(),
        update_item::UpdateItemRequest,
        update_item
    );
    single!(
        "DeleteItem",
        "newer layer",
        delete(),
        delete_item::DeleteItemRequest,
        delete_item
    );
    single!(
        "DeleteItem",
        "Expected",
        delete_expected(),
        delete_item::DeleteItemRequest,
        delete_item
    );
    cases
}

/// The batch, transaction and PartiQL operations, one faulty member at a time
/// and together.
fn other_cases() -> Vec<Case> {
    let mut cases = Vec::new();
    let mut add = |name: &str,
                   operation: &'static str,
                   base: Value,
                   wire_members: &[(&str, &str)],
                   typed: Typed| {
        let mut wire = base;
        for (pointer, value) in wire_members {
            set(&mut wire, pointer, value);
        }
        cases.push(Case {
            name: format!("{operation}: {name}"),
            operation,
            wire,
            typed,
            refused: true,
        });
    };

    let batch = json!({"RequestItems": {"Tbl": [{"PutRequest": {"Item": {"pk": {"S": "c"}}}}]}});
    add(
        "ReturnItemCollectionMetrics",
        "BatchWriteItem",
        batch.clone(),
        &[("/ReturnItemCollectionMetrics", RICM)],
        typed!(
            batch,
            batch_write_item::BatchWriteItemRequest,
            batch_write_item,
            |r| {
                r.return_item_collection_metrics = Some(RICM.into());
            }
        ),
    );
    add(
        "ReturnItemCollectionMetrics and ReturnConsumedCapacity",
        "BatchWriteItem",
        batch.clone(),
        &[
            ("/ReturnItemCollectionMetrics", RICM),
            ("/ReturnConsumedCapacity", RCC),
        ],
        typed!(
            batch,
            batch_write_item::BatchWriteItemRequest,
            batch_write_item,
            |r| {
                r.return_item_collection_metrics = Some(RICM.into());
                r.return_consumed_capacity = Some(RCC.into());
            }
        ),
    );

    let key = json!({"pk": {"S": "a"}});
    let transact = [
        (
            "Put",
            json!({"TableName": "Tbl", "Item": {"pk": {"S": "d"}}}),
        ),
        (
            "Update",
            json!({
                "TableName": "Tbl", "Key": key,
                "UpdateExpression": "SET n = :v",
                "ExpressionAttributeValues": {":v": {"N": "1"}}
            }),
        ),
        ("Delete", json!({"TableName": "Tbl", "Key": key})),
        (
            "ConditionCheck",
            json!({"TableName": "Tbl", "Key": key, "ConditionExpression": "attribute_exists(pk)"}),
        ),
    ];
    for (action, item) in transact {
        let body = json!({"TransactItems": [{action: item}]});
        let pointer = format!("/TransactItems/0/{action}/ReturnValuesOnConditionCheckFailure");
        macro_rules! member {
            ($r:ident) => {
                match action {
                    "Put" => {
                        &mut $r.transact_items[0]
                            .put
                            .as_mut()
                            .unwrap()
                            .return_values_on_condition_check_failure
                    }
                    "Update" => {
                        &mut $r.transact_items[0]
                            .update
                            .as_mut()
                            .unwrap()
                            .return_values_on_condition_check_failure
                    }
                    "Delete" => {
                        &mut $r.transact_items[0]
                            .delete
                            .as_mut()
                            .unwrap()
                            .return_values_on_condition_check_failure
                    }
                    _ => {
                        &mut $r.transact_items[0]
                            .condition_check
                            .as_mut()
                            .unwrap()
                            .return_values_on_condition_check_failure
                    }
                }
            };
        }
        add(
            &format!("{action} ReturnValuesOnConditionCheckFailure"),
            "TransactWriteItems",
            body.clone(),
            &[(pointer.as_str(), RVOCCF)],
            typed!(
                body,
                transact_write_items::TransactWriteItemsRequest,
                transact_write_items,
                |r| {
                    *member!(r) = Some(RVOCCF.into());
                }
            ),
        );
        add(
            &format!("{action} with every faulty member"),
            "TransactWriteItems",
            body.clone(),
            &[
                (pointer.as_str(), RVOCCF),
                ("/ReturnItemCollectionMetrics", RICM),
                ("/ReturnConsumedCapacity", RCC),
            ],
            typed!(
                body,
                transact_write_items::TransactWriteItemsRequest,
                transact_write_items,
                |r| {
                    *member!(r) = Some(RVOCCF.into());
                    r.return_item_collection_metrics = Some(RICM.into());
                    r.return_consumed_capacity = Some(RCC.into());
                }
            ),
        );
    }
    let body =
        json!({"TransactItems": [{"Put": {"TableName": "Tbl", "Item": {"pk": {"S": "d"}}}}]});
    add(
        "ReturnItemCollectionMetrics",
        "TransactWriteItems",
        body.clone(),
        &[("/ReturnItemCollectionMetrics", RICM)],
        typed!(
            body,
            transact_write_items::TransactWriteItemsRequest,
            transact_write_items,
            |r| {
                r.return_item_collection_metrics = Some(RICM.into());
            }
        ),
    );

    let statement = "UPDATE \"Tbl\" SET n = 1 WHERE pk = 'a'";
    let exec = json!({"Statement": statement});
    for (label, members, rvoccf, rcc) in [
        (
            "ReturnValuesOnConditionCheckFailure",
            vec![("/ReturnValuesOnConditionCheckFailure", RVOCCF)],
            Some(RVOCCF),
            None,
        ),
        (
            "ReturnConsumedCapacity",
            vec![("/ReturnConsumedCapacity", RCC)],
            None,
            Some(RCC),
        ),
        (
            "both",
            vec![
                ("/ReturnValuesOnConditionCheckFailure", RVOCCF),
                ("/ReturnConsumedCapacity", RCC),
            ],
            Some(RVOCCF),
            Some(RCC),
        ),
    ] {
        add(
            label,
            "ExecuteStatement",
            exec.clone(),
            &members,
            typed!(
                exec,
                execute_statement::ExecuteStatementRequest,
                execute_statement,
                |r| {
                    r.return_values_on_condition_check_failure = rvoccf.map(Into::into);
                    r.return_consumed_capacity = rcc.map(Into::into);
                }
            ),
        );
    }

    let batch_exec = json!({"Statements": [{"Statement": statement}]});
    for (label, members, rvoccf, rcc) in [
        (
            "ReturnValuesOnConditionCheckFailure",
            vec![("/Statements/0/ReturnValuesOnConditionCheckFailure", RVOCCF)],
            Some(RVOCCF),
            None,
        ),
        (
            "ReturnConsumedCapacity",
            vec![("/ReturnConsumedCapacity", RCC)],
            None,
            Some(RCC),
        ),
        (
            "both",
            vec![
                ("/Statements/0/ReturnValuesOnConditionCheckFailure", RVOCCF),
                ("/ReturnConsumedCapacity", RCC),
            ],
            Some(RVOCCF),
            Some(RCC),
        ),
    ] {
        add(
            label,
            "BatchExecuteStatement",
            batch_exec.clone(),
            &members,
            typed!(
                batch_exec,
                batch_execute_statement::BatchExecuteStatementRequest,
                batch_execute_statement,
                |r| {
                    r.statements[0].return_values_on_condition_check_failure =
                        rvoccf.map(Into::into);
                    r.return_consumed_capacity = rcc.map(Into::into);
                }
            ),
        );
    }

    let exec_tx = json!({"TransactStatements": [{"Statement": statement}]});
    for (label, members, rvoccf, rcc) in [
        (
            "ReturnValuesOnConditionCheckFailure",
            vec![(
                "/TransactStatements/0/ReturnValuesOnConditionCheckFailure",
                RVOCCF,
            )],
            Some(RVOCCF),
            None,
        ),
        (
            "ReturnConsumedCapacity",
            vec![("/ReturnConsumedCapacity", RCC)],
            None,
            Some(RCC),
        ),
        (
            "both",
            vec![
                (
                    "/TransactStatements/0/ReturnValuesOnConditionCheckFailure",
                    RVOCCF,
                ),
                ("/ReturnConsumedCapacity", RCC),
            ],
            Some(RVOCCF),
            Some(RCC),
        ),
    ] {
        add(
            label,
            "ExecuteTransaction",
            exec_tx.clone(),
            &members,
            typed!(
                exec_tx,
                execute_transaction::ExecuteTransactionRequest,
                execute_transaction,
                |r| {
                    r.transact_statements[0].return_values_on_condition_check_failure =
                        rvoccf.map(Into::into);
                    r.return_consumed_capacity = rcc.map(Into::into);
                }
            ),
        );
    }

    // SearchVectors checks the mode before it looks the table up.
    let search =
        json!({"TableName": "Absent", "IndexName": "vix", "SearchVector": [{"N": "1"}], "TopK": 1});
    add(
        "ReturnConsumedCapacity",
        "SearchVectors",
        search.clone(),
        &[("/ReturnConsumedCapacity", RCC)],
        typed!(
            search,
            search_vectors::SearchVectorsRequest,
            search_vectors,
            |r| {
                r.return_consumed_capacity = Some(RCC.into());
            }
        ),
    );
    cases
}

/// Compare every case typed and over HTTP, and list every case that differs.
async fn compare(cases: Vec<Case>, expected: usize) {
    let url = start().await;
    let db = setup();
    assert_eq!(cases.len(), expected);
    let mut differ = Vec::new();
    for case in &cases {
        let (status, wire) = over_http(&url, case.operation, &case.wire).await;
        let typed = (case.typed)(&db);
        let wire = match (status, case.refused) {
            (200, false) => None,
            (400, true) => Some(wire["message"].as_str().unwrap_or_default().to_owned()),
            (other, _) => panic!("{}: {other} over HTTP: {wire}", case.name),
        };
        if typed != wire {
            differ.push(format!(
                "{}\n  typed:     {typed:?}\n  over HTTP: {wire:?}",
                case.name
            ));
        }
    }
    assert!(
        differ.is_empty(),
        "{} of {} differ:\n{}",
        differ.len(),
        cases.len(),
        differ.join("\n")
    );
}

#[tokio::test]
async fn the_single_item_writes_refuse_a_typed_request_as_http_does() {
    compare(single_item_cases(), 35).await;
}

#[tokio::test]
async fn the_batch_transaction_and_partiql_operations_refuse_a_typed_request_as_http_does() {
    compare(other_cases(), 21).await;
}
