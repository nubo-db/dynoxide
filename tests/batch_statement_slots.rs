//! What a BatchExecuteStatement member that fails puts in its slot, and which
//! failures leave the rest of the batch to run.
//!
//! - A SELECT refused for overlapping key conditions fails in its own slot. It
//!   does not count as naming an item, so a sibling naming the same key runs.
//! - An UPDATE that fails on the value it finds stored, an operand of the wrong
//!   type or a path through a value that is not a document, names its table in
//!   the slot beside the error.
//!
//! Run on DynamoDB in eu-west-2, 2026-11-29.

use dynoxide::Database;
use dynoxide::actions::batch_execute_statement::BatchExecuteStatementRequest;
use dynoxide::actions::create_table::CreateTableRequest;
use dynoxide::actions::get_item::GetItemRequest;
use dynoxide::actions::put_item::PutItemRequest;
use serde_json::{Value, json};

const OVERLAPPING: &str =
    "Overlapping conditions with range keys are not supported in where clause";
const OPERAND_TYPE: &str = "An operand in the update expression has an incorrect data type";
const INVALID_PATH: &str =
    "The document path provided in the update expression is invalid for update";

fn create(db: &Database, table: Value) {
    db.create_table(serde_json::from_value::<CreateTableRequest>(table).unwrap())
        .unwrap();
}

fn put(db: &Database, table: &str, item: Value) {
    db.put_item(
        serde_json::from_value::<PutItemRequest>(json!({"TableName": table, "Item": item}))
            .unwrap(),
    )
    .unwrap();
}

/// The batch's answer as DynamoDB's JSON: its slots, or the error that refused
/// the whole request.
fn batch(db: &Database, statements: Value) -> Result<Value, String> {
    let request: BatchExecuteStatementRequest =
        serde_json::from_value(json!({"Statements": statements})).unwrap();
    db.batch_execute_statement(request)
        .map(|response| serde_json::to_value(response).unwrap()["Responses"].clone())
        .map_err(|e| e.to_string())
}

/// `Pairs`, keyed on `pk` and `sk`, holding two items in partition `p`.
fn pairs() -> Database {
    let db = Database::memory().unwrap();
    create(
        &db,
        json!({
            "TableName": "Pairs",
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"}
            ],
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"}
            ],
            "BillingMode": "PAY_PER_REQUEST"
        }),
    );
    for sk in ["1", "2"] {
        put(
            &db,
            "Pairs",
            json!({"pk": {"S": "p"}, "sk": {"S": sk}, "hue": {"S": "red"}}),
        );
    }
    db
}

/// `Things`, keyed on `pk`, holding a string, a document and a counter.
fn things() -> Database {
    let db = Database::memory().unwrap();
    create(
        &db,
        json!({
            "TableName": "Things",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST"
        }),
    );
    put(
        &db,
        "Things",
        json!({"pk": {"S": "str"}, "s": {"S": "text"}}),
    );
    put(
        &db,
        "Things",
        json!({"pk": {"S": "doc"}, "m": {"M": {"x": {"N": "1"}}}}),
    );
    put(&db, "Things", json!({"pk": {"S": "ctr"}, "n": {"N": "0"}}));
    db
}

fn thing(db: &Database, pk: &str) -> Value {
    let request: GetItemRequest =
        serde_json::from_value(json!({"TableName": "Things", "Key": {"pk": {"S": pk}}})).unwrap();
    serde_json::to_value(db.get_item(request).unwrap().item.unwrap()).unwrap()
}

#[test]
fn a_select_refused_for_overlapping_keys_fails_alone_beside_a_sibling_on_the_same_key() {
    let db = pairs();
    let slots = batch(
        &db,
        json!([
            {"Statement": r#"SELECT * FROM "Pairs" WHERE pk = 'p' AND hue = 'red' OR pk = 'p' AND sk = '2'"#},
            {"Statement": r#"SELECT * FROM "Pairs" WHERE pk = 'p' AND sk = '2'"#}
        ]),
    )
    .unwrap();
    assert_eq!(
        slots,
        json!([
            {"Error": {"Code": "ValidationError", "Message": OVERLAPPING}},
            {
                "Item": {"pk": {"S": "p"}, "sk": {"S": "2"}, "hue": {"S": "red"}},
                "TableName": "Pairs"
            }
        ])
    );
}

#[test]
fn two_selects_of_one_item_are_still_duplicates() {
    let db = pairs();
    let select = json!({"Statement": r#"SELECT * FROM "Pairs" WHERE pk = 'p' AND sk = '2'"#});
    assert_eq!(
        batch(&db, json!([select.clone(), select])).unwrap_err(),
        "Provided list of item keys contains duplicates"
    );
}

#[test]
fn an_update_that_fails_on_the_stored_value_names_its_table_beside_the_error() {
    let db = things();
    let counter = json!({
        "Statement": r#"UPDATE "Things" SET n = n + 1 WHERE pk = ?"#,
        "Parameters": [{"S": "ctr"}]
    });

    let slots = batch(
        &db,
        json!([
            {
                "Statement": r#"UPDATE "Things" SET s = s + 1 WHERE pk = ?"#,
                "Parameters": [{"S": "str"}]
            },
            counter.clone()
        ]),
    )
    .unwrap();
    assert_eq!(
        slots,
        json!([
            {
                "Error": {"Code": "ValidationError", "Message": OPERAND_TYPE},
                "TableName": "Things"
            },
            {"TableName": "Things"}
        ])
    );

    let slots = batch(
        &db,
        json!([
            {
                "Statement": r#"UPDATE "Things" SET m.x.y = 1 WHERE pk = ?"#,
                "Parameters": [{"S": "doc"}]
            },
            counter
        ]),
    )
    .unwrap();
    assert_eq!(
        slots,
        json!([
            {
                "Error": {"Code": "ValidationError", "Message": INVALID_PATH},
                "TableName": "Things"
            },
            {"TableName": "Things"}
        ])
    );

    assert_eq!(
        thing(&db, "str"),
        json!({"pk": {"S": "str"}, "s": {"S": "text"}})
    );
    assert_eq!(
        thing(&db, "doc"),
        json!({"pk": {"S": "doc"}, "m": {"M": {"x": {"N": "1"}}}})
    );
    assert_eq!(
        thing(&db, "ctr"),
        json!({"pk": {"S": "ctr"}, "n": {"N": "2"}})
    );
}

/// What a member refused for the statement itself puts in its slot is left as
/// it was: the error and no table name. Neither case here was run again.
#[test]
fn a_member_refused_before_it_runs_names_no_table() {
    let db = things();
    let slots = batch(
        &db,
        json!([
            {"Statement": r#"UPDATE "Things" SET n = 1 WHERE pk = 'ctr' RETURNING ALL NEW"#},
            {"Statement": r#"UPDATE "Things" SET n = 'abc' + 1 WHERE pk = 'ctr'"#}
        ]),
    )
    .unwrap();
    for slot in slots.as_array().unwrap() {
        assert_eq!(slot["Error"]["Code"], "ValidationError", "{slot}");
        assert!(slot.get("TableName").is_none(), "{slot}");
    }
    assert_eq!(
        thing(&db, "ctr"),
        json!({"pk": {"S": "ctr"}, "n": {"N": "0"}})
    );
}
