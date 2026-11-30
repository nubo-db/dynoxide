//! What a BatchExecuteStatement member that fails puts in its slot, and which
//! failures leave the rest of the batch to run.
//!
//! - A SELECT refused for overlapping key conditions fails in its own slot. It
//!   does not count as naming an item, so a sibling naming the same key runs.
//! - An UPDATE that fails on the value it finds stored, an operand of the wrong
//!   type or a path through a value that is not a document, names its table in
//!   the slot beside the error.
//!
//! Run on DynamoDB in eu-west-2, 2026-11-29. Each test says whether its batch
//! was run there as written, or extends one that was and was not run itself.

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
    put(
        &db,
        "Things",
        json!({"pk": {"S": "set"}, "ss": {"SS": ["a"]}}),
    );
    db
}

fn thing(db: &Database, pk: &str) -> Value {
    let request: GetItemRequest =
        serde_json::from_value(json!({"TableName": "Things", "Key": {"pk": {"S": pk}}})).unwrap();
    serde_json::to_value(db.get_item(request).unwrap().item.unwrap()).unwrap()
}

/// Run as written: the overlapping SELECT first, the plain one second.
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

/// Not run on DynamoDB: the same two members the other way round. The
/// refused SELECT is taken to fail alone wherever it stands.
#[test]
fn a_select_refused_for_overlapping_keys_fails_alone_after_its_sibling_too() {
    let db = pairs();
    let slots = batch(
        &db,
        json!([
            {"Statement": r#"SELECT * FROM "Pairs" WHERE pk = 'p' AND sk = '2'"#},
            {"Statement": r#"SELECT * FROM "Pairs" WHERE pk = 'p' AND hue = 'red' OR pk = 'p' AND sk = '2'"#}
        ]),
    )
    .unwrap();
    assert_eq!(
        slots,
        json!([
            {
                "Item": {"pk": {"S": "p"}, "sk": {"S": "2"}, "hue": {"S": "red"}},
                "TableName": "Pairs"
            },
            {"Error": {"Code": "ValidationError", "Message": OVERLAPPING}}
        ])
    );
}

/// Not run on DynamoDB: two SELECTs each refused for overlapping conditions
/// on one key. The batch that was run held one. Two are answered as they
/// always were, as duplicates, with or without a sibling that would run.
#[test]
fn two_refused_selects_naming_one_key_are_still_duplicates() {
    let db = pairs();
    let overlapping = json!({"Statement": r#"SELECT * FROM "Pairs" WHERE pk = 'p' AND hue = 'red' OR pk = 'p' AND sk = '2'"#});
    let plain = json!({"Statement": r#"SELECT * FROM "Pairs" WHERE pk = 'p' AND sk = '2'"#});
    assert_eq!(
        batch(&db, json!([overlapping.clone(), overlapping.clone()])).unwrap_err(),
        "Provided list of item keys contains duplicates"
    );
    assert_eq!(
        batch(&db, json!([overlapping.clone(), overlapping, plain])).unwrap_err(),
        "Provided list of item keys contains duplicates"
    );
}

/// As it always was, and not run again.
#[test]
fn two_selects_of_one_item_are_still_duplicates() {
    let db = pairs();
    let select = json!({"Statement": r#"SELECT * FROM "Pairs" WHERE pk = 'p' AND sk = '2'"#});
    assert_eq!(
        batch(&db, json!([select.clone(), select])).unwrap_err(),
        "Provided list of item keys contains duplicates"
    );
}

/// Run as written: `SET s = s + 1` on a stored string, and `SET m.x.y = 1`
/// through a stored number, each beside the counter.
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

/// Not run on DynamoDB: other UPDATEs that fail on the item they find. The
/// two that were run failed for a stored value of the wrong type for the
/// operation, and for a path the stored item can't hold. These fail for the
/// same two reasons, and are taken to name their table as those did.
#[test]
fn other_updates_that_fail_on_the_stored_value_name_their_table_too() {
    let db = things();
    for (statement, message) in [
        // A stored value of the wrong type for the operation.
        (
            r#"UPDATE "Things" SET h = list_append(n, [1]) WHERE pk = 'ctr'"#,
            OPERAND_TYPE,
        ),
        (
            r#"UPDATE "Things" SET ss = set_add(ss, <<1>>) WHERE pk = 'set'"#,
            OPERAND_TYPE,
        ),
        (
            r#"UPDATE "Things" SET h = if_not_exists(q, s) + 1 WHERE pk = 'str'"#,
            OPERAND_TYPE,
        ),
        (
            r#"UPDATE "Things" SET s = s + 1 WHERE pk = 'str' RETURNING ALL NEW *"#,
            OPERAND_TYPE,
        ),
        // A path the stored item can't hold.
        (
            r#"UPDATE "Things" SET nope.x = 1 WHERE pk = 'ctr'"#,
            INVALID_PATH,
        ),
        (
            r#"UPDATE "Things" REMOVE nope.x WHERE pk = 'ctr'"#,
            INVALID_PATH,
        ),
        (
            r#"UPDATE "Things" SET s[0] = 1 WHERE pk = 'str'"#,
            INVALID_PATH,
        ),
        (
            r#"UPDATE "Things" REMOVE s[0] WHERE pk = 'str'"#,
            INVALID_PATH,
        ),
        (
            r#"UPDATE "Things" REMOVE n.x WHERE pk = 'ctr'"#,
            INVALID_PATH,
        ),
    ] {
        assert_eq!(
            batch(&db, json!([{"Statement": statement}])).unwrap(),
            json!([{
                "Error": {"Code": "ValidationError", "Message": message},
                "TableName": "Things"
            }]),
            "{statement}"
        );
    }
}

/// Not run on DynamoDB, and left as they were: an UPDATE that fails for
/// another reason once it has its item names no table. That is decided by
/// why it failed, not by what the error says.
#[test]
fn an_update_that_fails_for_another_reason_names_no_table() {
    let db = things();
    for statement in [
        // An attribute the item doesn't have.
        r#"UPDATE "Things" SET h = nope + 1 WHERE pk = 'ctr'"#,
        // A result too large to store.
        r#"UPDATE "Things" SET n = n + 99999999999999999999999999999999999999 + 99999999999999999999999999999999999999 WHERE pk = 'ctr'"#,
        // Two paths that overlap.
        r#"UPDATE "Things" SET h = 1, h.x = 2 WHERE pk = 'ctr'"#,
    ] {
        let slots = batch(&db, json!([{"Statement": statement}])).unwrap();
        assert_eq!(slots[0]["Error"]["Code"], "ValidationError", "{statement}");
        assert!(slots[0].get("TableName").is_none(), "{statement}: {slots}");
    }
    assert_eq!(
        thing(&db, "ctr"),
        json!({"pk": {"S": "ctr"}, "n": {"N": "0"}})
    );
}

/// Not run on DynamoDB: what a batch is charged when a member is refused for
/// how its statement is written, with a keyword as an attribute name, a
/// table name in single quotes or two paths under one name. Such a member
/// attempted nothing, so it adds nothing to the charge of the member that
/// ran, and it writes nothing.
#[test]
fn a_member_refused_for_how_it_is_written_is_charged_nothing() {
    let db = things();
    let charged = |statements: Value| {
        let request: BatchExecuteStatementRequest = serde_json::from_value(
            json!({"Statements": statements, "ReturnConsumedCapacity": "TOTAL"}),
        )
        .unwrap();
        let response = serde_json::to_value(db.batch_execute_statement(request).unwrap()).unwrap();
        let errors: Vec<Value> = response["Responses"]
            .as_array()
            .unwrap()
            .iter()
            .map(|slot| slot["Error"]["Message"].clone())
            .collect();
        (response["ConsumedCapacity"].clone(), errors)
    };
    let not_well_formed = "Statement wasn't well formed, can't be processed: ";
    for (refused, message) in [
        (
            r#"INSERT INTO "Things" VALUE {'pk': 'kw', size: 'x'}"#,
            format!("{not_well_formed}Unexpected keyword"),
        ),
        (
            r#"INSERT INTO 'Things' VALUE {'pk': 'sq'}"#,
            format!("{not_well_formed}Expected identifier for simple path"),
        ),
    ] {
        let (capacity, errors) = charged(json!([
            {"Statement": r#"UPDATE "Things" SET n = n + 1 WHERE pk = 'ctr'"#},
            {"Statement": refused}
        ]));
        assert_eq!(errors, vec![Value::Null, json!(message)], "{refused}");
        assert_eq!(
            capacity,
            json!([{"TableName": "Things", "CapacityUnits": 1.0}]),
            "{refused}"
        );
    }
    let (capacity, errors) = charged(json!([
        {"Statement": r#"SELECT * FROM "Things" WHERE pk = 'ctr'"#},
        {"Statement": r#"SELECT m.x, x FROM "Things" WHERE pk = 'doc'"#}
    ]));
    assert_eq!(
        errors,
        vec![
            Value::Null,
            json!("Duplicate identifiers in select clause: x")
        ]
    );
    assert_eq!(
        capacity,
        json!([{"TableName": "Things", "CapacityUnits": 0.5}])
    );
    let scan: dynoxide::actions::scan::ScanRequest =
        serde_json::from_value(json!({"TableName": "Things"})).unwrap();
    assert_eq!(db.scan(scan).unwrap().count, 4, "a refused member wrote");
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
