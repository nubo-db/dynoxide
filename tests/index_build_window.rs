//! The life of a global secondary index added to a table that already holds
//! items.
//!
//! DynamoDB builds such an index in the background. Its answers while it does,
//! observed in eu-west-2 on 29 November 2026: UpdateTable describes the table
//! as UPDATING and the index as CREATING with nothing backfilled; a Query or
//! Scan of the index is refused as an index the table does not have; a second
//! create of it is a resource in use; a write whose index key is of the wrong
//! type is accepted; and the finished index holds the items whose key is
//! present and of the declared type, and no others.
//!
//! While it builds, DynamoDB also refuses to delete the table (us-west-2, 29
//! November 2026), and a describe sent straight after the request shows the
//! index CREATING (eu-west-2, 29 November 2026).
//!
//! Dynoxide builds the index inside the request. With strict timing on it
//! then holds the index as still being created until the table has been
//! described twice: the first describe shows it CREATING and the second
//! ACTIVE. The window also ends at the eighth other request about the table,
//! which `strict_timing_polling.rs` covers. These tests walk it and what the
//! index holds after it. With strict timing off, which is the default, there
//! is no window, and the last test here pins that.

use dynoxide::Database;
use serde_json::{Value, json};

const TABLE: &str = "Built";
const INDEX: &str = "by-gk";

const ONE_AT_A_TIME: &str = "Subscriber limit exceeded: Only 1 online index can be created or deleted \
     simultaneously per table";

/// A code and message, as `(String, String)`.
type Refusal = (String, String);

fn refusal(e: dynoxide::DynoxideError) -> Refusal {
    let code = e.error_type().rsplit('#').next().unwrap().to_string();
    (code, e.to_string())
}

fn validation(message: &str) -> Refusal {
    ("ValidationException".to_string(), message.to_string())
}

/// An on-demand table keyed on `pk`, holding what the index will and won't
/// take: three whole items, one with only its keys, one whose index key is a
/// number, and one with no index key.
fn seeded() -> Database {
    seeded_in(strict())
}

/// A database with strict timing on. Every window in this file needs it: by
/// default an index is finished inside the request that asks for it.
fn strict() -> Database {
    Database::memory().unwrap().with_strict_timing(true)
}

/// Create a table and describe it the two times it takes to become active
/// with strict timing on, as a table waiter would. With the setting off the
/// describes change nothing.
fn create_table(db: &Database, request: Value) {
    let name = request["TableName"].clone();
    db.create_table(serde_json::from_value(request).unwrap())
        .unwrap();
    for _ in 0..2 {
        db.describe_table(serde_json::from_value(json!({"TableName": name})).unwrap())
            .unwrap();
    }
}

fn seeded_in(db: Database) -> Database {
    create_table(
        &db,
        json!({
            "TableName": TABLE,
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "BillingMode": "PAY_PER_REQUEST"
        }),
    );
    for n in 1..=3 {
        put(
            &db,
            json!({
                "pk": {"S": format!("before-{n}")},
                "gk": {"S": "backfill"},
                "kept": {"S": format!("kept-{n}")},
                "dropped": {"S": format!("dropped-{n}")}
            }),
        )
        .unwrap();
    }
    put(
        &db,
        json!({"pk": {"S": "before-keys-only"}, "gk": {"S": "backfill"}}),
    )
    .unwrap();
    put(
        &db,
        json!({"pk": {"S": "before-wrong-type"}, "gk": {"N": "5"}, "kept": {"S": "kept"}}),
    )
    .unwrap();
    put(
        &db,
        json!({"pk": {"S": "before-no-key"}, "kept": {"S": "kept"}}),
    )
    .unwrap();
    db
}

fn put(db: &Database, item: Value) -> Result<(), Refusal> {
    db.put_item(serde_json::from_value(json!({"TableName": TABLE, "Item": item})).unwrap())
        .map(|_| ())
        .map_err(refusal)
}

fn get(db: &Database, pk: &str) -> Value {
    let response = db
        .get_item(
            serde_json::from_value(json!({"TableName": TABLE, "Key": {"pk": {"S": pk}}})).unwrap(),
        )
        .unwrap();
    serde_json::to_value(response).unwrap()["Item"].clone()
}

fn update_table(db: &Database, request: Value) -> Result<Value, Refusal> {
    db.update_table(serde_json::from_value(request).unwrap())
        .map(|response| serde_json::to_value(response).unwrap()["TableDescription"].clone())
        .map_err(refusal)
}

/// Ask for an index named `index` on the string attribute `attribute`,
/// projecting `kept` beside the keys.
fn create_index_named(db: &Database, index: &str, attribute: &str) -> Result<Value, Refusal> {
    update_table(
        db,
        json!({
            "TableName": TABLE,
            "AttributeDefinitions": [{"AttributeName": attribute, "AttributeType": "S"}],
            "GlobalSecondaryIndexUpdates": [{"Create": {
                "IndexName": index,
                "KeySchema": [{"AttributeName": attribute, "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": ["kept"]}
            }}]
        }),
    )
}

fn create_index(db: &Database) -> Result<Value, Refusal> {
    create_index_named(db, INDEX, "gk")
}

fn delete_index(db: &Database, index: &str) -> Result<Value, Refusal> {
    update_table(
        db,
        json!({
            "TableName": TABLE,
            "GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": index}}]
        }),
    )
}

fn describe(db: &Database) -> Value {
    let response = db
        .describe_table(serde_json::from_value(json!({"TableName": TABLE})).unwrap())
        .unwrap();
    serde_json::to_value(response).unwrap()["Table"].clone()
}

/// Describe the table the two times it takes a new index to become active.
fn finish_the_build(db: &Database) -> Value {
    describe(db);
    describe(db)
}

fn delete_table(db: &Database) -> Result<(), Refusal> {
    db.delete_table(serde_json::from_value(json!({"TableName": TABLE})).unwrap())
        .map(|_| ())
        .map_err(refusal)
}

fn index_of<'a>(table: &'a Value, index: &str) -> &'a Value {
    table["GlobalSecondaryIndexes"]
        .as_array()
        .and_then(|indexes| indexes.iter().find(|i| i["IndexName"] == index))
        .unwrap_or_else(|| panic!("no index {index} in {table}"))
}

/// The table keys of the index entries under one index key, sorted.
fn query_index(db: &Database, gk: &str) -> Result<Vec<String>, Refusal> {
    db.query(
        serde_json::from_value(json!({
            "TableName": TABLE,
            "IndexName": INDEX,
            "KeyConditionExpression": "gk = :gk",
            "ExpressionAttributeValues": {":gk": {"S": gk}}
        }))
        .unwrap(),
    )
    .map(|response| pks(serde_json::to_value(response).unwrap()))
    .map_err(refusal)
}

/// The table keys of every entry in the index, sorted.
fn scan_index(db: &Database) -> Result<Vec<String>, Refusal> {
    db.scan(serde_json::from_value(json!({"TableName": TABLE, "IndexName": INDEX})).unwrap())
        .map(|response| pks(serde_json::to_value(response).unwrap()))
        .map_err(refusal)
}

fn pks(response: Value) -> Vec<String> {
    let mut pks: Vec<String> = response["Items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["pk"]["S"].as_str().unwrap().to_string())
        .collect();
    pks.sort();
    pks
}

fn update_item(db: &Database, pk: &str, expression: &str, values: Value) -> Result<(), Refusal> {
    db.update_item(
        serde_json::from_value(json!({
            "TableName": TABLE,
            "Key": {"pk": {"S": pk}},
            "UpdateExpression": expression,
            "ExpressionAttributeValues": values
        }))
        .unwrap(),
    )
    .map(|_| ())
    .map_err(refusal)
}

const NOT_THERE_TO_READ: &str = "The table does not have the specified index: by-gk";
const KEEPS_A_MISTYPED_KEY: &str =
    "The update expression attempted to update the secondary index key to unsupported type";
const MISTYPED_KEY: &str = "One or more parameter values were invalid: Type mismatch for Index Key gk Expected: S \
     Actual: N IndexName: by-gk";

#[test]
fn the_request_is_answered_with_the_index_creating_and_nothing_backfilled() {
    let db = seeded();
    let announced = create_index(&db).unwrap();

    assert_eq!(announced["TableStatus"], "UPDATING");
    let index = index_of(&announced, INDEX);
    assert_eq!(index["IndexStatus"], "CREATING");
    assert_eq!(index["Backfilling"], false);
    assert_eq!(index["ItemCount"], 0);
    assert_eq!(index["IndexSizeBytes"], 0);
    assert_eq!(
        index["Projection"],
        json!({"ProjectionType": "INCLUDE", "NonKeyAttributes": ["kept"]})
    );
}

#[test]
fn the_first_describe_reports_the_index_creating_and_every_one_after_it_active() {
    let db = seeded();
    create_index(&db).unwrap();

    let table = describe(&db);
    assert_eq!(table["TableStatus"], "UPDATING");
    let index = index_of(&table, INDEX);
    assert_eq!(index["IndexStatus"], "CREATING");
    assert_eq!(index["Backfilling"], false);
    assert_eq!(index["ItemCount"], 0);
    assert_eq!(index["IndexSizeBytes"], 0);

    for _ in 0..3 {
        let table = describe(&db);
        assert_eq!(table["TableStatus"], "ACTIVE");
        let index = index_of(&table, INDEX);
        assert_eq!(index["IndexStatus"], "ACTIVE");
        assert!(
            index.get("Backfilling").is_none(),
            "Backfilling is absent once the index is active: {index}"
        );
        // The four items whose key is a string.
        assert_eq!(index["ItemCount"], 4);
    }
}

#[test]
fn describing_another_table_leaves_the_index_being_created() {
    let db = seeded();
    create_table(
        &db,
        json!({
            "TableName": "Other",
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "BillingMode": "PAY_PER_REQUEST"
        }),
    );
    create_index(&db).unwrap();

    db.describe_table(serde_json::from_value(json!({"TableName": "Other"})).unwrap())
        .unwrap();
    db.list_tables(serde_json::from_value(json!({})).unwrap())
        .unwrap();
    assert_eq!(scan_index(&db), Err(validation(NOT_THERE_TO_READ)));
}

#[test]
fn reads_of_the_index_are_refused_until_the_table_is_described_twice() {
    let db = seeded();
    create_index(&db).unwrap();

    // Asked twice: a refused read is not a describe, so the next describe
    // still sees the index being created.
    for _ in 0..2 {
        assert_eq!(
            query_index(&db, "backfill"),
            Err(validation(NOT_THERE_TO_READ))
        );
        assert_eq!(scan_index(&db), Err(validation(NOT_THERE_TO_READ)));
    }
    // The table itself reads as before.
    assert_eq!(get(&db, "before-1")["gk"], json!({"S": "backfill"}));

    // The first describe sees the index being created and leaves it so.
    describe(&db);
    assert_eq!(
        query_index(&db, "backfill"),
        Err(validation(NOT_THERE_TO_READ))
    );
    assert_eq!(scan_index(&db), Err(validation(NOT_THERE_TO_READ)));

    describe(&db);
    assert_eq!(
        query_index(&db, "backfill").unwrap(),
        ["before-1", "before-2", "before-3", "before-keys-only"]
    );
    assert_eq!(scan_index(&db).unwrap().len(), 4);
}

#[test]
fn a_clone_of_the_database_sees_the_same_window() {
    let db = seeded();
    let other_handle = db.clone();
    create_index(&db).unwrap();

    assert_eq!(
        scan_index(&other_handle),
        Err(validation(NOT_THERE_TO_READ))
    );
    // The two describes count wherever they come from.
    describe(&other_handle);
    assert_eq!(scan_index(&db), Err(validation(NOT_THERE_TO_READ)));
    describe(&db);
    assert_eq!(scan_index(&other_handle).unwrap().len(), 4);
}

#[test]
fn creating_the_same_index_again_is_a_resource_in_use() {
    let db = seeded();
    create_index(&db).unwrap();

    // Two spaces after "created.", as DynamoDB writes it.
    let being_created = Err((
        "ResourceInUseException".to_string(),
        "Attempt to change a resource which is still in use: Index is being created.  \
         Table: Built Index: by-gk"
            .to_string(),
    ));
    assert_eq!(create_index(&db), being_created);
    // Still so once a describe has seen the index being created.
    describe(&db);
    assert_eq!(create_index(&db), being_created);

    // Once the index is active the same request is a duplicate.
    describe(&db);
    assert_eq!(
        create_index(&db),
        Err(validation(
            "Attempting to create an index which already exists"
        ))
    );
}

// DynamoDB's refusal of a second index create was seen on 29 November 2026.
// A delete of another index, and of an index the table does not have, were
// not sent to it: they follow the vector index family, which answers both
// this way.
#[test]
fn another_index_change_is_refused_while_one_is_being_created() {
    let db = seeded();
    create_index_named(&db, "first", "g1").unwrap();
    finish_the_build(&db);
    create_index(&db).unwrap();

    let one_at_a_time = Err((
        "LimitExceededException".to_string(),
        ONE_AT_A_TIME.to_string(),
    ));
    // Asked before the describe that sees the index being created, and after.
    for describes in 0..2 {
        assert_eq!(create_index_named(&db, "third", "g3"), one_at_a_time);
        assert_eq!(delete_index(&db, "first"), one_at_a_time);
        // Refused before the name is looked up, as two changes in one call are.
        assert_eq!(delete_index(&db, "never-there"), one_at_a_time);
        if describes == 0 {
            describe(&db);
        }
    }

    let table = describe(&db);
    assert_eq!(table["GlobalSecondaryIndexes"].as_array().unwrap().len(), 2);

    // With the index active, each is accepted in its turn.
    create_index_named(&db, "third", "g3").unwrap();
    finish_the_build(&db);
    delete_index(&db, "first").unwrap();
    assert_eq!(
        describe(&db)["GlobalSecondaryIndexes"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

// DynamoDB was seen to refuse this delete while the index was in its resource
// allocation phase (29 November 2026). The code and message it gave were not
// recorded, so these are the ones captured for a vector index in the same
// phase (eu-west-2, 23 August 2026): the wording is inferred. DynamoDB accepts
// the delete later in a build; the window here has no later phase.
#[test]
fn deleting_the_index_being_created_is_refused() {
    let db = seeded();
    create_index(&db).unwrap();

    let allocating = Err((
        "ResourceInUseException".to_string(),
        "Attempt to change a resource which is still in use: Index creation is in resource \
         allocation phase. Retry deletion during backfilling phase or when the index is active. \
         Table: Built Index: by-gk"
            .to_string(),
    ));
    assert_eq!(delete_index(&db, INDEX), allocating);
    let table = describe(&db);
    assert_eq!(index_of(&table, INDEX)["IndexStatus"], "CREATING");
    assert_eq!(delete_index(&db, INDEX), allocating);

    // The refused deletes changed nothing: the index goes active with its
    // entries, and can then be deleted.
    let table = describe(&db);
    assert_eq!(index_of(&table, INDEX)["IndexStatus"], "ACTIVE");
    assert_eq!(scan_index(&db).unwrap().len(), 4);
    let answered = delete_index(&db, INDEX).unwrap();
    assert!(answered.get("GlobalSecondaryIndexes").is_none());
}

#[test]
fn an_update_that_changes_no_index_still_describes_the_one_being_created() {
    let db = seeded();
    create_index(&db).unwrap();

    let answered = update_table(
        &db,
        json!({"TableName": TABLE, "DeletionProtectionEnabled": false}),
    )
    .unwrap();
    assert_eq!(answered["TableStatus"], "UPDATING");
    assert_eq!(index_of(&answered, INDEX)["IndexStatus"], "CREATING");
    // An UpdateTable is not a describe: the index is still being created.
    assert_eq!(scan_index(&db), Err(validation(NOT_THERE_TO_READ)));
}

#[test]
fn the_backfill_takes_the_items_whose_key_is_present_and_of_the_declared_type() {
    let db = seeded();
    create_index(&db).unwrap();
    finish_the_build(&db);

    assert_eq!(
        scan_index(&db).unwrap(),
        ["before-1", "before-2", "before-3", "before-keys-only"]
    );
    // Left out of the index, not lost: the table holds the item as written.
    assert_eq!(
        get(&db, "before-wrong-type"),
        json!({"pk": {"S": "before-wrong-type"}, "gk": {"N": "5"}, "kept": {"S": "kept"}})
    );
}

#[test]
fn a_write_during_the_build_is_accepted_whatever_its_index_key_and_indexed_if_it_fits() {
    let db = seeded();
    create_index(&db).unwrap();

    put(
        &db,
        json!({"pk": {"S": "during-wrong-type"}, "gk": {"N": "7"}}),
    )
    .unwrap();
    put(
        &db,
        json!({"pk": {"S": "during-build"}, "gk": {"S": "backfill"}, "kept": {"S": "kept-during"}}),
    )
    .unwrap();
    // An update of an item the backfill passed over is accepted too.
    update_item(
        &db,
        "before-wrong-type",
        "SET touched = :t",
        json!({":t": {"BOOL": true}}),
    )
    .unwrap();
    // And so is one that gives a key of the wrong type to an indexed item.
    update_item(&db, "before-3", "SET gk = :n", json!({":n": {"N": "3"}})).unwrap();
    assert_eq!(
        get(&db, "during-wrong-type"),
        json!({"pk": {"S": "during-wrong-type"}, "gk": {"N": "7"}})
    );

    // The same holds once a describe has seen the index being created.
    describe(&db);
    put(
        &db,
        json!({"pk": {"S": "later-wrong-type"}, "gk": {"N": "8"}}),
    )
    .unwrap();

    describe(&db);
    assert_eq!(
        scan_index(&db).unwrap(),
        ["before-1", "before-2", "before-keys-only", "during-build"]
    );
}

#[test]
fn a_batch_write_during_the_build_is_held_to_the_same_rule() {
    let db = seeded();
    create_index(&db).unwrap();

    db.batch_write_item(
        serde_json::from_value(json!({"RequestItems": {TABLE: [
            {"PutRequest": {"Item": {"pk": {"S": "batch-wrong-type"}, "gk": {"N": "1"}}}},
            {"PutRequest": {"Item": {"pk": {"S": "batch-fits"}, "gk": {"S": "batch"}}}}
        ]}}))
        .unwrap(),
    )
    .unwrap();

    finish_the_build(&db);
    assert_eq!(query_index(&db, "batch").unwrap(), ["batch-fits"]);
    assert!(
        !scan_index(&db)
            .unwrap()
            .contains(&"batch-wrong-type".to_string())
    );
}

#[test]
fn the_active_index_holds_writes_to_its_key_type() {
    let db = seeded();
    create_index(&db).unwrap();
    finish_the_build(&db);

    assert_eq!(
        put(&db, json!({"pk": {"S": "after"}, "gk": {"N": "7"}})),
        Err(validation(MISTYPED_KEY))
    );
    assert_eq!(get(&db, "after"), Value::Null);
}

#[test]
fn an_item_left_out_for_its_key_type_cannot_be_updated_until_the_update_fixes_the_key() {
    let db = seeded();
    create_index(&db).unwrap();
    finish_the_build(&db);

    // The update does not touch gk, but the item it would store still carries
    // a number where the index wants a string.
    assert_eq!(
        update_item(
            &db,
            "before-wrong-type",
            "SET touched = :t",
            json!({":t": {"BOOL": true}})
        ),
        Err(validation(KEEPS_A_MISTYPED_KEY))
    );
    assert!(get(&db, "before-wrong-type").get("touched").is_none());

    update_item(
        &db,
        "before-wrong-type",
        "SET gk = :gk",
        json!({":gk": {"S": "fixed"}}),
    )
    .unwrap();
    assert_eq!(query_index(&db, "fixed").unwrap(), ["before-wrong-type"]);
    // With the key fixed, the item updates like any other.
    update_item(
        &db,
        "before-wrong-type",
        "SET touched = :t",
        json!({":t": {"BOOL": true}}),
    )
    .unwrap();
}

/// What each update route answers to an update of `before-wrong-type` that
/// sets `gk` to the number `n`: UpdateItem, UpdateItem through a name
/// placeholder, the legacy `AttributeUpdates` form, a transacted Update and a
/// PartiQL `UPDATE`, in that order.
fn writes_of_a_number_to_the_key(db: &Database, n: &str) -> [Value; 5] {
    let key = json!({"pk": {"S": "before-wrong-type"}});
    let answer = |result: Result<(), dynoxide::DynoxideError>| match result {
        Ok(()) => json!("accepted"),
        Err(e) => serde_json::from_str(&e.to_json()).unwrap(),
    };
    [
        answer(
            db.update_item(
                serde_json::from_value(json!({
                    "TableName": TABLE,
                    "Key": key,
                    "UpdateExpression": "SET gk = :n",
                    "ExpressionAttributeValues": {":n": {"N": n}}
                }))
                .unwrap(),
            )
            .map(|_| ()),
        ),
        answer(
            db.update_item(
                serde_json::from_value(json!({
                    "TableName": TABLE,
                    "Key": key,
                    "UpdateExpression": "SET touched = :t, #g = :n",
                    "ExpressionAttributeNames": {"#g": "gk"},
                    "ExpressionAttributeValues": {":n": {"N": n}, ":t": {"BOOL": true}}
                }))
                .unwrap(),
            )
            .map(|_| ()),
        ),
        answer(
            db.update_item(
                serde_json::from_value(json!({
                    "TableName": TABLE,
                    "Key": key,
                    "AttributeUpdates": {"gk": {"Action": "PUT", "Value": {"N": n}}}
                }))
                .unwrap(),
            )
            .map(|_| ()),
        ),
        answer(
            db.transact_write_items(
                serde_json::from_value(json!({"TransactItems": [{"Update": {
                    "TableName": TABLE,
                    "Key": key,
                    "UpdateExpression": "SET gk = :n",
                    "ExpressionAttributeValues": {":n": {"N": n}}
                }}]}))
                .unwrap(),
            )
            .map(|_| ()),
        ),
        answer(
            db.execute_statement(
                serde_json::from_value(json!({
                    "Statement":
                        format!("UPDATE \"Built\" SET gk = {n} WHERE pk = 'before-wrong-type'")
                }))
                .unwrap(),
            )
            .map(|_| ()),
        ),
    ]
}

// DynamoDB was asked about an update that leaves the mistyped key alone. One
// that writes the key is a write of a number to a string key whether or not
// the item already holds that number, so it is answered as any such write
// is. Not captured.
#[test]
fn an_update_that_writes_the_mistyped_key_is_answered_as_a_write_of_the_wrong_type() {
    let db = seeded();
    create_index(&db).unwrap();
    finish_the_build(&db);

    let mismatch = json!({
        "__type": "com.amazon.coral.validate#ValidationException",
        "message": MISTYPED_KEY
    });
    let cancelled = json!({
        "__type": "com.amazonaws.dynamodb.v20120810#TransactionCanceledException",
        "Message": "Transaction cancelled, please refer cancellation reasons for specific \
                    reasons [ValidationError]",
        "CancellationReasons": [{"Code": "ValidationError", "Message": MISTYPED_KEY}]
    });
    let as_a_write = [
        mismatch.clone(),
        mismatch.clone(),
        mismatch.clone(),
        cancelled,
        mismatch,
    ];
    // The item holds the number 5 under the key. Writing 5 back is answered
    // as writing 6 is.
    assert_eq!(writes_of_a_number_to_the_key(&db, "6"), as_a_write);
    assert_eq!(writes_of_a_number_to_the_key(&db, "5"), as_a_write);
    assert!(get(&db, "before-wrong-type").get("touched").is_none());
}

#[test]
fn removing_the_mistyped_key_also_frees_the_item() {
    let db = seeded();
    create_index(&db).unwrap();
    finish_the_build(&db);

    db.update_item(
        serde_json::from_value(json!({
            "TableName": TABLE,
            "Key": {"pk": {"S": "before-wrong-type"}},
            "UpdateExpression": "REMOVE gk"
        }))
        .unwrap(),
    )
    .unwrap();
    update_item(
        &db,
        "before-wrong-type",
        "SET touched = :t",
        json!({":t": {"BOOL": true}}),
    )
    .unwrap();
    assert_eq!(scan_index(&db).unwrap().len(), 4);
}

// DynamoDB's answer is captured for UpdateItem. A transacted Update and a
// PartiQL UPDATE store the same item under the same index, so they are held
// to the same rule here; their wording and shape are UpdateItem's, not
// captured ones.
#[test]
fn a_transacted_or_partiql_update_of_a_left_out_item_is_refused_too() {
    let db = seeded();
    create_index(&db).unwrap();
    finish_the_build(&db);

    let transacted = db
        .transact_write_items(
            serde_json::from_value(json!({"TransactItems": [{"Update": {
                "TableName": TABLE,
                "Key": {"pk": {"S": "before-wrong-type"}},
                "UpdateExpression": "SET touched = :t",
                "ExpressionAttributeValues": {":t": {"BOOL": true}}
            }}]}))
            .unwrap(),
        )
        .unwrap_err();
    assert_eq!(
        serde_json::from_str::<Value>(&transacted.to_json()).unwrap(),
        json!({
            "__type": "com.amazonaws.dynamodb.v20120810#TransactionCanceledException",
            "Message": "Transaction cancelled, please refer cancellation reasons for specific \
                        reasons [ValidationError]",
            "CancellationReasons": [{
                "Code": "ValidationError",
                "Message": KEEPS_A_MISTYPED_KEY
            }]
        })
    );

    let statement = db
        .execute_statement(
            serde_json::from_value(json!({
                "Statement": "UPDATE \"Built\" SET touched = true WHERE pk = 'before-wrong-type'"
            }))
            .unwrap(),
        )
        .unwrap_err();
    assert_eq!(refusal(statement), validation(KEEPS_A_MISTYPED_KEY));

    assert!(get(&db, "before-wrong-type").get("touched").is_none());
    assert_eq!(scan_index(&db).unwrap().len(), 4);
}

#[test]
fn deleting_the_table_is_refused_until_the_index_is_active() {
    let db = seeded();
    create_index(&db).unwrap();

    let indexes_are_changing = Err((
        "ResourceInUseException".to_string(),
        "Attempt to change a resource which is still in use: Cannot delete table while \
         indexes are being created, updated, or deleted."
            .to_string(),
    ));
    // Asked twice: a refused delete is not a describe, so the next describe
    // still sees the index being created.
    assert_eq!(delete_table(&db), indexes_are_changing);
    assert_eq!(delete_table(&db), indexes_are_changing);

    // The describe that sees the index being created leaves the table held,
    // and the refused deletes left the table and its index where they were.
    let table = describe(&db);
    assert_eq!(table["TableStatus"], "UPDATING");
    assert_eq!(index_of(&table, INDEX)["IndexStatus"], "CREATING");
    assert_eq!(delete_table(&db), indexes_are_changing);
    assert_eq!(get(&db, "before-1")["gk"], json!({"S": "backfill"}));

    let table = describe(&db);
    assert_eq!(table["TableStatus"], "ACTIVE");
    assert_eq!(index_of(&table, INDEX)["IndexStatus"], "ACTIVE");
    delete_table(&db).unwrap();
    // The name is held while the deleted table is DELETING, and a create of
    // it is refused until a describe finds the table gone.
    assert_eq!(describe(&db)["TableStatus"], "DELETING");
    assert!(
        db.describe_table(serde_json::from_value(json!({"TableName": TABLE})).unwrap())
            .is_err()
    );

    // A table made again under the name, with the index made with it, has
    // no index being created once the table itself is active.
    create_table(
        &db,
        json!({
            "TableName": TABLE,
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "gk", "AttributeType": "S"}
            ],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "GlobalSecondaryIndexes": [{
                "IndexName": INDEX,
                "KeySchema": [{"AttributeName": "gk", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            }],
            "BillingMode": "PAY_PER_REQUEST"
        }),
    );
    assert_eq!(scan_index(&db).unwrap(), Vec::<String>::new());
    assert_eq!(
        put(&db, json!({"pk": {"S": "after"}, "gk": {"N": "7"}})),
        Err(validation(MISTYPED_KEY))
    );
}

#[test]
fn an_index_made_with_its_table_has_no_window_of_its_own() {
    let db = strict();
    create_table(
        &db,
        json!({
            "TableName": TABLE,
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "gk", "AttributeType": "S"}
            ],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "GlobalSecondaryIndexes": [{
                "IndexName": INDEX,
                "KeySchema": [{"AttributeName": "gk", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            }],
            "BillingMode": "PAY_PER_REQUEST"
        }),
    );

    // Read and written as soon as the table is active, with no describe
    // beyond the two the table took.
    put(&db, json!({"pk": {"S": "a"}, "gk": {"S": "g"}})).unwrap();
    assert_eq!(query_index(&db, "g").unwrap(), ["a"]);
    assert_eq!(
        put(&db, json!({"pk": {"S": "b"}, "gk": {"N": "7"}})),
        Err(validation(MISTYPED_KEY))
    );
    // And another index can be asked for at once.
    create_index_named(&db, "second", "g2").unwrap();
}

/// What each PartiQL route answers to a read through `index`: ExecuteStatement,
/// BatchExecuteStatement and ExecuteTransaction, in that order, each as the
/// JSON it returned or the refusal it gave.
fn partiql_reads(db: &Database, index: &str) -> [Result<Value, Refusal>; 3] {
    let read = format!("SELECT * FROM \"{TABLE}\".\"{index}\" WHERE gk = 'backfill'");
    [
        db.execute_statement(serde_json::from_value(json!({"Statement": read})).unwrap())
            .map(|r| serde_json::to_value(r).unwrap())
            .map_err(refusal),
        db.batch_execute_statement(
            serde_json::from_value(json!({"Statements": [{"Statement": read}]})).unwrap(),
        )
        .map(|r| serde_json::to_value(r).unwrap())
        .map_err(refusal),
        db.execute_transaction(
            serde_json::from_value(json!({"TransactStatements": [{"Statement": read}]})).unwrap(),
        )
        .map(|r| serde_json::to_value(r).unwrap())
        .map_err(refusal),
    ]
}

// Not captured for PartiQL: DynamoDB's answer is recorded for Query and Scan,
// and a PartiQL read is held to the same rule in the words it already uses
// for an index the table does not have, which leave the name out.
#[test]
fn a_partiql_read_of_the_index_answers_as_for_one_the_table_never_had() {
    let db = seeded();
    create_index(&db).unwrap();
    let never_there = partiql_reads(&db, "never-there");
    assert_eq!(
        never_there[0],
        Err(validation("The table does not have the specified index"))
    );

    // Before the describe that sees the index being created, and after it.
    assert_eq!(partiql_reads(&db, INDEX), never_there);
    describe(&db);
    assert_eq!(partiql_reads(&db, INDEX), never_there);
    let whole_index = db
        .execute_statement(
            serde_json::from_value(json!({"Statement": "SELECT * FROM \"Built\".\"by-gk\""}))
                .unwrap(),
        )
        .map(|_| ())
        .map_err(refusal);
    assert_eq!(whole_index, never_there[0].clone().map(|_| ()));

    describe(&db);
    let [statement, batched, transacted] = partiql_reads(&db, INDEX);
    assert_eq!(statement.unwrap()["Items"].as_array().unwrap().len(), 4);
    // A batched or transacted statement never reads an index, whatever state
    // it is in, so these two answer the same before the build and after it.
    assert_eq!(batched, never_there[1]);
    assert_eq!(transacted, never_there[2]);
}

#[cfg(feature = "http-server")]
mod over_http {
    use super::*;

    async fn start_server() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let db = seeded();
        tokio::spawn(async move {
            dynoxide::server::serve_on(listener, db).await;
        });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        url
    }

    async fn send(url: &str, operation: &str, body: Value) -> (u16, Value) {
        let response = reqwest::Client::new()
            .post(url)
            .header("x-amz-target", format!("DynamoDB_20120810.{operation}"))
            .header("content-type", "application/x-amz-json-1.0")
            .header(
                "authorization",
                "AWS4-HMAC-SHA256 Credential=fakekey/20260101/eu-west-2/dynamodb/aws4_request, \
                 SignedHeaders=host;x-amz-date;x-amz-target, Signature=fakesig",
            )
            .header("x-amz-date", "20260101T000000Z")
            .body(body.to_string())
            .send()
            .await
            .unwrap();
        let status = response.status().as_u16();
        (status, response.json().await.unwrap())
    }

    fn create_request() -> Value {
        json!({
            "TableName": TABLE,
            "AttributeDefinitions": [{"AttributeName": "gk", "AttributeType": "S"}],
            "GlobalSecondaryIndexUpdates": [{"Create": {
                "IndexName": INDEX,
                "KeySchema": [{"AttributeName": "gk", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": ["kept"]}
            }}]
        })
    }

    #[tokio::test]
    async fn a_wire_client_walks_the_same_window() {
        let url = start_server().await;

        let (status, announced) = send(&url, "UpdateTable", create_request()).await;
        assert_eq!(status, 200, "{announced}");
        let table = &announced["TableDescription"];
        assert_eq!(table["TableStatus"], "UPDATING");
        assert_eq!(index_of(table, INDEX)["IndexStatus"], "CREATING");
        assert_eq!(index_of(table, INDEX)["Backfilling"], false);
        assert_eq!(index_of(table, INDEX)["ItemCount"], 0);

        let scan = json!({"TableName": TABLE, "IndexName": INDEX});
        let (status, refused) = send(&url, "Scan", scan.clone()).await;
        assert_eq!(status, 400);
        assert_eq!(
            refused,
            json!({
                "__type": "com.amazon.coral.validate#ValidationException",
                "message": NOT_THERE_TO_READ
            })
        );

        let (status, refused) = send(&url, "UpdateTable", create_request()).await;
        assert_eq!(status, 400);
        assert_eq!(
            refused,
            json!({
                "__type": "com.amazonaws.dynamodb.v20120810#ResourceInUseException",
                "message": "Attempt to change a resource which is still in use: Index is being \
                            created.  Table: Built Index: by-gk"
            })
        );

        let (status, accepted) = send(
            &url,
            "PutItem",
            json!({"TableName": TABLE, "Item": {"pk": {"S": "during-wrong-type"}, "gk": {"N": "7"}}}),
        )
        .await;
        assert_eq!(status, 200, "{accepted}");

        // The first describe sees the index being created, and the window
        // stays: the index can't be read and the table can't be deleted.
        let (_, described) = send(&url, "DescribeTable", json!({"TableName": TABLE})).await;
        let table = &described["Table"];
        assert_eq!(table["TableStatus"], "UPDATING");
        assert_eq!(index_of(table, INDEX)["IndexStatus"], "CREATING");
        assert_eq!(index_of(table, INDEX)["Backfilling"], false);
        assert_eq!(index_of(table, INDEX)["ItemCount"], 0);
        let (status, _) = send(&url, "Scan", scan.clone()).await;
        assert_eq!(status, 400);
        let (status, refused) = send(&url, "DeleteTable", json!({"TableName": TABLE})).await;
        assert_eq!(status, 400);
        assert_eq!(
            refused,
            json!({
                "__type": "com.amazonaws.dynamodb.v20120810#ResourceInUseException",
                "message": "Attempt to change a resource which is still in use: Cannot delete \
                            table while indexes are being created, updated, or deleted."
            })
        );

        let (_, described) = send(&url, "DescribeTable", json!({"TableName": TABLE})).await;
        let table = &described["Table"];
        assert_eq!(table["TableStatus"], "ACTIVE");
        assert_eq!(index_of(table, INDEX)["IndexStatus"], "ACTIVE");
        assert!(index_of(table, INDEX).get("Backfilling").is_none());

        let (status, scanned) = send(&url, "Scan", scan).await;
        assert_eq!(status, 200, "{scanned}");
        assert_eq!(scanned["Count"], 4);
    }
}

// The same table and the same request with strict timing off, which is how a
// database starts: the index is finished inside the request, and nothing is
// refused, reported as in progress or left out of the index for timing.
#[test]
fn by_default_a_new_index_is_ready_when_the_request_returns() {
    let db = seeded_in(Database::memory().unwrap());
    assert!(!db.strict_timing());

    let announced = create_index(&db).unwrap();
    assert_eq!(announced["TableStatus"], "ACTIVE");
    assert_eq!(index_of(&announced, INDEX)["IndexStatus"], "ACTIVE");
    // The answer counts what the request indexed. With strict timing on it
    // reports 0 until the index is active.
    assert_eq!(index_of(&announced, INDEX)["ItemCount"], 4);

    // Read at once, and held to its key type at once.
    assert_eq!(query_index(&db, "backfill").unwrap().len(), 4);
    assert_eq!(scan_index(&db).unwrap().len(), 4);
    let [statement, _, _] = partiql_reads(&db, INDEX);
    assert_eq!(statement.unwrap()["Items"].as_array().unwrap().len(), 4);
    assert_eq!(
        put(&db, json!({"pk": {"S": "after"}, "gk": {"N": "7"}})),
        Err(validation(MISTYPED_KEY))
    );

    // The first describe already reports it active, and describes the index
    // just as the answer did.
    let table = describe(&db);
    assert_eq!(table["TableStatus"], "ACTIVE");
    assert_eq!(index_of(&table, INDEX)["IndexStatus"], "ACTIVE");
    assert_eq!(index_of(&table, INDEX), index_of(&announced, INDEX));

    // Another index can be asked for and dropped straight away, and so can
    // the table.
    create_index_named(&db, "second", "g2").unwrap();
    delete_index(&db, "second").unwrap();
    delete_index(&db, INDEX).unwrap();
    create_index(&db).unwrap();
    delete_table(&db).unwrap();
}
