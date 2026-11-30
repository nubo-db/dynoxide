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
//! Dynoxide builds the index inside the request and holds it as still being
//! created until the table is next described. These tests walk that window
//! and what the index holds after it.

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
    let db = Database::memory().unwrap();
    db.create_table(
        serde_json::from_value(json!({
            "TableName": TABLE,
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "BillingMode": "PAY_PER_REQUEST"
        }))
        .unwrap(),
    )
    .unwrap();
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
fn the_next_describe_reports_the_index_active_and_so_does_every_one_after() {
    let db = seeded();
    create_index(&db).unwrap();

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
    db.create_table(
        serde_json::from_value(json!({
            "TableName": "Other",
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "BillingMode": "PAY_PER_REQUEST"
        }))
        .unwrap(),
    )
    .unwrap();
    create_index(&db).unwrap();

    db.describe_table(serde_json::from_value(json!({"TableName": "Other"})).unwrap())
        .unwrap();
    db.list_tables(serde_json::from_value(json!({})).unwrap())
        .unwrap();
    assert_eq!(scan_index(&db), Err(validation(NOT_THERE_TO_READ)));
}

#[test]
fn reads_of_the_index_are_refused_until_the_table_is_described() {
    let db = seeded();
    create_index(&db).unwrap();

    // Asked twice: a refused read does not bring the index any nearer.
    for _ in 0..2 {
        assert_eq!(
            query_index(&db, "backfill"),
            Err(validation(NOT_THERE_TO_READ))
        );
        assert_eq!(scan_index(&db), Err(validation(NOT_THERE_TO_READ)));
    }
    // The table itself reads as before.
    assert_eq!(get(&db, "before-1")["gk"], json!({"S": "backfill"}));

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
    describe(&other_handle);
    assert_eq!(scan_index(&db).unwrap().len(), 4);
}

#[test]
fn creating_the_same_index_again_is_a_resource_in_use() {
    let db = seeded();
    create_index(&db).unwrap();

    // Two spaces after "created.", as DynamoDB writes it.
    assert_eq!(
        create_index(&db),
        Err((
            "ResourceInUseException".to_string(),
            "Attempt to change a resource which is still in use: Index is being created.  \
             Table: Built Index: by-gk"
                .to_string()
        ))
    );

    // Once the index is active the same request is a duplicate.
    describe(&db);
    assert_eq!(
        create_index(&db),
        Err(validation(
            "Attempting to create an index which already exists"
        ))
    );
}

#[test]
fn another_index_change_is_refused_while_one_is_being_created() {
    let db = seeded();
    create_index_named(&db, "first", "g1").unwrap();
    describe(&db);
    create_index(&db).unwrap();

    let one_at_a_time = Err((
        "LimitExceededException".to_string(),
        ONE_AT_A_TIME.to_string(),
    ));
    assert_eq!(create_index_named(&db, "third", "g3"), one_at_a_time);
    assert_eq!(delete_index(&db, "first"), one_at_a_time);
    // Refused before the name is looked up, as two changes in one call are.
    assert_eq!(delete_index(&db, "never-there"), one_at_a_time);

    let table = describe(&db);
    assert_eq!(table["GlobalSecondaryIndexes"].as_array().unwrap().len(), 2);

    // With the index active, each is accepted in its turn.
    create_index_named(&db, "third", "g3").unwrap();
    describe(&db);
    delete_index(&db, "first").unwrap();
    assert_eq!(
        describe(&db)["GlobalSecondaryIndexes"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

#[test]
fn deleting_the_index_being_created_cancels_it() {
    let db = seeded();
    create_index(&db).unwrap();

    let answered = delete_index(&db, INDEX).unwrap();
    assert_eq!(answered["TableStatus"], "ACTIVE");
    assert!(answered.get("GlobalSecondaryIndexes").is_none());

    // Nothing is being created any more, so another index can be.
    create_index_named(&db, "after", "g2").unwrap();
    // And the cancelled one can be asked for again, with a window of its own.
    describe(&db);
    let announced = create_index(&db).unwrap();
    assert_eq!(index_of(&announced, INDEX)["IndexStatus"], "CREATING");
    assert_eq!(index_of(&announced, "after")["IndexStatus"], "ACTIVE");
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
    describe(&db);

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

    describe(&db);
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
    describe(&db);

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
    describe(&db);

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

#[test]
fn removing_the_mistyped_key_also_frees_the_item() {
    let db = seeded();
    create_index(&db).unwrap();
    describe(&db);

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
    describe(&db);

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
    assert!(
        transacted.to_string().contains("ValidationError"),
        "{transacted}"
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
fn deleting_the_table_is_not_held_off_and_takes_the_window_with_it() {
    let db = seeded();
    create_index(&db).unwrap();

    db.delete_table(serde_json::from_value(json!({"TableName": TABLE})).unwrap())
        .unwrap();

    // A table made again under the name, with the index made with it, has
    // nothing being created.
    db.create_table(
        serde_json::from_value(json!({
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
        }))
        .unwrap(),
    )
    .unwrap();
    assert_eq!(scan_index(&db).unwrap(), Vec::<String>::new());
    assert_eq!(
        put(&db, json!({"pk": {"S": "after"}, "gk": {"N": "7"}})),
        Err(validation(MISTYPED_KEY))
    );
}

#[test]
fn an_index_made_with_its_table_has_no_window() {
    let db = Database::memory().unwrap();
    db.create_table(
        serde_json::from_value(json!({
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
        }))
        .unwrap(),
    )
    .unwrap();

    // Read and written straight away, with no describe in between.
    put(&db, json!({"pk": {"S": "a"}, "gk": {"S": "g"}})).unwrap();
    assert_eq!(query_index(&db, "g").unwrap(), ["a"]);
    assert_eq!(
        put(&db, json!({"pk": {"S": "b"}, "gk": {"N": "7"}})),
        Err(validation(MISTYPED_KEY))
    );
    // And another index can be asked for at once.
    create_index_named(&db, "second", "g2").unwrap();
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
