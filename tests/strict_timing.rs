//! A table's `CREATING` and `DELETING` states, which exist only with strict
//! timing on.
//!
//! DynamoDB answers `CreateTable` and `DeleteTable` before the work is done.
//! While a table is being created it refuses an `UpdateTable` or a
//! `DeleteTable` of it, and while one is being deleted it reports `DELETING`
//! and refuses a second `DeleteTable` (eu-west-2, 29 November 2026).
//!
//! Dynoxide does the work inside the request. By default that is the end of
//! it: the table is `ACTIVE` and usable when `CreateTable` returns, and gone
//! when `DeleteTable` returns. With strict timing on, a new table is held as
//! `CREATING` and a deleted one as `DELETING` until the table has been
//! described twice. Each test here walks one of those states and then makes
//! the same calls with the setting off. The other ways each state ends, for a
//! client that never describes the table, are in `strict_timing_polling.rs`.

use dynoxide::Database;
use serde_json::{Value, json};

/// A code and message, as `(String, String)`.
type Refusal = (String, String);

fn refusal(e: dynoxide::DynoxideError) -> Refusal {
    let code = e.error_type().rsplit('#').next().unwrap().to_string();
    (code, e.to_string())
}

fn in_use(message: String) -> Refusal {
    ("ResourceInUseException".to_string(), message)
}

fn not_found(message: &str) -> Refusal {
    ("ResourceNotFoundException".to_string(), message.to_string())
}

fn being_created(table: &str) -> Refusal {
    in_use(format!(
        "Attempt to change a resource which is still in use: Table is being created: {table}"
    ))
}

fn being_deleted(table: &str) -> Refusal {
    in_use(format!(
        "Attempt to change a resource which is still in use: Table is being deleted: {table}"
    ))
}

fn strict() -> Database {
    Database::memory().unwrap().with_strict_timing(true)
}

fn default() -> Database {
    Database::memory().unwrap()
}

/// An on-demand table keyed on `pk`, with a global secondary index on `gk`
/// and a vector index on `embedding`.
fn create(db: &Database, table: &str) -> Value {
    let response = db
        .create_table(
            serde_json::from_value(json!({
                "TableName": table,
                "AttributeDefinitions": [
                    {"AttributeName": "pk", "AttributeType": "S"},
                    {"AttributeName": "gk", "AttributeType": "S"}
                ],
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "GlobalSecondaryIndexes": [{
                    "IndexName": "by-gk",
                    "KeySchema": [{"AttributeName": "gk", "KeyType": "HASH"}],
                    "Projection": {"ProjectionType": "ALL"}
                }],
                "VectorIndexes": [{
                    "IndexName": "by-embedding",
                    "VectorAttribute": {"AttributeName": "embedding"},
                    "Dimensions": 3,
                    "DistanceFunction": "COSINE",
                    "Projection": {"ProjectionType": "ALL"}
                }],
                "BillingMode": "PAY_PER_REQUEST"
            }))
            .unwrap(),
        )
        .unwrap();
    serde_json::to_value(response).unwrap()["TableDescription"].clone()
}

fn describe(db: &Database, table: &str) -> Result<Value, Refusal> {
    db.describe_table(serde_json::from_value(json!({"TableName": table})).unwrap())
        .map(|response| serde_json::to_value(response).unwrap()["Table"].clone())
        .map_err(refusal)
}

/// Describe the table the two times a new one takes to become active.
fn wait_until_active(db: &Database, table: &str) {
    describe(db, table).unwrap();
    assert_eq!(describe(db, table).unwrap()["TableStatus"], "ACTIVE");
}

fn update_table(db: &Database, table: &str) -> Result<Value, Refusal> {
    db.update_table(
        serde_json::from_value(json!({"TableName": table, "DeletionProtectionEnabled": false}))
            .unwrap(),
    )
    .map(|response| serde_json::to_value(response).unwrap()["TableDescription"].clone())
    .map_err(refusal)
}

fn delete_table(db: &Database, table: &str) -> Result<Value, Refusal> {
    db.delete_table(serde_json::from_value(json!({"TableName": table})).unwrap())
        .map(|response| serde_json::to_value(response).unwrap()["TableDescription"].clone())
        .map_err(refusal)
}

fn put(db: &Database, table: &str, pk: &str) -> Result<(), Refusal> {
    db.put_item(
        serde_json::from_value(json!({
            "TableName": table,
            "Item": {"pk": {"S": pk}, "gk": {"S": "g"}}
        }))
        .unwrap(),
    )
    .map(|_| ())
    .map_err(refusal)
}

fn listed(db: &Database) -> Vec<String> {
    db.list_tables(serde_json::from_value(json!({})).unwrap())
        .unwrap()
        .table_names
}

/// One request to one route, sent each time it is called.
type Route<'a> = Box<dyn Fn() -> Result<Value, Refusal> + 'a>;

/// What every route that reads or writes items answers for `table`, as the
/// JSON it returned or the refusal it gave, with the table's name taken out
/// so the answers for two tables can be compared.
fn item_answers(db: &Database, table: &str) -> Vec<(&'static str, Result<Value, Refusal>)> {
    item_routes(db, table)
        .into_iter()
        .map(|(route, send)| (route, send()))
        .collect()
}

/// A request to every route that reads or writes items, for `table`.
fn item_routes<'a>(db: &'a Database, table: &'a str) -> Vec<(&'static str, Route<'a>)> {
    fn answer<T: serde::Serialize>(
        table: &str,
        result: dynoxide::Result<T>,
    ) -> Result<Value, Refusal> {
        let unnamed = |text: String| text.replace(table, "<table>");
        result
            .map(|r| serde_json::from_str(&unnamed(serde_json::to_string(&r).unwrap())).unwrap())
            .map_err(|e| {
                let (code, message) = refusal(e);
                (code, unnamed(message))
            })
    }
    macro_rules! route {
        ($method:ident, $request:tt) => {{
            let request = json!($request);
            let send: Route<'a> = Box::new(move || {
                answer(
                    table,
                    db.$method(serde_json::from_value(request.clone()).unwrap()),
                )
            });
            (stringify!($method), send)
        }};
    }
    let key = json!({"pk": {"S": "a"}});
    let select = format!("SELECT * FROM \"{table}\" WHERE pk = 'a'");
    let insert = format!("INSERT INTO \"{table}\" VALUE {{'pk': 'p', 'gk': 'g'}}");
    let update = format!("UPDATE \"{table}\" SET note = 'n' WHERE pk = 'a'");
    let delete = format!("DELETE FROM \"{table}\" WHERE pk = 'a'");
    vec![
        route!(get_item, {"TableName": table, "Key": key}),
        route!(put_item, {"TableName": table, "Item": {"pk": {"S": "a"}, "gk": {"S": "g"}}}),
        route!(update_item, {
            "TableName": table, "Key": key,
            "UpdateExpression": "SET note = :n",
            "ExpressionAttributeValues": {":n": {"S": "n"}}
        }),
        route!(delete_item, {"TableName": table, "Key": key}),
        route!(query, {
            "TableName": table,
            "KeyConditionExpression": "pk = :p",
            "ExpressionAttributeValues": {":p": {"S": "a"}}
        }),
        route!(query, {
            "TableName": table, "IndexName": "by-gk",
            "KeyConditionExpression": "gk = :g",
            "ExpressionAttributeValues": {":g": {"S": "g"}}
        }),
        route!(scan, {"TableName": table}),
        route!(scan, {"TableName": table, "IndexName": "by-gk"}),
        route!(batch_get_item, {"RequestItems": {table: {"Keys": [key]}}}),
        route!(batch_write_item, {
            "RequestItems": {table: [{"PutRequest": {"Item": {"pk": {"S": "b"}}}}]}
        }),
        route!(transact_get_items, {
            "TransactItems": [{"Get": {"TableName": table, "Key": key}}]
        }),
        route!(transact_write_items, {
            "TransactItems": [{"Put": {"TableName": table, "Item": {"pk": {"S": "t"}}}}]
        }),
        route!(execute_statement, {"Statement": select}),
        route!(execute_statement, {"Statement": insert}),
        route!(execute_statement, {"Statement": update}),
        route!(execute_statement, {"Statement": delete}),
        route!(batch_execute_statement, {"Statements": [{"Statement": select}]}),
        route!(execute_transaction, {"TransactStatements": [{"Statement": select}]}),
        route!(search_vectors, {
            "TableName": table, "IndexName": "by-embedding",
            "SearchVector": [{"N": "1"}, {"N": "1"}, {"N": "0"}], "TopK": 5
        }),
    ]
}

/// Whether an answer says the table is not there: as an error, as the reason
/// a transaction was cancelled, or as the error member of a batched statement.
fn says_not_found(answer: &Result<Value, Refusal>) -> bool {
    match answer {
        Err((code, message)) => {
            code == "ResourceNotFoundException" || message.contains("ResourceNotFound")
        }
        Ok(body) => body.to_string().contains("ResourceNotFound"),
    }
}

// CreateTable answers CREATING in both modes, as it always has. What the
// setting changes is how long the table stays so.
#[test]
fn a_new_table_is_creating_until_it_has_been_described_twice() {
    let db = strict();
    let announced = create(&db, "Made");
    assert_eq!(announced["TableStatus"], "CREATING");

    // The first describe sees the table as CreateTable answered it, indexes
    // and all. That its indexes read CREATING beside it was not captured.
    let first = describe(&db, "Made").unwrap();
    assert_eq!(first["TableStatus"], "CREATING");
    assert_eq!(
        first["GlobalSecondaryIndexes"][0]["IndexStatus"],
        announced["GlobalSecondaryIndexes"][0]["IndexStatus"]
    );
    assert_eq!(
        first["GlobalSecondaryIndexes"][0]["IndexStatus"],
        "CREATING"
    );
    assert_eq!(first["VectorIndexes"][0]["IndexStatus"], "CREATING");

    for _ in 0..2 {
        let later = describe(&db, "Made").unwrap();
        assert_eq!(later["TableStatus"], "ACTIVE");
        assert_eq!(later["GlobalSecondaryIndexes"][0]["IndexStatus"], "ACTIVE");
    }

    let db = default();
    let announced = create(&db, "Made");
    assert_eq!(announced["TableStatus"], "CREATING");
    let first = describe(&db, "Made").unwrap();
    assert_eq!(first["TableStatus"], "ACTIVE");
    assert_eq!(first["GlobalSecondaryIndexes"][0]["IndexStatus"], "ACTIVE");
}

#[test]
fn describing_another_table_leaves_a_new_one_creating() {
    let db = strict();
    create(&db, "Made");
    create(&db, "Other");
    wait_until_active(&db, "Other");
    listed(&db);
    assert_eq!(describe(&db, "Made").unwrap()["TableStatus"], "CREATING");
    assert_eq!(describe(&db, "Made").unwrap()["TableStatus"], "ACTIVE");
}

// The two refusals are DynamoDB's own (eu-west-2, 29 November 2026).
#[test]
fn a_table_being_created_refuses_to_be_updated_or_deleted() {
    let db = strict();
    create(&db, "Made");
    assert_eq!(update_table(&db, "Made"), Err(being_created("Made")));
    assert_eq!(delete_table(&db, "Made"), Err(being_created("Made")));

    // Still refused after the describe that reports it CREATING.
    assert_eq!(describe(&db, "Made").unwrap()["TableStatus"], "CREATING");
    assert_eq!(update_table(&db, "Made"), Err(being_created("Made")));
    assert_eq!(delete_table(&db, "Made"), Err(being_created("Made")));

    // And taken once a describe has reported it ACTIVE.
    assert_eq!(describe(&db, "Made").unwrap()["TableStatus"], "ACTIVE");
    update_table(&db, "Made").unwrap();
    delete_table(&db, "Made").unwrap();

    let db = default();
    create(&db, "Made");
    update_table(&db, "Made").unwrap();
    delete_table(&db, "Made").unwrap();
}

// A table that has deletion protection on says so first, as it does once it
// is active. Not captured: DynamoDB was not asked to delete a protected table
// while it was being created.
#[test]
fn a_protected_table_being_created_answers_a_delete_with_its_protection() {
    let db = strict();
    db.create_table(
        serde_json::from_value(json!({
            "TableName": "Kept",
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "BillingMode": "PAY_PER_REQUEST",
            "DeletionProtectionEnabled": true
        }))
        .unwrap(),
    )
    .unwrap();
    let creating = delete_table(&db, "Kept").unwrap_err();
    wait_until_active(&db, "Kept");
    assert_eq!(delete_table(&db, "Kept").unwrap_err(), creating);
    assert_ne!(creating, being_created("Kept"));
}

// DynamoDB's API reference gives the error for a table that is not ACTIVE:
// "The operation tried to access a nonexistent table or index. The resource
// might not be specified correctly, or its status might not be ACTIVE." No
// request was sent to a table being created, so the message is this engine's
// own for a table that is not there, and every route gives exactly the answer
// it gives for one. Each route is asked about a table of its own: the eighth
// request about a table being created finds it active.
#[test]
fn every_item_route_answers_a_table_being_created_as_one_that_is_not_there() {
    let missing = item_answers(&strict(), "Never");
    assert_eq!(missing.len(), 19);
    for (n, (route, missing)) in missing.iter().enumerate() {
        assert!(says_not_found(missing), "{route} of no table: {missing:?}");
        let db = strict();
        create(&db, "Made");
        let (_, send) = item_routes(&db, "Made").swap_remove(n);
        assert_eq!(&send(), missing, "{route}");

        // Nothing was written by the routes that write.
        wait_until_active(&db, "Made");
        let scan = db
            .scan(serde_json::from_value(json!({"TableName": "Made"})).unwrap())
            .unwrap();
        assert_eq!(scan.count, 0, "{route}");
    }

    // Once the table is active, and by default from the start, none of them
    // answers that way.
    let db = strict();
    create(&db, "Made");
    wait_until_active(&db, "Made");
    let default = default();
    create(&default, "Made");
    for (db, when) in [(&db, "once active"), (&default, "by default")] {
        for (route, answer) in item_answers(db, "Made") {
            assert!(!says_not_found(&answer), "{route} {when}: {answer:?}");
        }
    }
}

// Not captured, and left answering as with the setting off: nothing recorded
// or documented says what DynamoDB does with these while a table is being
// created. A table served this way is not reported CREATING afterwards, which
// `strict_timing_polling.rs` walks.
#[test]
fn calls_with_no_recorded_answer_treat_a_table_being_created_as_they_do_by_default() {
    for db in [strict(), default()] {
        let announced = create(&db, "Made");
        let arn = announced["TableArn"].as_str().unwrap().to_string();

        assert_eq!(listed(&db), ["Made"]);
        db.tag_resource(
            serde_json::from_value(json!({
                "ResourceArn": arn,
                "Tags": [{"Key": "k", "Value": "v"}]
            }))
            .unwrap(),
        )
        .unwrap();
        let tags = db
            .list_tags_of_resource(serde_json::from_value(json!({"ResourceArn": arn})).unwrap())
            .unwrap();
        assert_eq!(serde_json::to_value(tags).unwrap()["Tags"][0]["Key"], "k");
        db.untag_resource(
            serde_json::from_value(json!({"ResourceArn": arn, "TagKeys": ["k"]})).unwrap(),
        )
        .unwrap();
        db.update_time_to_live(
            serde_json::from_value(json!({
                "TableName": "Made",
                "TimeToLiveSpecification": {"AttributeName": "ttl", "Enabled": true}
            }))
            .unwrap(),
        )
        .unwrap();
        db.describe_time_to_live(serde_json::from_value(json!({"TableName": "Made"})).unwrap())
            .unwrap();

        // A second CreateTable of the name is refused as it always is.
        let again = db
            .create_table(
                serde_json::from_value(json!({
                    "TableName": "Made",
                    "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                    "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                    "BillingMode": "PAY_PER_REQUEST"
                }))
                .unwrap(),
            )
            .map(|_| ())
            .map_err(refusal);
        assert_eq!(again, Err(in_use("Table already exists: Made".to_string())));
    }
}

// DynamoDB reported the table DELETING to a describe sent after DeleteTable
// and then refused a second DeleteTable (eu-west-2, 29 November 2026), so the
// state lasts for two describes: one that reads it and one that ends it.
#[test]
fn a_deleted_table_is_described_as_deleting_once_and_then_not_found() {
    let db = strict();
    create(&db, "Gone");
    wait_until_active(&db, "Gone");
    put(&db, "Gone", "a").unwrap();
    let never = describe(&db, "Never").unwrap_err();
    let never = (never.0, never.1.replace("Never", "Gone"));

    let answered = delete_table(&db, "Gone").unwrap();
    assert_eq!(answered["TableStatus"], "DELETING");
    assert_eq!(delete_table(&db, "Gone"), Err(being_deleted("Gone")));

    // The describe reports the table as DescribeTable describes one, DELETING
    // and with the keys and creation time DeleteTable's own answer leaves out.
    let described = describe(&db, "Gone").unwrap();
    assert_eq!(described["TableStatus"], "DELETING");
    assert_eq!(described["TableArn"], answered["TableArn"]);
    assert_eq!(described["TableId"], answered["TableId"]);
    assert_eq!(
        described["KeySchema"],
        json!([{"AttributeName": "pk", "KeyType": "HASH"}])
    );
    assert!(described["CreationDateTime"].is_number());
    assert_eq!(described["GlobalSecondaryIndexes"][0]["IndexName"], "by-gk");
    assert!(answered.get("KeySchema").is_none());
    assert!(answered.get("GlobalSecondaryIndexes").is_none());
    assert_eq!(delete_table(&db, "Gone"), Err(being_deleted("Gone")));

    // The second describe no longer finds the table, and neither does
    // anything after it.
    assert_eq!(describe(&db, "Gone"), Err(never.clone()));
    assert_eq!(describe(&db, "Gone"), Err(never.clone()));
    let delete_of_no_table = delete_table(&db, "Gone").unwrap_err();
    assert_eq!(delete_of_no_table.0, "ResourceNotFoundException");

    let db = default();
    create(&db, "Gone");
    assert_eq!(
        delete_table(&db, "Gone").unwrap()["TableStatus"],
        "DELETING"
    );
    assert_eq!(describe(&db, "Gone"), Err(never));
    assert_eq!(delete_table(&db, "Gone"), Err(delete_of_no_table));
}

// Only the name and the state linger. The data goes with the request, and no
// answer for these was captured, so each is the answer for a table that is
// not there, as with the setting off. DynamoDB's reference says it "might
// continue to accept data read and write operations" on a table in the
// DELETING state; here there is nothing left to read.
#[test]
fn a_table_being_deleted_has_no_data_and_takes_no_requests() {
    for db in [strict(), default()] {
        create(&db, "Gone");
        describe(&db, "Gone").unwrap();
        describe(&db, "Gone").unwrap();
        put(&db, "Gone", "a").unwrap();
        delete_table(&db, "Gone").unwrap();

        let deleting = item_answers(&db, "Gone");
        let missing = item_answers(&db, "Never");
        for ((route, deleting), (_, missing)) in deleting.iter().zip(&missing) {
            assert_eq!(deleting, missing, "{route}");
        }
        assert_eq!(
            update_table(&db, "Gone").unwrap_err().0,
            "ResourceNotFoundException"
        );
        assert_eq!(listed(&db), Vec::<String>::new());
        // Having been told the table is not there, a describe is told so too.
        assert_eq!(
            describe(&db, "Gone").unwrap_err().0,
            "ResourceNotFoundException"
        );
    }
}

// CreateTable of a name whose table is still being deleted is refused as a
// table that already exists, and the old table stays DELETING (eu-west-2 and
// us-west-2, 30 November 2026). Once the name is let go, a create starts a
// new, empty table with its own life.
#[test]
fn creating_a_table_under_a_name_being_deleted_waits_for_the_name() {
    let db = strict();
    create(&db, "Again");
    wait_until_active(&db, "Again");
    put(&db, "Again", "old").unwrap();
    delete_table(&db, "Again").unwrap();

    let refused = db
        .create_table(
            serde_json::from_value(json!({
                "TableName": "Again",
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "BillingMode": "PAY_PER_REQUEST"
            }))
            .unwrap(),
        )
        .unwrap_err();
    assert_eq!(
        refusal(refused),
        (
            "ResourceInUseException".to_string(),
            "Table already exists: Again".to_string()
        )
    );
    assert_eq!(describe(&db, "Again").unwrap()["TableStatus"], "DELETING");
    assert!(describe(&db, "Again").is_err());

    assert_eq!(create(&db, "Again")["TableStatus"], "CREATING");
    assert_eq!(delete_table(&db, "Again"), Err(being_created("Again")));
    assert_eq!(describe(&db, "Again").unwrap()["TableStatus"], "CREATING");
    assert_eq!(describe(&db, "Again").unwrap()["TableStatus"], "ACTIVE");
    assert_eq!(describe(&db, "Again").unwrap()["TableStatus"], "ACTIVE");
    let scan = db
        .scan(serde_json::from_value(json!({"TableName": "Again"})).unwrap())
        .unwrap();
    assert_eq!(scan.count, 0);
}

#[test]
fn the_setting_is_shared_by_clones_and_switching_it_off_settles_every_state() {
    let db = Database::memory().unwrap();
    assert!(!db.strict_timing());
    let db = db.with_strict_timing(true);
    let clone = db.clone();
    assert!(clone.strict_timing());

    create(&db, "Made");
    create(&db, "Gone");
    wait_until_active(&db, "Gone");
    delete_table(&db, "Gone").unwrap();
    // The clone sees both states.
    assert!(put(&clone, "Made", "a").is_err());
    assert_eq!(delete_table(&clone, "Gone"), Err(being_deleted("Gone")));

    let db = db.with_strict_timing(false);
    assert!(!clone.strict_timing());
    put(&clone, "Made", "a").unwrap();
    assert_eq!(describe(&db, "Made").unwrap()["TableStatus"], "ACTIVE");
    assert_eq!(
        describe(&db, "Gone").unwrap_err().0,
        "ResourceNotFoundException"
    );
}

// One clone switches strict timing off while another is creating tables.
// Whichever creates land either side of the switch, none is held once it is
// off, and none is held when it is switched back on.
#[test]
fn switching_strict_timing_off_on_one_clone_while_another_creates_tables_holds_nothing() {
    let db = strict();
    let creator = db.clone();
    let creating = std::thread::spawn(move || {
        for n in 0..200 {
            create(&creator, &format!("Race{n}"));
        }
    });
    std::thread::sleep(std::time::Duration::from_millis(5));
    let db = db.with_strict_timing(false);
    creating.join().unwrap();

    let db = db.with_strict_timing(true);
    for n in 0..200 {
        let table = format!("Race{n}");
        assert_eq!(
            describe(&db, &table).unwrap()["TableStatus"],
            "ACTIVE",
            "{table}"
        );
    }
}

// The states are held in memory by the engine that made the change. Another
// engine on the same file knows nothing of them.
#[test]
fn a_second_database_on_the_same_file_sees_every_table_finished() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("shared.db");
    let path = path.to_str().unwrap();
    let first = Database::new(path).unwrap().with_strict_timing(true);
    create(&first, "Made");
    create(&first, "Gone");
    wait_until_active(&first, "Gone");
    delete_table(&first, "Gone").unwrap();

    let second = Database::new(path).unwrap().with_strict_timing(true);
    put(&second, "Made", "a").unwrap();
    assert_eq!(describe(&second, "Made").unwrap()["TableStatus"], "ACTIVE");
    assert_eq!(
        describe(&second, "Gone").unwrap_err().0,
        "ResourceNotFoundException"
    );

    // The first still holds both states.
    assert_eq!(
        put(&first, "Made", "b"),
        Err(not_found("Requested resource not found"))
    );
    assert_eq!(describe(&first, "Gone").unwrap()["TableStatus"], "DELETING");
}

/// Two engines on one file: the first with strict timing on, the second with
/// it off, as two servers given the same `--db-path` would be.
fn two_engines() -> (tempfile::TempDir, Database, Database) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("shared.db");
    let path = path.to_str().unwrap();
    let strict = Database::new(path).unwrap().with_strict_timing(true);
    let other = Database::new(path).unwrap();
    (dir, strict, other)
}

// What one engine holds is for the table, or the index, it made the change
// to. Another engine on the same file can delete that table and make a new
// one of the same name, or drop the index and add another under its name.
// Once the first engine reads the new one, nothing it held applies to it.
#[test]
fn a_deleted_name_held_by_one_engine_lets_go_of_a_table_another_engine_made() {
    for first_request in ["DescribeTable", "DeleteTable"] {
        let (_dir, first, second) = two_engines();
        create(&first, "Again");
        wait_until_active(&first, "Again");
        delete_table(&first, "Again").unwrap();
        create(&second, "Again");

        if first_request == "DescribeTable" {
            assert_eq!(describe(&first, "Again").unwrap()["TableStatus"], "ACTIVE");
        }
        assert_eq!(
            delete_table(&first, "Again").unwrap()["TableStatus"],
            "DELETING",
            "{first_request} first"
        );
        // The name is now held for the table just deleted.
        assert_eq!(
            describe(&first, "Again").unwrap()["TableStatus"],
            "DELETING"
        );
        assert_eq!(delete_table(&first, "Again"), Err(being_deleted("Again")));
    }
}

/// Switch time to live on for `table`. An engine keeps its own copy of a
/// table's definition from the first time it reads it until it changes the
/// table itself, and this is such a change, so the engine sending it reads
/// whatever another engine has done to the table since.
fn read_afresh(db: &Database, table: &str) {
    db.update_time_to_live(
        serde_json::from_value(json!({
            "TableName": table,
            "TimeToLiveSpecification": {"Enabled": true, "AttributeName": "expires"}
        }))
        .unwrap(),
    )
    .unwrap();
}

/// Add a global secondary index `by-key` on `attribute`, of `kind`.
fn add_index(db: &Database, table: &str, attribute: &str, kind: &str) {
    db.update_table(
        serde_json::from_value(json!({
            "TableName": table,
            "AttributeDefinitions": [{"AttributeName": attribute, "AttributeType": kind}],
            "GlobalSecondaryIndexUpdates": [{"Create": {
                "IndexName": "by-key",
                "KeySchema": [{"AttributeName": attribute, "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            }}]
        }))
        .unwrap(),
    )
    .unwrap();
}

#[test]
fn an_index_one_engine_is_building_is_not_held_once_another_engine_replaces_it() {
    let (_dir, first, second) = two_engines();
    // Replaced by one keyed on another attribute, and by one keyed on the
    // same attribute declared as another type.
    for (table, replaced_key) in [("Built", "n"), ("Retyped", "s")] {
        create(&first, table);
        wait_until_active(&first, table);
        add_index(&first, table, "s", "S");
        second
            .update_table(
                serde_json::from_value(json!({
                    "TableName": table,
                    "GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": "by-key"}}]
                }))
                .unwrap(),
            )
            .unwrap();
        add_index(&second, table, replaced_key, "N");
        read_afresh(&first, table);

        let described = describe(&first, table).unwrap();
        let index = described["GlobalSecondaryIndexes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|g| g["IndexName"] == "by-key")
            .unwrap();
        assert_eq!(
            index["KeySchema"][0]["AttributeName"], replaced_key,
            "{table}"
        );
        assert_eq!(index["IndexStatus"], "ACTIVE", "{table}");
        assert_eq!(described["TableStatus"], "ACTIVE", "{table}");
        // The new index is active, so it refuses a key of the wrong type,
        // which an index being built takes.
        let wrong_type = first.put_item(
            serde_json::from_value(json!({
                "TableName": table,
                "Item": {"pk": {"S": "a"}, replaced_key: {"S": "not a number"}}
            }))
            .unwrap(),
        );
        assert_eq!(
            refusal(wrong_type.unwrap_err()).0,
            "ValidationException",
            "{table}"
        );
    }
}

#[test]
fn a_throughput_change_one_engine_is_applying_does_not_hold_a_table_another_engine_made() {
    let (_dir, first, second) = two_engines();
    let provisioned = |db: &Database| {
        db.create_table(
            serde_json::from_value(json!({
                "TableName": "Paid",
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}
            }))
            .unwrap(),
        )
        .unwrap();
    };
    let throughput = |db: &Database, units: u32| {
        db.update_table(
            serde_json::from_value(json!({
                "TableName": "Paid",
                "ProvisionedThroughput": {"ReadCapacityUnits": units, "WriteCapacityUnits": units}
            }))
            .unwrap(),
        )
        .map(|_| ())
        .map_err(refusal)
    };
    provisioned(&first);
    wait_until_active(&first, "Paid");
    throughput(&first, 3).unwrap();
    delete_table(&second, "Paid").unwrap();
    provisioned(&second);
    read_afresh(&first, "Paid");

    throughput(&first, 5).unwrap();
}

#[cfg(feature = "http-server")]
mod over_http {
    use super::*;

    async fn start_server(db: Database) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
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

    fn table(name: &str) -> Value {
        json!({
            "TableName": name,
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "BillingMode": "PAY_PER_REQUEST"
        })
    }

    #[tokio::test]
    async fn a_wire_client_meets_both_states() {
        let url = start_server(strict()).await;
        let name = json!({"TableName": "Wire"});
        let item = json!({"TableName": "Wire", "Item": {"pk": {"S": "a"}}});
        let in_use = "com.amazonaws.dynamodb.v20120810#ResourceInUseException";
        let not_found = "com.amazonaws.dynamodb.v20120810#ResourceNotFoundException";

        let (status, body) = send(&url, "CreateTable", table("Wire")).await;
        assert_eq!(status, 200);
        assert_eq!(body["TableDescription"]["TableStatus"], "CREATING");
        let (status, body) = send(&url, "PutItem", item.clone()).await;
        assert_eq!((status, body["__type"].as_str()), (400, Some(not_found)));
        assert_eq!(body["message"], "Requested resource not found");
        let (status, body) = send(&url, "DeleteTable", name.clone()).await;
        assert_eq!((status, body["__type"].as_str()), (400, Some(in_use)));
        assert_eq!(
            body["message"],
            "Attempt to change a resource which is still in use: Table is being created: Wire"
        );

        let (_, body) = send(&url, "DescribeTable", name.clone()).await;
        assert_eq!(body["Table"]["TableStatus"], "CREATING");
        let (_, body) = send(&url, "DescribeTable", name.clone()).await;
        assert_eq!(body["Table"]["TableStatus"], "ACTIVE");
        let (status, _) = send(&url, "PutItem", item).await;
        assert_eq!(status, 200);

        let (status, body) = send(&url, "DeleteTable", name.clone()).await;
        assert_eq!(status, 200);
        assert_eq!(body["TableDescription"]["TableStatus"], "DELETING");
        let (_, body) = send(&url, "DescribeTable", name.clone()).await;
        assert_eq!(body["Table"]["TableStatus"], "DELETING");
        let (status, body) = send(&url, "DeleteTable", name.clone()).await;
        assert_eq!((status, body["__type"].as_str()), (400, Some(in_use)));
        assert_eq!(
            body["message"],
            "Attempt to change a resource which is still in use: Table is being deleted: Wire"
        );
        let (status, body) = send(&url, "DescribeTable", name).await;
        assert_eq!((status, body["__type"].as_str()), (400, Some(not_found)));
    }

    #[tokio::test]
    async fn by_default_a_wire_client_meets_neither() {
        let url = start_server(default()).await;
        let name = json!({"TableName": "Wire"});
        send(&url, "CreateTable", table("Wire")).await;
        let (status, _) = send(
            &url,
            "PutItem",
            json!({"TableName": "Wire", "Item": {"pk": {"S": "a"}}}),
        )
        .await;
        assert_eq!(status, 200);
        let (_, body) = send(&url, "DescribeTable", name.clone()).await;
        assert_eq!(body["Table"]["TableStatus"], "ACTIVE");
        let (status, _) = send(&url, "DeleteTable", name.clone()).await;
        assert_eq!(status, 200);
        let (status, _) = send(&url, "DescribeTable", name.clone()).await;
        assert_eq!(status, 400);
        let (status, body) = send(&url, "DeleteTable", name).await;
        assert_eq!(status, 400);
        assert_eq!(
            body["__type"],
            "com.amazonaws.dynamodb.v20120810#ResourceNotFoundException"
        );
    }
}
