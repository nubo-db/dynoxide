//! How long each strict timing state lasts for a client that waits it out by
//! some other route than `DescribeTable`.
//!
//! With strict timing on, a new table is `CREATING`, a deleted one
//! `DELETING`, a new index is being built and a throughput change is being
//! applied until the table has been described a set number of times. A client
//! that waits by retrying the request it was refused, or by polling the
//! table's stream, never describes the table. Each state therefore also ends
//! at the eighth other request about its table, and the request that ends it
//! is answered as though the state were over. A new table's stream reports
//! `ENABLING` while the table is `CREATING`, and describing the stream counts
//! as describing the table.
//!
//! Answers never go backwards. Once a request has been answered as though a
//! deleted table is gone, nothing reports it `DELETING` again, and once a new
//! table has been served as ready, nothing reports it `CREATING` again.

use dynoxide::Database;
use serde_json::{Value, json};

/// How many requests about a table, other than describes, a state outlasts.
/// The next one finds it over.
const SEEN_BY: usize = 7;

/// A code and message, as `(String, String)`.
type Refusal = (String, String);

fn refusal(e: dynoxide::DynoxideError) -> Refusal {
    let code = e.error_type().rsplit('#').next().unwrap().to_string();
    (code, e.to_string())
}

fn answer<T: serde::Serialize>(result: dynoxide::Result<T>) -> Result<Value, Refusal> {
    result
        .map(|r| serde_json::to_value(r).unwrap())
        .map_err(refusal)
}

fn in_use(message: String) -> Refusal {
    ("ResourceInUseException".to_string(), message)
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

fn not_found() -> Refusal {
    (
        "ResourceNotFoundException".to_string(),
        "Requested resource not found".to_string(),
    )
}

fn table_not_found(table: &str) -> Refusal {
    (
        "ResourceNotFoundException".to_string(),
        format!("Requested resource not found: Table: {table} not found"),
    )
}

fn strict() -> Database {
    Database::memory().unwrap().with_strict_timing(true)
}

/// Create an on-demand table keyed on `pk`, with a stream, and return what
/// CreateTable answered.
fn create(db: &Database, table: &str) -> Value {
    answer(
        db.create_table(
            serde_json::from_value(json!({
                "TableName": table,
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "BillingMode": "PAY_PER_REQUEST",
                "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"}
            }))
            .unwrap(),
        ),
    )
    .unwrap()["TableDescription"]
        .clone()
}

/// Create a table and describe it until it is active.
fn create_active(db: &Database, table: &str) -> Value {
    let created = create(db, table);
    describe(db, table).unwrap();
    assert_eq!(status(db, table), "ACTIVE");
    created
}

fn describe(db: &Database, table: &str) -> Result<Value, Refusal> {
    answer(db.describe_table(serde_json::from_value(json!({"TableName": table})).unwrap()))
        .map(|body| body["Table"].clone())
}

fn status(db: &Database, table: &str) -> String {
    describe(db, table).unwrap()["TableStatus"]
        .as_str()
        .unwrap()
        .to_string()
}

fn put(db: &Database, table: &str, item: Value) -> Result<Value, Refusal> {
    answer(db.put_item(serde_json::from_value(json!({"TableName": table, "Item": item})).unwrap()))
}

fn put_key(db: &Database, table: &str, pk: &str) -> Result<Value, Refusal> {
    put(db, table, json!({"pk": {"S": pk}}))
}

fn update_table(db: &Database, request: Value) -> Result<Value, Refusal> {
    answer(db.update_table(serde_json::from_value(request).unwrap()))
}

fn harmless_update(db: &Database, table: &str) -> Result<Value, Refusal> {
    update_table(
        db,
        json!({"TableName": table, "DeletionProtectionEnabled": false}),
    )
}

fn delete_table(db: &Database, table: &str) -> Result<Value, Refusal> {
    answer(db.delete_table(serde_json::from_value(json!({"TableName": table})).unwrap()))
}

fn listed(db: &Database) -> Vec<String> {
    db.list_tables(serde_json::from_value(json!({})).unwrap())
        .unwrap()
        .table_names
}

fn describe_stream(db: &Database, arn: &str) -> Result<Value, Refusal> {
    answer(db.describe_stream(serde_json::from_value(json!({"StreamArn": arn})).unwrap()))
        .map(|body| body["StreamDescription"].clone())
}

fn stream_status(db: &Database, arn: &str) -> String {
    describe_stream(db, arn).unwrap()["StreamStatus"]
        .as_str()
        .unwrap()
        .to_string()
}

fn shard_iterator(db: &Database, arn: &str, shard: &str) -> Result<Value, Refusal> {
    answer(
        db.get_shard_iterator(
            serde_json::from_value(json!({
                "StreamArn": arn,
                "ShardId": shard,
                "ShardIteratorType": "TRIM_HORIZON"
            }))
            .unwrap(),
        ),
    )
}

/// Send the same request `times` times and return every answer.
fn polled(
    times: usize,
    mut request: impl FnMut() -> Result<Value, Refusal>,
) -> Vec<Result<Value, Refusal>> {
    (0..times).map(|_| request()).collect()
}

// ── A table being created ──────────────────────────────────────────────

#[test]
fn a_new_table_polled_with_put_item_takes_the_eighth_put() {
    let db = strict();
    create(&db, "Made");
    for (n, answer) in polled(SEEN_BY, || put_key(&db, "Made", "a"))
        .iter()
        .enumerate()
    {
        assert_eq!(answer, &Err(not_found()), "put {}", n + 1);
    }
    put_key(&db, "Made", "a").unwrap();
    // Served as ready, so described as ready from now on.
    assert_eq!(status(&db, "Made"), "ACTIVE");
    assert_eq!(status(&db, "Made"), "ACTIVE");
}

#[test]
fn a_new_table_polled_with_update_table_takes_the_eighth_update() {
    let db = strict();
    create(&db, "Made");
    for answer in polled(SEEN_BY, || harmless_update(&db, "Made")) {
        assert_eq!(answer, Err(being_created("Made")));
    }
    harmless_update(&db, "Made").unwrap();
    assert_eq!(status(&db, "Made"), "ACTIVE");
}

#[test]
fn a_new_table_polled_with_delete_table_is_deleted_by_the_eighth_delete() {
    let db = strict();
    create(&db, "Made");
    for answer in polled(SEEN_BY, || delete_table(&db, "Made")) {
        assert_eq!(answer, Err(being_created("Made")));
    }
    assert_eq!(
        delete_table(&db, "Made").unwrap()["TableDescription"]["TableStatus"],
        "DELETING"
    );
}

#[test]
fn a_new_table_is_listed_at_once_and_listing_it_leaves_it_creating() {
    let db = strict();
    create(&db, "Made");
    for _ in 0..10 {
        assert_eq!(listed(&db), ["Made"]);
    }
    assert_eq!(status(&db, "Made"), "CREATING");
}

// DynamoDB's API reference gives ENABLING as the state of a stream that is
// being enabled. A stream asked for in CreateTable is enabled with its table,
// so it is ENABLING for as long as the table is CREATING. Not captured.
#[test]
fn a_new_tables_stream_is_enabling_until_the_table_is_active() {
    let db = strict();
    let created = create(&db, "Made");
    let arn = created["LatestStreamArn"].as_str().unwrap();

    assert_eq!(stream_status(&db, arn), "ENABLING");
    // Describing the stream counts as describing the table: this is the
    // second describe.
    assert_eq!(stream_status(&db, arn), "ENABLED");
    put_key(&db, "Made", "a").unwrap();
    assert_eq!(status(&db, "Made"), "ACTIVE");
    assert_eq!(stream_status(&db, arn), "ENABLED");
}

#[test]
fn a_client_that_describes_the_table_once_and_then_waits_on_the_stream_can_write() {
    let db = strict();
    let created = create(&db, "Made");
    let arn = created["LatestStreamArn"].as_str().unwrap();
    assert_eq!(status(&db, "Made"), "CREATING");

    let stream = describe_stream(&db, arn).unwrap();
    assert_eq!(stream["StreamStatus"], "ENABLED");
    let shard = stream["Shards"][0]["ShardId"].as_str().unwrap();
    shard_iterator(&db, arn, shard).unwrap();
    put_key(&db, "Made", "a").unwrap();
    assert_eq!(status(&db, "Made"), "ACTIVE");
}

// A stream that hands out an iterator is being served as ready, so its table
// is too, even when the stream was only described once.
#[test]
fn reading_the_stream_of_a_new_table_ends_its_creation() {
    let db = strict();
    let created = create(&db, "Made");
    let arn = created["LatestStreamArn"].as_str().unwrap();

    let stream = describe_stream(&db, arn).unwrap();
    assert_eq!(stream["StreamStatus"], "ENABLING");
    let shard = stream["Shards"][0]["ShardId"].as_str().unwrap();
    shard_iterator(&db, arn, shard).unwrap();

    put_key(&db, "Made", "a").unwrap();
    assert_eq!(status(&db, "Made"), "ACTIVE");
    assert_eq!(stream_status(&db, arn), "ENABLED");
}

// Tags and time to live take a table that is being created as they take an
// active one. Having been served, the table is not reported CREATING again.
/// A request sent with a table's ARN.
type ByArn = fn(&Database, &str);

#[test]
fn a_request_served_as_on_an_active_table_ends_its_creation() {
    let served: [(&str, ByArn); 3] = [
        ("TagResource", |db, arn| {
            db.tag_resource(
                serde_json::from_value(json!({
                    "ResourceArn": arn,
                    "Tags": [{"Key": "k", "Value": "v"}]
                }))
                .unwrap(),
            )
            .unwrap();
        }),
        ("ListTagsOfResource", |db, arn| {
            db.list_tags_of_resource(serde_json::from_value(json!({"ResourceArn": arn})).unwrap())
                .unwrap();
        }),
        ("DescribeTimeToLive", |db, _| {
            db.describe_time_to_live(serde_json::from_value(json!({"TableName": "Made"})).unwrap())
                .unwrap();
        }),
    ];
    for (route, request) in served {
        let db = strict();
        let created = create(&db, "Made");
        request(&db, created["TableArn"].as_str().unwrap());
        assert_eq!(status(&db, "Made"), "ACTIVE", "after {route}");
        put_key(&db, "Made", "a").unwrap();
    }
}

// ── A table being deleted ──────────────────────────────────────────────

// Once a request has been told the table is not there, a describe says so
// too. The first PutItem after DeleteTable is refused as for a missing table.
#[test]
fn a_deleted_table_refused_to_an_item_request_is_not_described_again() {
    let db = strict();
    create_active(&db, "Gone");
    delete_table(&db, "Gone").unwrap();

    assert_eq!(put_key(&db, "Gone", "a"), Err(not_found()));
    assert_eq!(describe(&db, "Gone"), Err(table_not_found("Gone")));
    assert_eq!(delete_table(&db, "Gone"), Err(table_not_found("Gone")));
}

/// A deleted table's stream outlives it and is described as DISABLED, but the
/// describe is still a request about the table, and lets its name go.
#[test]
fn a_deleted_table_not_found_by_update_table_or_whose_stream_is_described_is_not_described_again() {
    let db = strict();
    let arn = create_active(&db, "Gone")["LatestStreamArn"]
        .as_str()
        .unwrap()
        .to_string();
    delete_table(&db, "Gone").unwrap();
    assert_eq!(harmless_update(&db, "Gone"), Err(table_not_found("Gone")));
    assert_eq!(describe(&db, "Gone"), Err(table_not_found("Gone")));

    create_active(&db, "Gone");
    delete_table(&db, "Gone").unwrap();
    assert_eq!(stream_status(&db, &arn), "DISABLED");
    assert_eq!(describe(&db, "Gone"), Err(table_not_found("Gone")));
}

fn list_streams(db: &Database, table: &str) -> Value {
    answer(db.list_streams(serde_json::from_value(json!({"TableName": table})).unwrap())).unwrap()
}

/// A deleted table's stream is still listed, and the listing is a request
/// about the table, which lets its name go.
#[test]
fn a_deleted_table_whose_streams_are_listed_is_not_described_again() {
    let db = strict();
    create_active(&db, "Gone");
    delete_table(&db, "Gone").unwrap();

    let streams = list_streams(&db, "Gone")["Streams"].clone();
    assert_eq!(streams.as_array().map(Vec::len), Some(1));
    assert_eq!(streams[0]["TableName"], "Gone");
    assert_eq!(describe(&db, "Gone"), Err(table_not_found("Gone")));
}

#[test]
fn a_new_table_polled_with_list_streams_is_active_after_the_eighth() {
    let db = strict();
    create(&db, "Made");
    for _ in 0..=SEEN_BY {
        assert_eq!(list_streams(&db, "Made")["Streams"][0]["TableName"], "Made");
    }
    assert_eq!(status(&db, "Made"), "ACTIVE");
}

#[test]
fn a_deleted_table_left_out_of_list_tables_is_not_described_again() {
    let db = strict();
    create_active(&db, "Gone");
    create_active(&db, "Kept");
    delete_table(&db, "Gone").unwrap();

    assert_eq!(listed(&db), ["Kept"]);
    assert_eq!(describe(&db, "Gone"), Err(table_not_found("Gone")));
    assert_eq!(delete_table(&db, "Gone"), Err(table_not_found("Gone")));
}

#[test]
fn a_deleted_table_polled_with_delete_table_is_gone_at_the_eighth_delete() {
    let db = strict();
    create_active(&db, "Gone");
    delete_table(&db, "Gone").unwrap();
    for answer in polled(SEEN_BY, || delete_table(&db, "Gone")) {
        assert_eq!(answer, Err(being_deleted("Gone")));
    }
    assert_eq!(delete_table(&db, "Gone"), Err(table_not_found("Gone")));
    assert_eq!(describe(&db, "Gone"), Err(table_not_found("Gone")));
}

// The order the Parity suite relies on: the describe that reports DELETING
// leaves a second delete refused.
#[test]
fn a_deleted_table_described_once_still_refuses_a_second_delete() {
    let db = strict();
    create_active(&db, "Gone");
    delete_table(&db, "Gone").unwrap();
    assert_eq!(status(&db, "Gone"), "DELETING");
    assert_eq!(delete_table(&db, "Gone"), Err(being_deleted("Gone")));
    assert_eq!(describe(&db, "Gone"), Err(table_not_found("Gone")));
}

fn try_create(db: &Database, table: &str) -> Result<Value, Refusal> {
    answer(
        db.create_table(
            serde_json::from_value(json!({
                "TableName": table,
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "BillingMode": "PAY_PER_REQUEST"
            }))
            .unwrap(),
        ),
    )
}

// CreateTable of a name whose table is DELETING is refused, makes no table,
// and leaves the old one DELETING.
#[test]
fn a_create_of_a_deleted_tables_name_is_refused_while_it_is_deleting() {
    let db = strict();
    create_active(&db, "Gone");
    delete_table(&db, "Gone").unwrap();

    assert_eq!(
        try_create(&db, "Gone"),
        Err(in_use("Table already exists: Gone".to_string()))
    );
    assert_eq!(status(&db, "Gone"), "DELETING");
    assert_eq!(describe(&db, "Gone"), Err(table_not_found("Gone")));
    assert_eq!(
        try_create(&db, "Gone").unwrap()["TableDescription"]["TableStatus"],
        "CREATING"
    );
}

#[test]
fn with_strict_timing_off_a_deleted_tables_name_can_be_used_at_once() {
    let db = Database::memory().unwrap();
    create(&db, "Gone");
    delete_table(&db, "Gone").unwrap();
    assert!(try_create(&db, "Gone").is_ok());
    assert_eq!(status(&db, "Gone"), "ACTIVE");
}

// ── An index being built ───────────────────────────────────────────────

const INDEX: &str = "by-gk";

/// An active table with one item under `gk`, and a new index on `gk` being
/// built.
fn building() -> Database {
    let db = strict();
    create_active(&db, "Built");
    put(&db, "Built", json!({"pk": {"S": "a"}, "gk": {"S": "g"}})).unwrap();
    let announced = update_table(&db, create_index_request()).unwrap();
    assert_eq!(
        announced["TableDescription"]["GlobalSecondaryIndexes"][0]["IndexStatus"],
        "CREATING"
    );
    db
}

fn create_index_request() -> Value {
    json!({
        "TableName": "Built",
        "AttributeDefinitions": [{"AttributeName": "gk", "AttributeType": "S"}],
        "GlobalSecondaryIndexUpdates": [{"Create": {
            "IndexName": INDEX,
            "KeySchema": [{"AttributeName": "gk", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"}
        }}]
    })
}

fn query_index(db: &Database) -> Result<Value, Refusal> {
    answer(
        db.query(
            serde_json::from_value(json!({
                "TableName": "Built",
                "IndexName": INDEX,
                "KeyConditionExpression": "gk = :g",
                "ExpressionAttributeValues": {":g": {"S": "g"}}
            }))
            .unwrap(),
        ),
    )
}

fn index_status(db: &Database) -> Value {
    describe(db, "Built").unwrap()["GlobalSecondaryIndexes"][0]["IndexStatus"].clone()
}

#[test]
fn an_index_polled_with_query_serves_the_eighth_query() {
    let db = building();
    for answer in polled(SEEN_BY, || query_index(&db)) {
        assert_eq!(answer.unwrap_err().0, "ValidationException");
    }
    assert_eq!(query_index(&db).unwrap()["Count"], 1);
    assert_eq!(index_status(&db), "ACTIVE");
}

#[test]
fn an_index_polled_with_update_table_takes_the_eighth_update() {
    let db = building();
    for answer in polled(SEEN_BY, || update_table(&db, create_index_request())) {
        assert_eq!(answer.unwrap_err().0, "ResourceInUseException");
    }
    // The index is built, so asking for it again is now a duplicate.
    assert_eq!(
        update_table(&db, create_index_request()),
        Err((
            "ValidationException".to_string(),
            "Attempting to create an index which already exists".to_string()
        ))
    );
    assert_eq!(index_status(&db), "ACTIVE");
}

#[test]
fn an_index_polled_with_delete_table_lets_the_eighth_delete_through() {
    let db = building();
    for answer in polled(SEEN_BY, || delete_table(&db, "Built")) {
        assert_eq!(answer.unwrap_err().0, "ResourceInUseException");
    }
    assert_eq!(
        delete_table(&db, "Built").unwrap()["TableDescription"]["TableStatus"],
        "DELETING"
    );
}

// Any request about the table counts, whatever it is: here a write of a key
// of the wrong type, which the index takes while it is being built and
// refuses once it is active.
#[test]
fn an_index_build_ends_at_the_eighth_request_of_any_kind() {
    let db = building();
    let wrong_type = |pk: &str| put(&db, "Built", json!({"pk": {"S": pk}, "gk": {"N": "1"}}));
    for n in 0..SEEN_BY {
        wrong_type(&format!("during-{n}")).unwrap();
    }
    assert_eq!(wrong_type("after").unwrap_err().0, "ValidationException");
    assert_eq!(index_status(&db), "ACTIVE");
}

// A request that names several items of one table counts once. The table is
// active during a build, so every item of these is looked up.
#[test]
fn a_transaction_or_batch_counts_once_however_many_items_name_the_table() {
    let db = building();
    let transact = || {
        answer(
            db.transact_write_items(
                serde_json::from_value(json!({"TransactItems": [
                    {"Put": {"TableName": "Built", "Item": {"pk": {"S": "t1"}}}},
                    {"Put": {"TableName": "Built", "Item": {"pk": {"S": "t2"}}}},
                    {"Put": {"TableName": "Built", "Item": {"pk": {"S": "t3"}}}}
                ]}))
                .unwrap(),
            ),
        )
    };
    let batch = || {
        answer(
            db.batch_write_item(
                serde_json::from_value(json!({"RequestItems": {"Built": [
                    {"PutRequest": {"Item": {"pk": {"S": "b1"}}}},
                    {"PutRequest": {"Item": {"pk": {"S": "b2"}}}},
                    {"PutRequest": {"Item": {"pk": {"S": "b3"}}}}
                ]}}))
                .unwrap(),
            ),
        )
    };
    for n in 0..SEEN_BY {
        let answer = if n % 2 == 0 { transact() } else { batch() };
        assert!(answer.is_ok(), "request {}: {answer:?}", n + 1);
    }
    // Seven requests in, the build is still under way: the first describe
    // sees it, and the eighth request is served from the finished index.
    assert_eq!(index_status(&db), "CREATING");
    assert_eq!(query_index(&db).unwrap()["Count"], 1);
}

#[test]
fn requests_about_another_table_leave_an_index_being_built() {
    let db = building();
    create_active(&db, "Other");
    for _ in 0..10 {
        put_key(&db, "Other", "a").unwrap();
    }
    assert_eq!(index_status(&db), "CREATING");
}

// ── A throughput change being applied ──────────────────────────────────

fn throughput(db: &Database, units: u32) -> Result<Value, Refusal> {
    update_table(
        db,
        json!({
            "TableName": "Paid",
            "ProvisionedThroughput": {"ReadCapacityUnits": units, "WriteCapacityUnits": units}
        }),
    )
}

/// Create the provisioned table `Paid` and return what CreateTable answered.
fn create_paid(db: &Database) -> Value {
    answer(
        db.create_table(
            serde_json::from_value(json!({
                "TableName": "Paid",
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}
            }))
            .unwrap(),
        ),
    )
    .unwrap()["TableDescription"]
        .clone()
}

#[test]
fn a_throughput_change_polled_with_update_table_takes_the_eighth_change() {
    let db = strict();
    create_paid(&db);
    describe(&db, "Paid").unwrap();
    assert_eq!(status(&db, "Paid"), "ACTIVE");

    throughput(&db, 3).unwrap();
    for answer in polled(SEEN_BY, || throughput(&db, 5)) {
        assert_eq!(
            answer,
            Err(in_use(
                "Attempt to change a resource which is still in use: Table IOPS are currently \
                 being updated. Table: Paid"
                    .to_string()
            ))
        );
    }
    assert_eq!(
        throughput(&db, 5).unwrap()["TableDescription"]["TableStatus"],
        "UPDATING"
    );
}

fn being_updated(table: &str) -> Refusal {
    in_use(format!(
        "Attempt to change a resource which is still in use: Table: {table} is in the process \
         of being updated."
    ))
}

// DeleteTable while a 1/1 table is being changed to 2/2 is refused, and the
// table is still there to describe.
#[test]
fn a_delete_while_a_throughput_change_is_applied_is_refused() {
    let db = strict();
    create_paid(&db);
    describe(&db, "Paid").unwrap();
    assert_eq!(status(&db, "Paid"), "ACTIVE");
    assert_eq!(
        throughput(&db, 2).unwrap()["TableDescription"]["TableStatus"],
        "UPDATING"
    );
    assert_eq!(delete_table(&db, "Paid"), Err(being_updated("Paid")));
    assert_eq!(status(&db, "Paid"), "ACTIVE");
    assert_eq!(
        delete_table(&db, "Paid").unwrap()["TableDescription"]["TableStatus"],
        "DELETING"
    );
}

#[test]
fn with_strict_timing_off_a_delete_after_a_throughput_change_is_accepted() {
    let db = Database::memory().unwrap();
    create_paid(&db);
    throughput(&db, 2).unwrap();
    assert!(delete_table(&db, "Paid").is_ok());
}

// A delete sent again while a throughput change is applied gets through at
// the eighth, and a new table of the same name, once it is served as ready,
// takes a throughput change at once.
#[test]
fn a_throughput_change_holds_a_delete_off_until_the_eighth_and_not_a_new_table() {
    let db = strict();
    create_paid(&db);
    describe(&db, "Paid").unwrap();
    assert_eq!(status(&db, "Paid"), "ACTIVE");
    throughput(&db, 6).unwrap();
    for answer in polled(SEEN_BY, || delete_table(&db, "Paid")) {
        assert_eq!(answer, Err(being_updated("Paid")));
    }
    delete_table(&db, "Paid").unwrap();
    describe(&db, "Paid").unwrap();
    assert_eq!(describe(&db, "Paid"), Err(table_not_found("Paid")));

    let arn = create_paid(&db)["TableArn"].as_str().unwrap().to_string();
    db.tag_resource(
        serde_json::from_value(json!({"ResourceArn": arn, "Tags": [{"Key": "k", "Value": "v"}]}))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        throughput(&db, 7).unwrap()["TableDescription"]["TableStatus"],
        "UPDATING"
    );
}

// ── Over the wire ──────────────────────────────────────────────────────

#[cfg(feature = "http-server")]
mod over_http {
    use super::*;

    async fn start_server() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            dynoxide::server::serve_on(listener, strict()).await;
        });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        url
    }

    async fn send(url: &str, target: &str, body: Value) -> (u16, Value) {
        let response = reqwest::Client::new()
            .post(url)
            .header("x-amz-target", target)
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

    async fn dynamodb(url: &str, operation: &str, body: Value) -> (u16, Value) {
        send(url, &format!("DynamoDB_20120810.{operation}"), body).await
    }

    async fn streams(url: &str, operation: &str, body: Value) -> (u16, Value) {
        send(url, &format!("DynamoDBStreams_20120810.{operation}"), body).await
    }

    // CreateTable with a stream, one describe, then a wait on the stream
    // before the first write.
    #[tokio::test]
    async fn a_wire_client_that_waits_on_the_stream_can_write() {
        let url = start_server().await;
        let (status, created) = dynamodb(
            &url,
            "CreateTable",
            json!({
                "TableName": "Wire",
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "BillingMode": "PAY_PER_REQUEST",
                "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"}
            }),
        )
        .await;
        assert_eq!(status, 200);
        let arn = created["TableDescription"]["LatestStreamArn"].clone();
        let (_, described) = dynamodb(&url, "DescribeTable", json!({"TableName": "Wire"})).await;
        assert_eq!(described["Table"]["TableStatus"], "CREATING");

        let (status, stream) = streams(&url, "DescribeStream", json!({"StreamArn": arn})).await;
        assert_eq!(status, 200);
        let shard = stream["StreamDescription"]["Shards"][0]["ShardId"].clone();
        let (status, _) = streams(
            &url,
            "GetShardIterator",
            json!({"StreamArn": arn, "ShardId": shard, "ShardIteratorType": "TRIM_HORIZON"}),
        )
        .await;
        assert_eq!(status, 200);

        let (status, body) = dynamodb(
            &url,
            "PutItem",
            json!({"TableName": "Wire", "Item": {"pk": {"S": "a"}}}),
        )
        .await;
        assert_eq!(status, 200, "{body}");
    }

    // DeleteTable, PutItem until it is refused, then DescribeTable.
    #[tokio::test]
    async fn a_wire_client_told_a_deleted_table_is_gone_is_told_so_again() {
        let url = start_server().await;
        let name = json!({"TableName": "Wire"});
        dynamodb(
            &url,
            "CreateTable",
            json!({
                "TableName": "Wire",
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "BillingMode": "PAY_PER_REQUEST"
            }),
        )
        .await;
        dynamodb(&url, "DescribeTable", name.clone()).await;
        dynamodb(&url, "DescribeTable", name.clone()).await;
        let (status, _) = dynamodb(&url, "DeleteTable", name.clone()).await;
        assert_eq!(status, 200);

        let (status, body) = dynamodb(
            &url,
            "PutItem",
            json!({"TableName": "Wire", "Item": {"pk": {"S": "a"}}}),
        )
        .await;
        assert_eq!(status, 400);
        assert_eq!(body["message"], "Requested resource not found");

        let (status, body) = dynamodb(&url, "DescribeTable", name).await;
        assert_eq!(status, 400);
        assert_eq!(
            body["__type"],
            "com.amazonaws.dynamodb.v20120810#ResourceNotFoundException"
        );
        assert_eq!(
            body["message"],
            "Requested resource not found: Table: Wire not found"
        );
    }
}
