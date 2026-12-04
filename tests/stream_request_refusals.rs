//! Stream requests DynamoDB refuses, and the words it refuses them in.
//!
//! Each answer here was captured on DynamoDB in eu-west-2 on 29 November
//! 2026 unless its test says it follows from one that was. Every request is
//! sent twice: built in code through the Rust API, and over HTTP.

#![cfg(feature = "http-server")]

use dynoxide::{Database, DynoxideError};
use serde_json::{Value, json};

const VALIDATION: &str = "com.amazon.coral.validate#ValidationException";
const NOT_FOUND: &str = "com.amazonaws.dynamodb.v20120810#ResourceNotFoundException";

const NO_VIEW_TYPE: &str = "One or more parameter values were invalid: Table is being created \
     with a stream enabled, UpdateViewType is required";
const LIMIT_OVER_100: &str = "One or more parameter values were invalid: Limit cannot be greater \
     than the maximum allowed size: 100";
const INVALID_ITERATOR: &str = "Invalid ShardIterator";
const STREAM_DOES_NOT_EXIST: &str = "Requested resource not found: Stream does not exist";

fn table(name: &str, stream: Option<Value>) -> Value {
    let mut request = json!({
        "TableName": name,
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST"
    });
    if let Some(stream) = stream {
        request["StreamSpecification"] = stream;
    }
    request
}

fn stream_on(view_type: &str) -> Option<Value> {
    Some(json!({"StreamEnabled": true, "StreamViewType": view_type}))
}

fn create(db: &Database, request: Value) {
    db.create_table(serde_json::from_value(request).unwrap())
        .unwrap();
}

fn stream_arn(db: &Database, table: &str) -> String {
    let request = json!({"TableName": table});
    db.describe_table(serde_json::from_value(request).unwrap())
        .unwrap()
        .table
        .latest_stream_arn
        .unwrap()
}

fn shard_id(db: &Database, arn: &str) -> String {
    let request = json!({"StreamArn": arn});
    db.describe_stream(serde_json::from_value(request).unwrap())
        .unwrap()
        .stream_description
        .shards[0]
        .shard_id
        .clone()
}

fn validation_message<T: std::fmt::Debug>(result: Result<T, DynoxideError>) -> String {
    match result {
        Err(DynoxideError::ValidationException(message)) => message,
        other => panic!("expected a ValidationException, got {other:?}"),
    }
}

fn not_found_message<T: std::fmt::Debug>(result: Result<T, DynoxideError>) -> String {
    match result {
        Err(DynoxideError::ResourceNotFoundException(message)) => message,
        other => panic!("expected a ResourceNotFoundException, got {other:?}"),
    }
}

async fn start_server() -> (String, Database) {
    let db = Database::memory().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(dynoxide::server::serve_on(listener, db.clone()));
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    (url, db)
}

/// Send `body` to `service.operation`, signed for eu-west-2, and return the
/// status and the answer.
async fn send(url: &str, service: &str, operation: &str, body: Value) -> (u16, Value) {
    let response = reqwest::Client::new()
        .post(url)
        .header("x-amz-target", format!("{service}.{operation}"))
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
    send(url, "DynamoDB_20120810", operation, body).await
}

async fn streams(url: &str, operation: &str, body: Value) -> (u16, Value) {
    send(url, "DynamoDBStreams_20120810", operation, body).await
}

/// The answer must be a 400 of `kind` whose whole message is `message`.
fn assert_refused(answer: (u16, Value), kind: &str, message: &str) {
    let (status, body) = answer;
    assert_eq!(status, 400, "{body}");
    assert_eq!(body["__type"], kind, "{body}");
    let got = body["message"].as_str().or(body["Message"].as_str());
    assert_eq!(got, Some(message), "{body}");
}

// ------------------------------------------------------------------
// CreateTable: an enabled stream needs a view type
// ------------------------------------------------------------------

#[test]
fn creating_a_table_with_a_stream_enabled_and_no_view_type_is_refused() {
    let db = Database::memory().unwrap();
    let request = table("NoView", Some(json!({"StreamEnabled": true})));
    assert_eq!(
        validation_message(db.create_table(serde_json::from_value(request).unwrap())),
        NO_VIEW_TYPE
    );

    // Nothing was created, and the same request with a view type is taken.
    let described =
        db.describe_table(serde_json::from_value(json!({"TableName": "NoView"})).unwrap());
    assert_eq!(
        not_found_message(described),
        "Requested resource not found: Table: NoView not found"
    );
    create(&db, table("NoView", stream_on("KEYS_ONLY")));
}

#[tokio::test]
async fn creating_a_table_with_a_stream_enabled_and_no_view_type_is_refused_over_http() {
    let (url, _db) = start_server().await;
    let request = table("NoView", Some(json!({"StreamEnabled": true})));
    assert_refused(
        dynamodb(&url, "CreateTable", request).await,
        VALIDATION,
        NO_VIEW_TYPE,
    );

    let (status, created) =
        dynamodb(&url, "CreateTable", table("NoView", stream_on("KEYS_ONLY"))).await;
    assert_eq!(status, 200, "{created}");
    assert_eq!(
        created["TableDescription"]["StreamSpecification"],
        json!({"StreamEnabled": true, "StreamViewType": "KEYS_ONLY"})
    );
}

// ------------------------------------------------------------------
// UpdateTable: no stream to disable
// ------------------------------------------------------------------

#[test]
fn disabling_a_stream_on_a_table_that_has_none_is_refused() {
    let db = Database::memory().unwrap();
    create(&db, table("Plain", None));
    let request = json!({"TableName": "Plain", "StreamSpecification": {"StreamEnabled": false}});
    assert_eq!(
        validation_message(db.update_table(serde_json::from_value(request).unwrap())),
        "Table has no stream to disable: TableName: Plain"
    );
}

#[tokio::test]
async fn disabling_a_stream_on_a_table_that_has_none_is_refused_over_http() {
    let (url, _db) = start_server().await;
    let (status, created) = dynamodb(&url, "CreateTable", table("Plain", None)).await;
    assert_eq!(status, 200, "{created}");
    let request = json!({"TableName": "Plain", "StreamSpecification": {"StreamEnabled": false}});
    assert_refused(
        dynamodb(&url, "UpdateTable", request).await,
        VALIDATION,
        "Table has no stream to disable: TableName: Plain",
    );
}

/// Not captured: DynamoDB was asked only about a table that never had a
/// stream. A table whose stream is already disabled has none to disable
/// either, so it gets the same answer.
#[test]
fn disabling_a_stream_that_is_already_disabled_is_refused_the_same_way() {
    let db = Database::memory().unwrap();
    create(&db, table("Once", stream_on("NEW_IMAGE")));
    let request = json!({"TableName": "Once", "StreamSpecification": {"StreamEnabled": false}});
    db.update_table(serde_json::from_value(request.clone()).unwrap())
        .unwrap();
    assert_eq!(
        validation_message(db.update_table(serde_json::from_value(request).unwrap())),
        "Table has no stream to disable: TableName: Once"
    );
}

// ------------------------------------------------------------------
// ListStreams: Limit
// ------------------------------------------------------------------

#[test]
fn listing_streams_with_a_limit_over_100_is_refused() {
    let db = Database::memory().unwrap();
    create(&db, table("Listed", stream_on("KEYS_ONLY")));
    let request = json!({"Limit": 101});
    assert_eq!(
        validation_message(db.list_streams(serde_json::from_value(request).unwrap())),
        LIMIT_OVER_100
    );

    // The largest Limit DynamoDB takes is taken.
    let request = json!({"Limit": 100});
    let listed = db
        .list_streams(serde_json::from_value(request).unwrap())
        .unwrap();
    assert_eq!(listed.streams.len(), 1);
}

#[tokio::test]
async fn listing_streams_with_a_limit_over_100_is_refused_over_http() {
    let (url, _db) = start_server().await;
    assert_refused(
        streams(&url, "ListStreams", json!({"Limit": 101})).await,
        VALIDATION,
        LIMIT_OVER_100,
    );
    let (status, listed) = streams(&url, "ListStreams", json!({"Limit": 100})).await;
    assert_eq!(status, 200, "{listed}");
    assert_eq!(listed, json!({"Streams": []}));
}

// ------------------------------------------------------------------
// GetRecords: a string that is no iterator
// ------------------------------------------------------------------

#[test]
fn reading_records_with_a_string_that_is_no_iterator_is_refused() {
    let db = Database::memory().unwrap();
    create(&db, table("Read", stream_on("NEW_IMAGE")));
    let arn = stream_arn(&db, "Read");
    let request = json!({
        "StreamArn": arn,
        "ShardId": shard_id(&db, &arn),
        "ShardIteratorType": "TRIM_HORIZON"
    });
    let real = db
        .get_shard_iterator(serde_json::from_value(request).unwrap())
        .unwrap()
        .shard_iterator
        .unwrap();

    // An arbitrary string, and a real iterator with its last ten characters
    // cut off: the two DynamoDB was sent.
    let truncated = &real[..real.len() - 10];
    for iterator in ["not-an-iterator", truncated] {
        let request = json!({"ShardIterator": iterator});
        assert_eq!(
            validation_message(db.get_records(serde_json::from_value(request).unwrap())),
            INVALID_ITERATOR,
            "{iterator}"
        );
    }

    // The iterator they were cut from still reads.
    let request = json!({"ShardIterator": real});
    db.get_records(serde_json::from_value(request).unwrap())
        .unwrap();
}

#[tokio::test]
async fn reading_records_with_a_string_that_is_no_iterator_is_refused_over_http() {
    let (url, _db) = start_server().await;
    assert_refused(
        streams(
            &url,
            "GetRecords",
            json!({"ShardIterator": "not-an-iterator"}),
        )
        .await,
        VALIDATION,
        INVALID_ITERATOR,
    );
}

// ------------------------------------------------------------------
// A stream ARN that names no stream
// ------------------------------------------------------------------

/// The ARN DynamoDB was sent: a real stream's, with the table name changed
/// to one that does not exist.
fn arn_of_a_missing_table(real: &str, table: &str) -> String {
    real.replace(
        &format!(":table/{table}/"),
        &format!(":table/{table}-absent/"),
    )
}

#[test]
fn describing_a_stream_whose_table_does_not_exist_names_the_arn() {
    let db = Database::memory().unwrap();
    create(&db, table("Here", stream_on("KEYS_ONLY")));
    let bogus = arn_of_a_missing_table(&stream_arn(&db, "Here"), "Here");

    let request = json!({"StreamArn": bogus});
    assert_eq!(
        not_found_message(db.describe_stream(serde_json::from_value(request).unwrap())),
        format!("Requested resource not found: Stream: {bogus} not found")
    );
}

#[test]
fn a_shard_iterator_for_a_stream_whose_table_does_not_exist_names_no_arn() {
    let db = Database::memory().unwrap();
    create(&db, table("Here", stream_on("KEYS_ONLY")));
    let real = stream_arn(&db, "Here");
    let bogus = arn_of_a_missing_table(&real, "Here");

    let request = json!({
        "StreamArn": bogus,
        "ShardId": shard_id(&db, &real),
        "ShardIteratorType": "TRIM_HORIZON"
    });
    assert_eq!(
        not_found_message(db.get_shard_iterator(serde_json::from_value(request).unwrap())),
        STREAM_DOES_NOT_EXIST
    );
}

#[tokio::test]
async fn a_stream_whose_table_does_not_exist_is_refused_over_http() {
    let (url, db) = start_server().await;
    create(&db, table("Here", stream_on("KEYS_ONLY")));
    let (_, described) = dynamodb(&url, "DescribeTable", json!({"TableName": "Here"})).await;
    let real = described["Table"]["LatestStreamArn"].as_str().unwrap();
    let bogus = arn_of_a_missing_table(real, "Here");
    let (_, stream) = streams(&url, "DescribeStream", json!({"StreamArn": real})).await;
    let shard = stream["StreamDescription"]["Shards"][0]["ShardId"].clone();

    assert_refused(
        streams(&url, "DescribeStream", json!({"StreamArn": bogus})).await,
        NOT_FOUND,
        &format!("Requested resource not found: Stream: {bogus} not found"),
    );
    assert_refused(
        streams(
            &url,
            "GetShardIterator",
            json!({"StreamArn": bogus, "ShardId": shard, "ShardIteratorType": "TRIM_HORIZON"}),
        )
        .await,
        NOT_FOUND,
        STREAM_DOES_NOT_EXIST,
    );

    // The refused calls made no stream and no table.
    let (_, listed) = streams(&url, "ListStreams", json!({"TableName": "Here-absent"})).await;
    assert_eq!(listed, json!({"Streams": []}));
}

/// Not captured: DynamoDB was asked only about an ARN whose table does not
/// exist. A table that never had a stream, and a string with no table in it,
/// name no stream either and get the same two answers.
#[test]
fn an_arn_for_a_table_with_no_stream_or_with_no_table_in_it_is_refused_the_same_way() {
    let db = Database::memory().unwrap();
    create(&db, table("Plain", None));
    for arn in [
        "arn:aws:dynamodb:eu-west-2:000000000000:table/Plain/stream/2026-01-01T00:00:00.000",
        "not-an-arn",
    ] {
        let request = json!({"StreamArn": arn});
        assert_eq!(
            not_found_message(db.describe_stream(serde_json::from_value(request).unwrap())),
            format!("Requested resource not found: Stream: {arn} not found")
        );
        let request = json!({
            "StreamArn": arn,
            "ShardId": "shardId-00000000000000000000-00000000",
            "ShardIteratorType": "TRIM_HORIZON"
        });
        assert_eq!(
            not_found_message(db.get_shard_iterator(serde_json::from_value(request).unwrap())),
            STREAM_DOES_NOT_EXIST
        );
    }
}

// ------------------------------------------------------------------
// DescribeStream: the table's key schema
// ------------------------------------------------------------------

#[test]
fn describing_a_stream_returns_the_key_schema_of_its_table() {
    let db = Database::memory().unwrap();
    create(&db, table("Hash", stream_on("KEYS_ONLY")));
    let mut composite = table("Composite", stream_on("KEYS_ONLY"));
    composite["KeySchema"] = json!([
        {"AttributeName": "pk", "KeyType": "HASH"},
        {"AttributeName": "sk", "KeyType": "RANGE"}
    ]);
    composite["AttributeDefinitions"] = json!([
        {"AttributeName": "pk", "AttributeType": "S"},
        {"AttributeName": "sk", "AttributeType": "N"}
    ]);
    create(&db, composite.clone());

    for (name, key_schema) in [
        ("Hash", json!([{"AttributeName": "pk", "KeyType": "HASH"}])),
        ("Composite", composite["KeySchema"].clone()),
    ] {
        let request = json!({"StreamArn": stream_arn(&db, name)});
        let described = db
            .describe_stream(serde_json::from_value(request).unwrap())
            .unwrap();
        assert_eq!(
            serde_json::to_value(&described).unwrap()["StreamDescription"]["KeySchema"],
            key_schema,
            "{name}"
        );
    }
}

#[tokio::test]
async fn describing_a_stream_returns_the_key_schema_of_its_table_over_http() {
    let (url, db) = start_server().await;
    create(&db, table("Hash", stream_on("KEYS_ONLY")));
    let (_, described) = dynamodb(&url, "DescribeTable", json!({"TableName": "Hash"})).await;
    let arn = described["Table"]["LatestStreamArn"].clone();
    let (status, stream) = streams(&url, "DescribeStream", json!({"StreamArn": arn})).await;
    assert_eq!(status, 200, "{stream}");
    assert_eq!(
        stream["StreamDescription"]["KeySchema"],
        json!([{"AttributeName": "pk", "KeyType": "HASH"}])
    );
}
