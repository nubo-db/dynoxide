//! GetShardIterator with `ShardIteratorType` `AT_TIMESTAMP`.
//!
//! Every answer here was captured on DynamoDB in eu-west-2 and us-west-2 on
//! 2 December 2026, identical in both regions and on repeats, unless its test
//! says it is an inference. The typed tests read time from a `ManualClock`,
//! so each record's write instant is known to the millisecond.

use std::time::Duration;

use dynoxide::storage_backend::ManualClock;
use dynoxide::{Database, DynoxideError};
use serde_json::{Value, json};

/// Seconds since the epoch the clock starts at, so that `1` and `1.5` are
/// long before any stream.
const BASE: u64 = 1_800_000_000;

const NO_TIMESTAMP: &str = "One or more parameter values were invalid: Valid timestamp must be \
     provided when the iterator type is AT_TIMESTAMP";
const IN_THE_FUTURE: &str = "One or more parameter values were invalid: Timestamp parameter \
     cannot be greater than the current timestamp";
const TIMESTAMP_NOT_WANTED: &str = "One or more parameter values were invalid: Timestamp should \
     not be passed for this iterator type";
const SEQUENCE_NUMBER_NOT_WANTED: &str = "One or more parameter values were invalid: \
     SequenceNumber should not be passed for this iterator type";
const ITERATOR_TYPE_ENUM: &str = "1 validation error detected: Value at 'shardIteratorType' \
     failed to satisfy constraint: Member must satisfy enum value set: [AFTER_SEQUENCE_NUMBER, \
     LATEST, AT_TIMESTAMP, AT_SEQUENCE_NUMBER, TRIM_HORIZON]";

fn from<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

/// A database on a manual clock at `BASE`, with a hash-key table `Events`
/// whose stream shows new images.
fn database() -> (Database, ManualClock) {
    let clock = ManualClock::new(BASE);
    let db = Database::memory_with_clock(clock.arc()).unwrap();
    db.create_table(from(json!({
        "TableName": "Events",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST",
        "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"}
    })))
    .unwrap();
    (db, clock)
}

/// Put one item to `Events` whose `v` is `value`, under one key, so every
/// record lands in the one shard.
fn put(db: &Database, value: &str) {
    db.put_item(from(json!({
        "TableName": "Events",
        "Item": {"pk": {"S": "r"}, "v": {"S": value}}
    })))
    .unwrap();
}

/// Move `clock` to `BASE` plus `millis` milliseconds.
fn at(clock: &ManualClock, millis: u64) {
    clock.set(BASE);
    clock.tick(Duration::from_millis(millis));
}

fn stream_arn(db: &Database) -> String {
    db.describe_table(from(json!({"TableName": "Events"})))
        .unwrap()
        .table
        .latest_stream_arn
        .unwrap()
}

fn shard_id(db: &Database, arn: &str) -> String {
    db.describe_stream(from(json!({"StreamArn": arn})))
        .unwrap()
        .stream_description
        .shards[0]
        .shard_id
        .clone()
}

/// GetShardIterator on the table's latest stream with `body` added.
fn iterator(db: &Database, body: Value) -> Result<String, DynoxideError> {
    iterator_on(db, &stream_arn(db), body)
}

fn iterator_on(db: &Database, arn: &str, body: Value) -> Result<String, DynoxideError> {
    let mut request = json!({"StreamArn": arn, "ShardId": shard_id(db, arn)});
    for (key, value) in body.as_object().unwrap() {
        request[key] = value.clone();
    }
    db.get_shard_iterator(from(request))
        .map(|response| response.shard_iterator.unwrap())
}

/// The `v` of each record one GetRecords call returns, and whether it gave
/// a next iterator.
fn read(db: &Database, iterator: &str) -> (Vec<String>, Option<String>) {
    let page = db
        .get_records(from(json!({"ShardIterator": iterator})))
        .unwrap();
    let values = page
        .records
        .iter()
        .map(|record| {
            let image = record.dynamodb.new_image.as_ref().unwrap();
            let value = serde_json::to_value(&image["v"]).unwrap();
            value["S"].as_str().unwrap().to_string()
        })
        .collect();
    (values, page.next_shard_iterator)
}

/// What one GetRecords call returns from an AT_TIMESTAMP iterator at
/// `timestamp` on the latest stream.
fn read_at(db: &Database, timestamp: f64) -> (Vec<String>, bool) {
    let it = iterator(
        db,
        json!({"ShardIteratorType": "AT_TIMESTAMP", "Timestamp": timestamp}),
    )
    .unwrap_or_else(|e| panic!("{timestamp}: {e:?}"));
    let (values, next) = read(db, &it);
    (values, next.is_some())
}

fn validation_message(result: Result<String, DynoxideError>) -> String {
    match result {
        Err(DynoxideError::ValidationException(message)) => message,
        other => panic!("expected a ValidationException, got {other:?}"),
    }
}

/// Four records, written at `BASE` plus 100.200, 100.700, 105.000 and
/// 110.400 seconds, with the clock left at the last.
fn four_records() -> (Database, ManualClock) {
    let (db, clock) = database();
    for (millis, value) in [
        (100_200, "a"),
        (100_700, "b"),
        (105_000, "c"),
        (110_400, "d"),
    ] {
        at(&clock, millis);
        put(&db, value);
    }
    (db, clock)
}

fn t(seconds: f64) -> f64 {
    BASE as f64 + seconds
}

#[test]
fn an_iterator_at_a_time_starts_at_the_first_record_written_at_or_after_it() {
    let (db, _clock) = four_records();
    // DynamoDB compares with the record's write instant, not with the second
    // its ApproximateCreationDateTime shows: a time later in the same second
    // than a record's write does not return it.
    for (seconds, first) in [
        (100.0, "a"),
        (100.2, "a"),
        (100.201, "b"),
        (100.7, "b"),
        (100.701, "c"),
        (105.0, "c"),
        (110.4, "d"),
    ] {
        let (values, next) = read_at(&db, t(seconds));
        assert_eq!(values.first().map(String::as_str), Some(first), "{seconds}");
        assert_eq!(values.last().map(String::as_str), Some("d"), "{seconds}");
        assert!(next, "{seconds}");
    }
}

#[test]
fn every_record_reports_the_second_it_was_written_in() {
    let (db, _clock) = four_records();
    let it = iterator(&db, json!({"ShardIteratorType": "TRIM_HORIZON"})).unwrap();
    let page = db.get_records(from(json!({"ShardIterator": it}))).unwrap();
    let seconds: Vec<f64> = page
        .records
        .iter()
        .map(|record| record.dynamodb.approximate_creation_date_time)
        .collect();
    assert_eq!(seconds, [t(100.0), t(100.0), t(105.0), t(110.0)]);
}

#[test]
fn a_record_written_in_the_last_half_millisecond_of_a_second_reports_that_second() {
    let (db, clock) = database();
    clock.set(BASE);
    clock.tick(Duration::from_micros(999_700));
    put(&db, "a");
    let it = iterator(&db, json!({"ShardIteratorType": "TRIM_HORIZON"})).unwrap();
    let page = db.get_records(from(json!({"ShardIterator": it}))).unwrap();
    let seconds: Vec<f64> = page
        .records
        .iter()
        .map(|record| record.dynamodb.approximate_creation_date_time)
        .collect();
    assert_eq!(seconds, [t(0.0)]);
}

#[test]
fn a_time_after_the_last_record_of_an_enabled_stream_reads_the_next_record_written() {
    let (db, clock) = four_records();
    // A time just after the last record, inside the second of allowance.
    let it = iterator(
        &db,
        json!({"ShardIteratorType": "AT_TIMESTAMP", "Timestamp": t(110.401)}),
    )
    .unwrap();
    let (values, next) = read(&db, &it);
    assert!(values.is_empty());
    let next = next.expect("an enabled stream gives a next iterator");
    at(&clock, 120_000);
    put(&db, "e");
    let (values, _) = read(&db, &next);
    assert_eq!(values, ["e"]);
}

#[test]
fn a_time_before_the_first_record_starts_where_trim_horizon_does() {
    let (db, _clock) = four_records();
    let it = iterator(&db, json!({"ShardIteratorType": "TRIM_HORIZON"})).unwrap();
    let everything = read(&db, &it).0;
    assert_eq!(everything, ["a", "b", "c", "d"]);
    for timestamp in [1.0, 1.5, 1e9, t(0.0), t(99.999)] {
        assert_eq!(
            read_at(&db, timestamp),
            (everything.clone(), true),
            "{timestamp}"
        );
    }
}

#[test]
fn a_disabled_stream_reads_from_the_time_to_its_end_and_gives_no_next_iterator() {
    let (db, clock) = database();
    at(&clock, 100_000);
    put(&db, "b1");
    at(&clock, 104_000);
    put(&db, "b2");
    let arn = stream_arn(&db);
    at(&clock, 110_000);
    db.update_table(from(json!({
        "TableName": "Events",
        "StreamSpecification": {"StreamEnabled": false}
    })))
    .unwrap();
    let read_closed = |body: Value| {
        let it = iterator_on(&db, &arn, body).unwrap();
        read(&db, &it)
    };
    let at_time = |seconds: f64| {
        read_closed(json!({"ShardIteratorType": "AT_TIMESTAMP", "Timestamp": t(seconds)}))
    };
    let both = vec!["b1".to_string(), "b2".to_string()];
    assert_eq!(at_time(50.0), (both.clone(), None));
    assert_eq!(at_time(100.0), (both.clone(), None));
    assert_eq!(at_time(104.0), (vec!["b2".to_string()], None));
    assert_eq!(at_time(104.001), (vec![], None));
    assert_eq!(at_time(109.0), (vec![], None));
    assert_eq!(
        read_closed(json!({"ShardIteratorType": "TRIM_HORIZON"})),
        (both, None)
    );
}

#[test]
fn an_iterator_on_an_earlier_stream_reads_only_that_streams_records() {
    let (db, clock) = database();
    at(&clock, 100_000);
    put(&db, "old");
    let old_arn = stream_arn(&db);
    at(&clock, 101_000);
    db.update_table(from(json!({
        "TableName": "Events",
        "StreamSpecification": {"StreamEnabled": false}
    })))
    .unwrap();
    at(&clock, 102_000);
    db.update_table(from(json!({
        "TableName": "Events",
        "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"}
    })))
    .unwrap();
    at(&clock, 103_000);
    put(&db, "new");
    let new_arn = stream_arn(&db);
    assert_ne!(old_arn, new_arn);

    let read_on = |arn: &str| {
        let it = iterator_on(
            &db,
            arn,
            json!({"ShardIteratorType": "AT_TIMESTAMP", "Timestamp": 1}),
        )
        .unwrap();
        let (values, next) = read(&db, &it);
        (values, next.is_some())
    };
    assert_eq!(read_on(&old_arn), (vec!["old".to_string()], false));
    assert_eq!(read_on(&new_arn), (vec!["new".to_string()], true));
}

#[test]
fn a_clock_set_back_leaves_the_iterator_at_the_first_record_in_sequence_order() {
    let (db, clock) = database();
    at(&clock, 200_000);
    put(&db, "first");
    // The clock goes back before the next write, so a later record holds an
    // earlier time.
    at(&clock, 150_000);
    put(&db, "earlier time");
    at(&clock, 210_000);
    put(&db, "third");
    // Written at or after 160: the first and third records. The iterator
    // starts at the first, and reads on in sequence order from there.
    assert_eq!(read_at(&db, t(160.0)).0, ["first", "earlier time", "third"]);
    // Written at or after 205: only the third.
    assert_eq!(read_at(&db, t(205.0)).0, ["third"]);
}

#[test]
fn a_missing_zero_or_negative_timestamp_is_refused_as_missing() {
    let (db, _clock) = four_records();
    let refused = |body: Value| validation_message(iterator(&db, body));
    assert_eq!(
        refused(json!({"ShardIteratorType": "AT_TIMESTAMP"})),
        NO_TIMESTAMP
    );
    for timestamp in [json!(null), json!(0), json!(-1), json!(-0.5)] {
        assert_eq!(
            refused(json!({"ShardIteratorType": "AT_TIMESTAMP", "Timestamp": timestamp})),
            NO_TIMESTAMP,
            "{timestamp}"
        );
    }
    // Also when a SequenceNumber comes with it.
    assert_eq!(
        refused(json!({
            "ShardIteratorType": "AT_TIMESTAMP",
            "SequenceNumber": "100000000000000000000"
        })),
        NO_TIMESTAMP
    );
}

#[test]
fn a_timestamp_more_than_a_second_ahead_of_the_clock_is_refused() {
    let (db, clock) = four_records();
    at(&clock, 200_000);
    // DynamoDB accepted 1 second ahead and refused 2; the allowance of
    // exactly 1 second is an inference.
    assert!(
        iterator(
            &db,
            json!({"ShardIteratorType": "AT_TIMESTAMP", "Timestamp": t(201.0)})
        )
        .is_ok()
    );
    for timestamp in [t(201.001), t(202.0), t(260.0), t(200.0) * 1000.0] {
        assert_eq!(
            validation_message(iterator(
                &db,
                json!({"ShardIteratorType": "AT_TIMESTAMP", "Timestamp": timestamp})
            )),
            IN_THE_FUTURE,
            "{timestamp}"
        );
    }
}

#[test]
fn a_timestamp_with_another_iterator_type_is_refused() {
    let (db, _clock) = four_records();
    for (kind, sequence_number) in [
        ("TRIM_HORIZON", None),
        ("LATEST", None),
        ("AT_SEQUENCE_NUMBER", Some("100000000000000000001")),
        ("AFTER_SEQUENCE_NUMBER", Some("100000000000000000001")),
    ] {
        for timestamp in [t(100.0), t(900.0)] {
            let mut body = json!({"ShardIteratorType": kind, "Timestamp": timestamp});
            if let Some(number) = sequence_number {
                body["SequenceNumber"] = json!(number);
            }
            assert_eq!(
                validation_message(iterator(&db, body)),
                TIMESTAMP_NOT_WANTED,
                "{kind}"
            );
        }
    }
}

#[test]
fn a_sequence_number_with_at_timestamp_is_refused() {
    let (db, _clock) = four_records();
    assert_eq!(
        validation_message(iterator(
            &db,
            json!({
                "ShardIteratorType": "AT_TIMESTAMP",
                "Timestamp": t(100.0),
                "SequenceNumber": "100000000000000000000"
            })
        )),
        SEQUENCE_NUMBER_NOT_WANTED
    );
}

#[test]
fn an_unknown_iterator_type_is_refused_with_the_enum_dynamodb_lists() {
    let (db, _clock) = four_records();
    for kind in ["AT_TIME", "at_timestamp", ""] {
        assert_eq!(
            validation_message(iterator(
                &db,
                json!({"ShardIteratorType": kind, "Timestamp": t(100.0)})
            )),
            ITERATOR_TYPE_ENUM,
            "{kind}"
        );
    }
}

#[cfg(feature = "http-server")]
mod over_http {
    use super::*;

    const SERIALIZATION: &str = "com.amazon.coral.service#SerializationException";
    const VALIDATION: &str = "com.amazon.coral.validate#ValidationException";

    async fn start_server() -> (String, Database) {
        let db = Database::memory().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(dynoxide::server::serve_on(listener, db.clone()));
        tokio::time::sleep(Duration::from_millis(50)).await;
        (url, db)
    }

    async fn send(url: &str, service: &str, operation: &str, body: &str) -> (u16, Value) {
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

    async fn streams(url: &str, operation: &str, body: &str) -> (u16, Value) {
        send(url, "DynamoDBStreams_20120810", operation, body).await
    }

    /// A table with a stream and one record, and its stream's ARN and shard.
    async fn one_record(url: &str) -> (String, String) {
        let create = json!({
            "TableName": "Events",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST",
            "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"}
        });
        let (status, table) =
            send(url, "DynamoDB_20120810", "CreateTable", &create.to_string()).await;
        assert_eq!(status, 200, "{table}");
        let put = json!({"TableName": "Events", "Item": {"pk": {"S": "r"}, "v": {"S": "a"}}});
        send(url, "DynamoDB_20120810", "PutItem", &put.to_string()).await;
        let arn = table["TableDescription"]["LatestStreamArn"]
            .as_str()
            .unwrap()
            .to_string();
        let (_, described) = streams(
            url,
            "DescribeStream",
            &json!({"StreamArn": arn}).to_string(),
        )
        .await;
        let shard = described["StreamDescription"]["Shards"][0]["ShardId"]
            .as_str()
            .unwrap()
            .to_string();
        (arn, shard)
    }

    fn assert_refused(answer: (u16, Value), kind: &str, message: Option<&str>) {
        let (status, body) = answer;
        assert_eq!(status, 400, "{body}");
        assert_eq!(body["__type"], kind, "{body}");
        let got = body["message"].as_str().or(body["Message"].as_str());
        assert_eq!(got, message, "{body}");
    }

    #[tokio::test]
    async fn a_timestamp_that_is_not_a_number_is_refused_as_it_is_decoded() {
        let (url, _db) = start_server().await;
        let (arn, shard) = one_record(&url).await;
        // `false` follows `true`'s pattern; DynamoDB's answer to it was not
        // captured.
        let cases = [
            (
                "\"1800000000\"",
                Some("STRING_VALUE cannot be converted to Date"),
            ),
            ("\"abc\"", Some("STRING_VALUE cannot be converted to Date")),
            ("true", Some("TRUE_VALUE cannot be converted to Date")),
            ("false", Some("FALSE_VALUE cannot be converted to Date")),
            (
                "{\"a\":1}",
                Some("Start of structure or map found where not expected"),
            ),
            ("[1800000000]", None),
        ];
        for kind in ["AT_TIMESTAMP", "TRIM_HORIZON"] {
            for (timestamp, message) in cases {
                let body = format!(
                    "{{\"StreamArn\":\"{arn}\",\"ShardId\":\"{shard}\",\
                     \"ShardIteratorType\":\"{kind}\",\"Timestamp\":{timestamp}}}"
                );
                assert_refused(
                    streams(&url, "GetShardIterator", &body).await,
                    SERIALIZATION,
                    message,
                );
            }
        }
    }

    #[tokio::test]
    async fn the_refusals_and_a_read_from_a_time_over_http() {
        let (url, _db) = start_server().await;
        let (arn, shard) = one_record(&url).await;
        let request = |extra: Value| {
            let mut body = json!({"StreamArn": arn, "ShardId": shard});
            for (key, value) in extra.as_object().unwrap() {
                body[key] = value.clone();
            }
            body.to_string()
        };
        for extra in [
            json!({"ShardIteratorType": "AT_TIMESTAMP"}),
            json!({"ShardIteratorType": "AT_TIMESTAMP", "Timestamp": null}),
            json!({"ShardIteratorType": "AT_TIMESTAMP", "Timestamp": 0}),
        ] {
            assert_refused(
                streams(&url, "GetShardIterator", &request(extra)).await,
                VALIDATION,
                Some(NO_TIMESTAMP),
            );
        }
        let future = web_time_now() + 3600.0;
        assert_refused(
            streams(
                &url,
                "GetShardIterator",
                &request(json!({"ShardIteratorType": "AT_TIMESTAMP", "Timestamp": future})),
            )
            .await,
            VALIDATION,
            Some(IN_THE_FUTURE),
        );
        assert_refused(
            streams(
                &url,
                "GetShardIterator",
                &request(json!({"ShardIteratorType": "LATEST", "Timestamp": 1})),
            )
            .await,
            VALIDATION,
            Some(TIMESTAMP_NOT_WANTED),
        );
        assert_refused(
            streams(
                &url,
                "GetShardIterator",
                &request(json!({"ShardIteratorType": "AT_TIME", "Timestamp": 1})),
            )
            .await,
            VALIDATION,
            Some(ITERATOR_TYPE_ENUM),
        );

        // A time before the stream reads from its start.
        let (status, answer) = streams(
            &url,
            "GetShardIterator",
            &request(json!({"ShardIteratorType": "AT_TIMESTAMP", "Timestamp": 1.5})),
        )
        .await;
        assert_eq!(status, 200, "{answer}");
        let iterator = answer["ShardIterator"].as_str().unwrap();
        let (status, page) = streams(
            &url,
            "GetRecords",
            &json!({"ShardIterator": iterator}).to_string(),
        )
        .await;
        assert_eq!(status, 200, "{page}");
        assert_eq!(page["Records"].as_array().unwrap().len(), 1, "{page}");
        assert!(page["NextShardIterator"].is_string(), "{page}");
    }

    fn web_time_now() -> f64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs_f64()
    }
}
