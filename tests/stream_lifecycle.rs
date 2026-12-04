//! A stream's life: enabled, disabled and replaced by a new one, and what
//! DescribeStream, ListStreams, GetShardIterator, GetRecords and DescribeTable
//! answer at each point.
//!
//! The answers here were captured on DynamoDB in eu-west-2 on 29 November
//! 2026, except where a test says an answer follows from one that was. Each
//! scenario runs twice: with requests built in code through the Rust API,
//! and over HTTP.

#![cfg(feature = "http-server")]

use dynoxide::{Database, DynoxideError};
use serde_json::{Value, json};

const STREAM_OPERATIONS: [&str; 4] = [
    "ListStreams",
    "DescribeStream",
    "GetShardIterator",
    "GetRecords",
];

/// Where a scenario sends its requests.
enum Route {
    /// Requests built in code, through the Rust API.
    Typed(Database),
    /// Requests over HTTP, signed for eu-west-2.
    Http(String),
}

impl Route {
    fn typed() -> Self {
        Route::Typed(Database::memory().unwrap())
    }

    async fn http() -> Self {
        let db = Database::memory().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(dynoxide::server::serve_on(listener, db));
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        Route::Http(url)
    }

    /// Send one request. A refusal comes back as the name of its error and
    /// its whole message.
    async fn call(&self, operation: &str, body: Value) -> Result<Value, (String, String)> {
        match self {
            Route::Typed(db) => typed(db, operation, body).map_err(|error| match error {
                DynoxideError::ValidationException(message) => {
                    ("ValidationException".to_string(), message)
                }
                DynoxideError::ResourceNotFoundException(message) => {
                    ("ResourceNotFoundException".to_string(), message)
                }
                other => (format!("{other:?}"), String::new()),
            }),
            Route::Http(url) => {
                let service = if STREAM_OPERATIONS.contains(&operation) {
                    "DynamoDBStreams_20120810"
                } else {
                    "DynamoDB_20120810"
                };
                let response = reqwest::Client::new()
                    .post(url)
                    .header("x-amz-target", format!("{service}.{operation}"))
                    .header("content-type", "application/x-amz-json-1.0")
                    .header(
                        "authorization",
                        "AWS4-HMAC-SHA256 Credential=fakekey/20260101/eu-west-2/dynamodb/\
                         aws4_request, SignedHeaders=host;x-amz-date;x-amz-target, \
                         Signature=fakesig",
                    )
                    .header("x-amz-date", "20260101T000000Z")
                    .body(body.to_string())
                    .send()
                    .await
                    .unwrap();
                let status = response.status().as_u16();
                let answer: Value = response.json().await.unwrap();
                if status == 200 {
                    return Ok(answer);
                }
                assert_eq!(status, 400, "{answer}");
                let kind = answer["__type"].as_str().unwrap_or_default();
                let kind = kind.rsplit('#').next().unwrap_or_default().to_string();
                let message = answer["message"]
                    .as_str()
                    .or(answer["Message"].as_str())
                    .unwrap_or_default()
                    .to_string();
                Err((kind, message))
            }
        }
    }

    async fn ok(&self, operation: &str, body: Value) -> Value {
        match self.call(operation, body.clone()).await {
            Ok(answer) => answer,
            Err(refusal) => panic!("{operation} {body} was refused: {refusal:?}"),
        }
    }

    async fn refused(&self, operation: &str, body: Value) -> (String, String) {
        match self.call(operation, body.clone()).await {
            Ok(answer) => panic!("{operation} {body} was accepted: {answer}"),
            Err(refusal) => refusal,
        }
    }

    /// Create a table keyed on `pk`, with a stream of `view_type` if one is
    /// given, and return its description.
    async fn create(&self, table: &str, view_type: Option<&str>) -> Value {
        let mut request = json!({
            "TableName": table,
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST",
            "Tags": [{"Key": "created", "Value": "with-table"}]
        });
        if let Some(view_type) = view_type {
            request["StreamSpecification"] =
                json!({"StreamEnabled": true, "StreamViewType": view_type});
        }
        self.ok("CreateTable", request).await["TableDescription"].clone()
    }

    async fn put(&self, table: &str, pk: &str, v: &str) {
        let item = json!({"pk": {"S": pk}, "v": {"S": v}});
        self.ok("PutItem", json!({"TableName": table, "Item": item}))
            .await;
    }

    /// Enable or disable a table's stream and return the table description
    /// UpdateTable answers with.
    async fn set_stream(&self, table: &str, view_type: Option<&str>) -> Value {
        let specification = match view_type {
            Some(view_type) => json!({"StreamEnabled": true, "StreamViewType": view_type}),
            None => json!({"StreamEnabled": false}),
        };
        let request = json!({"TableName": table, "StreamSpecification": specification});
        self.ok("UpdateTable", request).await["TableDescription"].clone()
    }

    async fn describe_table(&self, table: &str) -> Value {
        self.ok("DescribeTable", json!({"TableName": table})).await["Table"].clone()
    }

    async fn describe_stream(&self, arn: &str) -> Value {
        self.ok("DescribeStream", json!({"StreamArn": arn})).await["StreamDescription"].clone()
    }

    /// The ARNs ListStreams returns for one table, in the order it returns
    /// them.
    async fn stream_arns(&self, table: &str) -> Vec<String> {
        let listed = self.ok("ListStreams", json!({"TableName": table})).await;
        assert!(listed.get("LastEvaluatedStreamArn").is_none(), "{listed}");
        listed["Streams"]
            .as_array()
            .unwrap()
            .iter()
            .map(|stream| {
                assert_eq!(stream["TableName"], table, "{stream}");
                stream["StreamArn"].as_str().unwrap().to_string()
            })
            .collect()
    }

    async fn iterator(&self, arn: &str, kind: &str, sequence_number: Option<&str>) -> String {
        let shard_id = shard(&self.describe_stream(arn).await)["ShardId"].clone();
        let mut request = json!({"StreamArn": arn, "ShardId": shard_id, "ShardIteratorType": kind});
        if let Some(sequence_number) = sequence_number {
            request["SequenceNumber"] = json!(sequence_number);
        }
        self.ok("GetShardIterator", request).await["ShardIterator"]
            .as_str()
            .unwrap()
            .to_string()
    }

    async fn page(&self, iterator: &str, limit: Option<u32>) -> Value {
        let mut request = json!({"ShardIterator": iterator});
        if let Some(limit) = limit {
            request["Limit"] = json!(limit);
        }
        self.ok("GetRecords", request).await
    }

    /// Every record a stream returns from TRIM_HORIZON, and whether the read
    /// ended, which is a page with no NextShardIterator. A read that does
    /// not end stops at its first empty page.
    async fn read(&self, arn: &str) -> (Vec<Value>, bool) {
        let mut iterator = self.iterator(arn, "TRIM_HORIZON", None).await;
        let mut records = Vec::new();
        loop {
            let page = self.page(&iterator, None).await;
            let got = page["Records"].as_array().unwrap();
            records.extend(got.iter().cloned());
            match page.get("NextShardIterator").and_then(Value::as_str) {
                None => return (records, true),
                Some(_) if got.is_empty() => return (records, false),
                Some(next) => iterator = next.to_string(),
            }
        }
    }
}

fn typed(db: &Database, operation: &str, body: Value) -> Result<Value, DynoxideError> {
    macro_rules! run {
        ($method:ident) => {
            db.$method(serde_json::from_value(body).unwrap())
                .map(|answer| serde_json::to_value(answer).unwrap())
        };
    }
    match operation {
        "CreateTable" => run!(create_table),
        "UpdateTable" => run!(update_table),
        "DeleteTable" => run!(delete_table),
        "DescribeTable" => run!(describe_table),
        "PutItem" => run!(put_item),
        "ListStreams" => run!(list_streams),
        "DescribeStream" => run!(describe_stream),
        "GetShardIterator" => run!(get_shard_iterator),
        "GetRecords" => run!(get_records),
        "TagResource" => run!(tag_resource),
        "UntagResource" => run!(untag_resource),
        "ListTagsOfResource" => run!(list_tags_of_resource),
        other => panic!("no typed route for {other}"),
    }
}

/// Run a scenario over both routes, as a test for each.
macro_rules! on_both_routes {
    ($typed:ident, $http:ident, $scenario:path) => {
        #[tokio::test]
        async fn $typed() {
            $scenario(Route::typed()).await;
        }

        #[tokio::test]
        async fn $http() {
            $scenario(Route::http().await).await;
        }
    };
}

/// A stream description's one shard.
fn shard(description: &Value) -> &Value {
    let shards = description["Shards"].as_array().unwrap();
    assert_eq!(shards.len(), 1, "{description}");
    &shards[0]
}

fn text<'a>(value: &'a Value, what: &str) -> &'a str {
    value
        .as_str()
        .unwrap_or_else(|| panic!("{what} is not a string: {value}"))
}

/// A sequence number DescribeStream or a record gave, checked to be the 21
/// digits Dynoxide issues, so that two of them compare as strings.
fn sequence_number<'a>(value: &'a Value, what: &str) -> &'a str {
    let digits = text(value, what);
    assert!(
        digits.len() == 21 && digits.chars().all(|c| c.is_ascii_digit()),
        "{what} is {digits}"
    );
    digits
}

fn keys(records: &[Value]) -> Vec<&str> {
    records
        .iter()
        .map(|record| text(&record["dynamodb"]["Keys"]["pk"]["S"], "a record's key"))
        .collect()
}

fn sequence_numbers(records: &[Value]) -> Vec<&str> {
    records
        .iter()
        .map(|record| sequence_number(&record["dynamodb"]["SequenceNumber"], "SequenceNumber"))
        .collect()
}

fn latest_stream_arn(description: &Value) -> String {
    text(&description["LatestStreamArn"], "LatestStreamArn").to_string()
}

// ------------------------------------------------------------------
// An open shard
// ------------------------------------------------------------------

async fn an_open_shard_has_a_start_and_no_end(route: Route) {
    let arn = latest_stream_arn(&route.create("Open", Some("NEW_IMAGE")).await);

    // Before any record is written the shard already has a start.
    let before = route.describe_stream(&arn).await;
    assert_eq!(before["StreamStatus"], "ENABLED");
    assert!(before.get("LastEvaluatedShardId").is_none(), "{before}");
    let range = &shard(&before)["SequenceNumberRange"];
    let start = sequence_number(&range["StartingSequenceNumber"], "the start").to_string();
    assert!(range.get("EndingSequenceNumber").is_none(), "{range}");

    route.put("Open", "a", "1").await;
    route.put("Open", "b", "2").await;

    // Writing to it moves neither: the start is not its first record's
    // number, and an open shard has no end.
    let after = route.describe_stream(&arn).await;
    assert_eq!(
        shard(&after)["SequenceNumberRange"],
        json!({"StartingSequenceNumber": start})
    );
    assert_eq!(shard(&after)["ShardId"], shard(&before)["ShardId"]);

    let (records, ended) = route.read(&arn).await;
    assert_eq!(keys(&records), ["a", "b"]);
    assert!(!ended, "an open shard's read never ends");
    for number in sequence_numbers(&records) {
        assert!(
            number > start.as_str(),
            "{number} against a start of {start}"
        );
    }
}

on_both_routes!(
    an_open_shard_has_a_start_and_no_end_typed,
    an_open_shard_has_a_start_and_no_end_over_http,
    an_open_shard_has_a_start_and_no_end
);

async fn a_read_past_the_end_of_an_open_shard_still_returns_an_iterator(route: Route) {
    let arn = latest_stream_arn(&route.create("Open", Some("NEW_IMAGE")).await);
    route.put("Open", "a", "1").await;
    let (records, _) = route.read(&arn).await;
    let last = sequence_numbers(&records)[0].to_string();

    let mut iterator = route
        .iterator(&arn, "AFTER_SEQUENCE_NUMBER", Some(&last))
        .await;
    for _ in 0..3 {
        let page = route.page(&iterator, None).await;
        assert_eq!(page["Records"], json!([]));
        iterator = text(&page["NextShardIterator"], "NextShardIterator").to_string();
    }
}

on_both_routes!(
    a_read_past_the_end_of_an_open_shard_still_returns_an_iterator_typed,
    a_read_past_the_end_of_an_open_shard_still_returns_an_iterator_over_http,
    a_read_past_the_end_of_an_open_shard_still_returns_an_iterator
);

// ------------------------------------------------------------------
// Disabling a stream
// ------------------------------------------------------------------

async fn a_disabled_stream_is_still_described_listed_and_read(route: Route) {
    let created = route.create("Life", Some("NEW_AND_OLD_IMAGES")).await;
    let arn = latest_stream_arn(&created);
    let enabled = route.describe_stream(&arn).await;
    for (pk, v) in [("a", "1"), ("b", "2"), ("c", "3")] {
        route.put("Life", pk, v).await;
    }
    let (written, _) = route.read(&arn).await;
    let numbers: Vec<String> = sequence_numbers(&written)
        .into_iter()
        .map(str::to_string)
        .collect();
    assert_eq!(numbers.len(), 3);

    // The table stops reporting a stream specification and keeps the ARN of
    // the stream it had. That was captured on DescribeTable. UpdateTable's
    // answer to the disabling request was not, and is the same description.
    let updated = route.set_stream("Life", None).await;
    let described = route.describe_table("Life").await;
    for description in [&updated, &described] {
        assert!(
            description.get("StreamSpecification").is_none(),
            "{description}"
        );
        assert_eq!(description["LatestStreamArn"], arn.as_str());
        // The label was not captured. It stays with the ARN it is part of.
        assert_eq!(
            description["LatestStreamLabel"], enabled["StreamLabel"],
            "{description}"
        );
    }

    // The stream is DISABLED, with the view type, label and shard it had,
    // and the shard is closed: it has an end. DynamoDB's was at or after the
    // last record's number, and Dynoxide's is that number exactly.
    let disabled = route.describe_stream(&arn).await;
    assert_eq!(disabled["StreamStatus"], "DISABLED");
    assert_eq!(disabled["StreamViewType"], "NEW_AND_OLD_IMAGES");
    assert_eq!(disabled["StreamArn"], arn.as_str());
    assert_eq!(disabled["StreamLabel"], enabled["StreamLabel"]);
    assert_eq!(disabled["TableName"], "Life");
    assert_eq!(
        disabled["KeySchema"],
        json!([{"AttributeName": "pk", "KeyType": "HASH"}])
    );
    assert_eq!(shard(&disabled)["ShardId"], shard(&enabled)["ShardId"]);
    assert_eq!(
        shard(&disabled)["SequenceNumberRange"],
        json!({
            "StartingSequenceNumber":
                shard(&enabled)["SequenceNumberRange"]["StartingSequenceNumber"],
            "EndingSequenceNumber": numbers[2],
        })
    );

    // ListStreams still lists it. DynamoDB's list was captured once a
    // second stream was enabled, not while the disabled one was the only one.
    assert_eq!(route.stream_arns("Life").await, std::slice::from_ref(&arn));

    // Its records are still read, in order and under the numbers they had,
    // and the read ends.
    let (replayed, ended) = route.read(&arn).await;
    assert_eq!(keys(&replayed), ["a", "b", "c"]);
    assert_eq!(sequence_numbers(&replayed), numbers);
    assert!(ended, "a closed shard's read ends");
    assert_eq!(
        replayed[0]["dynamodb"]["StreamViewType"],
        "NEW_AND_OLD_IMAGES"
    );

    // A read from after its last record returns nothing and no iterator.
    // One from LATEST was not captured, and does the same.
    for iterator in [
        route
            .iterator(&arn, "AFTER_SEQUENCE_NUMBER", Some(&numbers[2]))
            .await,
        route.iterator(&arn, "LATEST", None).await,
    ] {
        assert_eq!(route.page(&iterator, None).await, json!({"Records": []}));
    }

    // A write made once the stream is disabled reaches no stream.
    route.put("Life", "d", "4").await;
    let (replayed, ended) = route.read(&arn).await;
    assert_eq!(keys(&replayed), ["a", "b", "c"]);
    assert!(ended);
}

on_both_routes!(
    a_disabled_stream_is_still_described_listed_and_read_typed,
    a_disabled_stream_is_still_described_listed_and_read_over_http,
    a_disabled_stream_is_still_described_listed_and_read
);

/// DynamoDB's read of a closed shard ends with a page that has no
/// NextShardIterator, and one with few records ended on its first read. Which
/// page ends a longer one was not captured: here it is the page that reaches
/// the shard's last record. Nor was an iterator handed out before the stream
/// was disabled, which ends the same way.
async fn a_closed_shard_ends_on_the_page_that_reaches_its_end(route: Route) {
    let arn = latest_stream_arn(&route.create("Paged", Some("KEYS_ONLY")).await);
    for pk in ["a", "b", "c"] {
        route.put("Paged", pk, "v").await;
    }
    // An iterator handed out while the shard was open ends with it too.
    let from_before = route.iterator(&arn, "TRIM_HORIZON", None).await;
    route.set_stream("Paged", None).await;

    // Two to a page: the page of two stops short of the end and has an
    // iterator, and the page of one reaches it and has none.
    let first = route
        .page(&route.iterator(&arn, "TRIM_HORIZON", None).await, Some(2))
        .await;
    assert_eq!(keys(first["Records"].as_array().unwrap()), ["a", "b"]);
    let second = route
        .page(
            text(&first["NextShardIterator"], "NextShardIterator"),
            Some(2),
        )
        .await;
    assert_eq!(keys(second["Records"].as_array().unwrap()), ["c"]);
    assert!(second.get("NextShardIterator").is_none(), "{second}");

    // Three to a page: a full page that reaches the last record ends the
    // read too.
    let full = route
        .page(&route.iterator(&arn, "TRIM_HORIZON", None).await, Some(3))
        .await;
    assert_eq!(keys(full["Records"].as_array().unwrap()), ["a", "b", "c"]);
    assert!(full.get("NextShardIterator").is_none(), "{full}");

    let page = route.page(&from_before, None).await;
    assert_eq!(keys(page["Records"].as_array().unwrap()), ["a", "b", "c"]);
    assert!(page.get("NextShardIterator").is_none(), "{page}");
}

on_both_routes!(
    a_closed_shard_ends_on_the_page_that_reaches_its_end_typed,
    a_closed_shard_ends_on_the_page_that_reaches_its_end_over_http,
    a_closed_shard_ends_on_the_page_that_reaches_its_end
);

// ------------------------------------------------------------------
// Enabling a stream again
// ------------------------------------------------------------------

async fn enabling_a_stream_again_makes_a_new_one_beside_the_old(route: Route) {
    let first = latest_stream_arn(&route.create("Twice", Some("NEW_AND_OLD_IMAGES")).await);
    route.put("Twice", "a", "1").await;
    route.set_stream("Twice", None).await;
    let closed = route.describe_stream(&first).await;

    let updated = route.set_stream("Twice", Some("KEYS_ONLY")).await;
    let second = latest_stream_arn(&updated);
    assert_ne!(second, first);
    assert_eq!(
        updated["StreamSpecification"],
        json!({"StreamEnabled": true, "StreamViewType": "KEYS_ONLY"})
    );
    assert_eq!(
        route.describe_table("Twice").await["LatestStreamArn"],
        second.as_str()
    );

    // The new stream is ENABLED with the view type it was asked for, and the
    // first stays DISABLED with its own.
    let new = route.describe_stream(&second).await;
    assert_eq!(new["StreamStatus"], "ENABLED");
    assert_eq!(new["StreamViewType"], "KEYS_ONLY");
    assert_eq!(new["StreamArn"], second.as_str());
    assert!(second.ends_with(&format!("/{}", text(&new["StreamLabel"], "StreamLabel"))));
    assert_eq!(route.describe_stream(&first).await, closed);
    assert_eq!(closed["StreamStatus"], "DISABLED");
    assert_eq!(closed["StreamViewType"], "NEW_AND_OLD_IMAGES");

    // Both are listed, the newer first (eu-west-2, 26 November 2026).
    assert_eq!(
        route.stream_arns("Twice").await,
        [second.clone(), first.clone()]
    );

    // What follows was not captured. It follows from the two streams being
    // two: each has a shard of its own, the new one's range starts where the
    // old one's ended or later, and each returns its own records only.
    assert_ne!(shard(&new)["ShardId"], shard(&closed)["ShardId"]);
    let new_range = &shard(&new)["SequenceNumberRange"];
    assert!(
        new_range.get("EndingSequenceNumber").is_none(),
        "{new_range}"
    );
    let old_end = sequence_number(
        &shard(&closed)["SequenceNumberRange"]["EndingSequenceNumber"],
        "the first stream's end",
    );
    assert!(sequence_number(&new_range["StartingSequenceNumber"], "the new start") >= old_end);

    let (records, ended) = route.read(&second).await;
    assert!(records.is_empty(), "a new stream starts empty: {records:?}");
    assert!(!ended);

    route.put("Twice", "b", "2").await;
    let (records, _) = route.read(&second).await;
    assert_eq!(keys(&records), ["b"]);
    assert_eq!(records[0]["dynamodb"]["StreamViewType"], "KEYS_ONLY");
    assert!(
        records[0]["dynamodb"].get("NewImage").is_none(),
        "{records:?}"
    );

    let (records, ended) = route.read(&first).await;
    assert_eq!(keys(&records), ["a"]);
    assert_eq!(
        records[0]["dynamodb"]["StreamViewType"],
        "NEW_AND_OLD_IMAGES"
    );
    assert_eq!(
        records[0]["dynamodb"]["NewImage"],
        json!({"pk": {"S": "a"}, "v": {"S": "1"}})
    );
    assert!(ended);

    // The first stream's shard is not one of the new stream's.
    let request = json!({
        "StreamArn": second,
        "ShardId": shard(&closed)["ShardId"],
        "ShardIteratorType": "TRIM_HORIZON"
    });
    assert_eq!(
        route.refused("GetShardIterator", request).await,
        (
            "ResourceNotFoundException".to_string(),
            "Requested resource not found: Shard does not exist".to_string()
        )
    );
}

on_both_routes!(
    enabling_a_stream_again_makes_a_new_one_beside_the_old_typed,
    enabling_a_stream_again_makes_a_new_one_beside_the_old_over_http,
    enabling_a_stream_again_makes_a_new_one_beside_the_old
);

async fn every_stream_a_table_has_had_is_listed_with_the_other_tables(route: Route) {
    let a = latest_stream_arn(&route.create("Able", Some("KEYS_ONLY")).await);
    let b1 = latest_stream_arn(&route.create("Baker", Some("KEYS_ONLY")).await);
    route.create("Charlie", None).await;
    route.set_stream("Baker", None).await;
    let b2 = latest_stream_arn(&route.set_stream("Baker", Some("NEW_IMAGE")).await);
    route.set_stream("Baker", None).await;
    let b3 = latest_stream_arn(&route.set_stream("Baker", Some("OLD_IMAGE")).await);

    // A table's streams are listed newest first (eu-west-2, 26 November
    // 2026). The order across tables was not captured: by table name.
    let arns = |listed: &Value| -> Vec<String> {
        listed["Streams"]
            .as_array()
            .unwrap()
            .iter()
            .map(|stream| text(&stream["StreamArn"], "StreamArn").to_string())
            .collect()
    };
    let all = route.ok("ListStreams", json!({})).await;
    assert_eq!(arns(&all), [a.clone(), b3.clone(), b2.clone(), b1.clone()]);
    assert!(all.get("LastEvaluatedStreamArn").is_none(), "{all}");

    // A page ends at the stream its token names, and the next starts after
    // it, within one table's streams as between tables.
    let page = route.ok("ListStreams", json!({"Limit": 2})).await;
    assert_eq!(arns(&page), [a.clone(), b3.clone()]);
    assert_eq!(page["LastEvaluatedStreamArn"], b3.as_str());
    let rest = route
        .ok("ListStreams", json!({"ExclusiveStartStreamArn": b3}))
        .await;
    assert_eq!(arns(&rest), [b2.clone(), b1.clone()]);
    let last = route
        .ok(
            "ListStreams",
            json!({"TableName": "Baker", "ExclusiveStartStreamArn": b2, "Limit": 1}),
        )
        .await;
    assert_eq!(arns(&last), std::slice::from_ref(&b1));
    assert!(last.get("LastEvaluatedStreamArn").is_none(), "{last}");

    assert_eq!(route.stream_arns("Baker").await, [b3, b2, b1]);
    assert_eq!(route.stream_arns("Charlie").await, Vec::<String>::new());
    assert_eq!(route.stream_arns("Absent").await, Vec::<String>::new());
}

on_both_routes!(
    every_stream_a_table_has_had_is_listed_with_the_other_tables_typed,
    every_stream_a_table_has_had_is_listed_with_the_other_tables_over_http,
    every_stream_a_table_has_had_is_listed_with_the_other_tables
);

// ------------------------------------------------------------------
// A stream ARN that names no stream of its table
// ------------------------------------------------------------------

/// Not captured for these two operations: the label is the only thing that
/// tells a table's streams apart, so an ARN with a label none of them has
/// names no stream, and is answered as an ARN whose table doesn't exist is.
async fn an_arn_with_a_label_no_stream_of_the_table_has_is_refused(route: Route) {
    let real = latest_stream_arn(&route.create("Real", Some("KEYS_ONLY")).await);
    let (table_arn, _) = real.split_once("/stream/").unwrap();
    let fake = format!("{table_arn}/stream/2000-01-01T00:00:00.000");

    assert_eq!(
        route
            .refused("DescribeStream", json!({"StreamArn": fake}))
            .await,
        (
            "ResourceNotFoundException".to_string(),
            format!("Requested resource not found: Stream: {fake} not found")
        )
    );
    let request = json!({
        "StreamArn": fake,
        "ShardId": shard(&route.describe_stream(&real).await)["ShardId"],
        "ShardIteratorType": "TRIM_HORIZON"
    });
    assert_eq!(
        route.refused("GetShardIterator", request).await,
        (
            "ResourceNotFoundException".to_string(),
            "Requested resource not found: Stream does not exist".to_string()
        )
    );
}

on_both_routes!(
    an_arn_with_a_label_no_stream_of_the_table_has_is_refused_typed,
    an_arn_with_a_label_no_stream_of_the_table_has_is_refused_over_http,
    an_arn_with_a_label_no_stream_of_the_table_has_is_refused
);

// ------------------------------------------------------------------
// Deleting the table
// ------------------------------------------------------------------

async fn a_deleted_tables_streams_outlive_it(route: Route) {
    let first = latest_stream_arn(&route.create("Gone", Some("NEW_IMAGE")).await);
    route.put("Gone", "old", "1").await;
    route.set_stream("Gone", None).await;
    let second = latest_stream_arn(&route.set_stream("Gone", Some("KEYS_ONLY")).await);
    route.put("Gone", "older", "2").await;
    let before = route.describe_stream(&second).await;
    // An iterator handed out before the delete, at the stream's start.
    let from_before = route.iterator(&second, "TRIM_HORIZON", None).await;

    route.ok("DeleteTable", json!({"TableName": "Gone"})).await;
    assert_eq!(
        route
            .refused("DescribeTable", json!({"TableName": "Gone"}))
            .await,
        (
            "ResourceNotFoundException".to_string(),
            "Requested resource not found: Table: Gone not found".to_string()
        )
    );

    // Both streams are still listed, newest first, and the one that was
    // enabled is now DISABLED, its shard closed at its last record, with its
    // view type and key schema (eu-west-2, 26 November 2026).
    assert_eq!(
        route.stream_arns("Gone").await,
        [second.clone(), first.clone()]
    );
    let closed = route.describe_stream(&second).await;
    assert_eq!(closed["StreamStatus"], "DISABLED");
    assert_eq!(closed["StreamViewType"], "KEYS_ONLY");
    assert_eq!(closed["TableName"], "Gone");
    assert_eq!(closed["KeySchema"], before["KeySchema"]);
    assert_eq!(shard(&closed)["ShardId"], shard(&before)["ShardId"]);
    let (records, ended) = route.read(&second).await;
    assert_eq!(keys(&records), ["older"]);
    assert!(ended);
    assert_eq!(
        shard(&closed)["SequenceNumberRange"],
        json!({
            "StartingSequenceNumber":
                shard(&before)["SequenceNumberRange"]["StartingSequenceNumber"],
            "EndingSequenceNumber": sequence_numbers(&records)[0],
        })
    );
    assert_eq!(
        route.describe_stream(&first).await["StreamStatus"],
        "DISABLED"
    );
    let (records, ended) = route.read(&first).await;
    assert_eq!(keys(&records), ["old"]);
    assert!(ended);

    // A table created again under the name has a third stream, listed first,
    // which starts after the deleted table's last record and holds none of
    // the records its streams did.
    let again = latest_stream_arn(&route.create("Gone", Some("NEW_IMAGE")).await);
    assert_ne!(again, first);
    assert_ne!(again, second);
    assert_eq!(
        route.stream_arns("Gone").await,
        [again.clone(), second.clone(), first.clone()]
    );
    let fresh = route.describe_stream(&again).await;
    assert_eq!(fresh["StreamStatus"], "ENABLED");
    assert!(
        sequence_number(
            &shard(&fresh)["SequenceNumberRange"]["StartingSequenceNumber"],
            "the new start"
        ) >= sequence_number(
            &shard(&closed)["SequenceNumberRange"]["EndingSequenceNumber"],
            "the old end"
        )
    );
    let (records, _) = route.read(&again).await;
    assert!(records.is_empty(), "{records:?}");
    route.put("Gone", "new", "3").await;
    let (records, _) = route.read(&again).await;
    assert_eq!(keys(&records), ["new"]);

    // The deleted table's streams still hold only their own records, and
    // the iterator handed out before the delete reads to its stream's end
    // and no further.
    assert_eq!(keys(&route.read(&second).await.0), ["older"]);
    assert_eq!(keys(&route.read(&first).await.0), ["old"]);
    let page = route.page(&from_before, None).await;
    assert_eq!(keys(page["Records"].as_array().unwrap()), ["older"]);
    assert!(page.get("NextShardIterator").is_none(), "{page}");

    // Only the stream the table has now takes a tag of its own; a deleted
    // table's stream keeps none it never had.
    route
        .ok(
            "TagResource",
            json!({"ResourceArn": again, "Tags": [{"Key": "k", "Value": "v"}]}),
        )
        .await;
    for arn in [&first, &second] {
        assert_eq!(
            route
                .ok("ListTagsOfResource", json!({"ResourceArn": arn}))
                .await["Tags"],
            json!([])
        );
    }
}

on_both_routes!(
    a_deleted_tables_streams_outlive_it_typed,
    a_deleted_tables_streams_outlive_it_over_http,
    a_deleted_tables_streams_outlive_it
);

// ------------------------------------------------------------------
// A stream's own tags
// ------------------------------------------------------------------

const TABLE_TAGS: &str = r#"[{"Key":"created","Value":"with-table"}]"#;

async fn tags(route: &Route, arn: &str) -> Value {
    route
        .ok("ListTagsOfResource", json!({"ResourceArn": arn}))
        .await["Tags"]
        .clone()
}

async fn a_stream_has_tags_of_its_own(route: Route) {
    let created = route.create("Tagged", Some("KEYS_ONLY")).await;
    let table_arn = text(&created["TableArn"], "TableArn").to_string();
    let stream_arn = latest_stream_arn(&created);
    let table_tags: Value = serde_json::from_str(TABLE_TAGS).unwrap();

    // A stream starts with none of its table's tags.
    assert_eq!(tags(&route, &stream_arn).await, json!([]));

    let tag = json!([{"Key": "scope", "Value": "stream-only"}]);
    route
        .ok(
            "TagResource",
            json!({"ResourceArn": stream_arn, "Tags": tag}),
        )
        .await;
    assert_eq!(tags(&route, &stream_arn).await, tag);
    assert_eq!(tags(&route, &table_arn).await, table_tags);

    // And a tag on the table is not one of the stream's.
    let on_table = json!([{"Key": "team", "Value": "a"}]);
    route
        .ok(
            "TagResource",
            json!({"ResourceArn": table_arn, "Tags": on_table}),
        )
        .await;
    assert_eq!(tags(&route, &stream_arn).await, tag);

    route
        .ok(
            "UntagResource",
            json!({"ResourceArn": stream_arn, "TagKeys": ["scope", "created", "team"]}),
        )
        .await;
    assert_eq!(tags(&route, &stream_arn).await, json!([]));
    assert_eq!(
        tags(&route, &table_arn).await,
        json!([
            {"Key": "created", "Value": "with-table"},
            {"Key": "team", "Value": "a"}
        ])
    );
}

on_both_routes!(
    a_stream_has_tags_of_its_own_typed,
    a_stream_has_tags_of_its_own_over_http,
    a_stream_has_tags_of_its_own
);

async fn tagging_a_stream_arn_that_names_no_stream_of_the_table_is_refused(route: Route) {
    let created = route.create("Tagged", Some("KEYS_ONLY")).await;
    let table_arn = text(&created["TableArn"], "TableArn").to_string();
    let stream_arn = latest_stream_arn(&created);
    let tag = json!([{"Key": "scope", "Value": "stream-only"}]);
    route
        .ok(
            "TagResource",
            json!({"ResourceArn": stream_arn, "Tags": tag}),
        )
        .await;

    let fake = format!("{table_arn}/stream/2000-01-01T00:00:00.000");
    let not_found = (
        "ResourceNotFoundException".to_string(),
        format!("Requested resource not found: ResourceArn: {fake} not found"),
    );
    let other = json!([{"Key": "other", "Value": "x"}]);
    assert_eq!(
        route
            .refused("TagResource", json!({"ResourceArn": fake, "Tags": other}))
            .await,
        not_found
    );
    assert_eq!(
        route
            .refused("ListTagsOfResource", json!({"ResourceArn": fake}))
            .await,
        not_found
    );
    // Not captured for UntagResource. It refuses the ARN as the other two
    // do, in the words it has for a table that doesn't exist.
    assert_eq!(
        route
            .refused(
                "UntagResource",
                json!({"ResourceArn": fake, "TagKeys": ["scope"]})
            )
            .await,
        (
            "ResourceNotFoundException".to_string(),
            "Requested resource not found".to_string()
        )
    );

    // Neither the stream's tags nor the table's were touched.
    assert_eq!(tags(&route, &stream_arn).await, tag);
    assert_eq!(
        tags(&route, &table_arn).await,
        serde_json::from_str::<Value>(TABLE_TAGS).unwrap()
    );
}

on_both_routes!(
    tagging_a_stream_arn_that_names_no_stream_of_the_table_is_refused_typed,
    tagging_a_stream_arn_that_names_no_stream_of_the_table_is_refused_over_http,
    tagging_a_stream_arn_that_names_no_stream_of_the_table_is_refused
);

/// Not captured: a stream's tags are merged and limited as a table's are, a
/// disabled stream keeps its tags and can still be tagged, and a stream
/// enabled after it starts with none.
async fn a_streams_tags_behave_as_a_tables_do_and_stay_with_the_stream(route: Route) {
    let first = latest_stream_arn(&route.create("Tagged", Some("KEYS_ONLY")).await);
    let tag = |key: &str, value: &str| json!({"Key": key, "Value": value});
    route
        .ok(
            "TagResource",
            json!({"ResourceArn": first, "Tags": [tag("b", "1"), tag("a", "1")]}),
        )
        .await;
    route
        .ok(
            "TagResource",
            json!({"ResourceArn": first, "Tags": [tag("a", "2")]}),
        )
        .await;
    assert_eq!(
        tags(&route, &first).await,
        json!([tag("a", "2"), tag("b", "1")])
    );

    route.set_stream("Tagged", None).await;
    assert_eq!(
        tags(&route, &first).await,
        json!([tag("a", "2"), tag("b", "1")])
    );
    route
        .ok(
            "TagResource",
            json!({"ResourceArn": first, "Tags": [tag("c", "3")]}),
        )
        .await;

    let second = latest_stream_arn(&route.set_stream("Tagged", Some("KEYS_ONLY")).await);
    assert_eq!(tags(&route, &second).await, json!([]));
    assert_eq!(
        tags(&route, &first).await,
        json!([tag("a", "2"), tag("b", "1"), tag("c", "3")])
    );

    // Fifty tags at most, refused as a table's request of 51 is, and a
    // refused request adds none.
    let many: Vec<Value> = (0..51).map(|n| tag(&format!("k{n:02}"), "v")).collect();
    assert_eq!(
        route
            .refused("TagResource", json!({"ResourceArn": second, "Tags": many}))
            .await,
        (
            "ValidationException".to_string(),
            "Number of Tags exceed the current limit for the provided ResourceArn".to_string()
        )
    );
    assert_eq!(tags(&route, &second).await, json!([]));

    // The stream's own tags count towards the 50 as a table's do: 30 held
    // and 30 more is too many, and none of the 30 is added.
    let held: Vec<Value> = (0..30).map(|n| tag(&format!("h{n:02}"), "v")).collect();
    route
        .ok("TagResource", json!({"ResourceArn": second, "Tags": held}))
        .await;
    let more: Vec<Value> = (0..30).map(|n| tag(&format!("m{n:02}"), "v")).collect();
    assert_eq!(
        route
            .refused("TagResource", json!({"ResourceArn": second, "Tags": more}))
            .await,
        (
            "ValidationException".to_string(),
            "Number of Tags exceed the current limit for the provided ResourceArn".to_string()
        )
    );
    assert_eq!(tags(&route, &second).await.as_array().unwrap().len(), 30);
}

on_both_routes!(
    a_streams_tags_behave_as_a_tables_do_and_stay_with_the_stream_typed,
    a_streams_tags_behave_as_a_tables_do_and_stay_with_the_stream_over_http,
    a_streams_tags_behave_as_a_tables_do_and_stay_with_the_stream
);

/// Not captured: a deleted table's stream can still be read, but its tags
/// can't be listed or changed. The tag operations answer its ARN as they
/// answer a table that doesn't exist.
async fn a_deleted_tables_stream_has_no_tags_to_work_on(route: Route) {
    let arn = latest_stream_arn(&route.create("GoneTags", Some("KEYS_ONLY")).await);
    let tag = json!({"Key": "a", "Value": "1"});
    route
        .ok("TagResource", json!({"ResourceArn": arn, "Tags": [tag]}))
        .await;
    route
        .ok("DeleteTable", json!({"TableName": "GoneTags"}))
        .await;
    route.ok("DescribeStream", json!({"StreamArn": arn})).await;
    assert_eq!(
        route
            .refused("TagResource", json!({"ResourceArn": arn, "Tags": [tag]}))
            .await,
        (
            "ResourceNotFoundException".to_string(),
            format!("Requested resource not found: ResourceArn: {arn} not found")
        )
    );
    assert_eq!(
        route
            .refused(
                "UntagResource",
                json!({"ResourceArn": arn, "TagKeys": ["a"]})
            )
            .await,
        (
            "ResourceNotFoundException".to_string(),
            "Requested resource not found".to_string()
        )
    );
    let listed = route
        .refused("ListTagsOfResource", json!({"ResourceArn": arn}))
        .await;
    assert!(listed.0.starts_with("AccessDeniedException"), "{listed:?}");
}

on_both_routes!(
    a_deleted_tables_stream_has_no_tags_to_work_on_typed,
    a_deleted_tables_stream_has_no_tags_to_work_on_over_http,
    a_deleted_tables_stream_has_no_tags_to_work_on
);

// ------------------------------------------------------------------
// Iterators and stream boundaries
// ------------------------------------------------------------------

/// Not captured beyond a TRIM_HORIZON iterator: an iterator taken on a
/// stream before it is disabled, at its start or part way through, reads the
/// rest of that stream once another has been enabled and written to, and
/// then ends.
async fn an_iterator_taken_before_a_disable_reads_to_its_streams_end(route: Route) {
    let first = latest_stream_arn(&route.create("Kept", Some("NEW_IMAGE")).await);
    route.put("Kept", "a", "1").await;
    route.put("Kept", "b", "2").await;
    let (written, _) = route.read(&first).await;
    let numbers: Vec<String> = sequence_numbers(&written)
        .into_iter()
        .map(str::to_string)
        .collect();
    let from_start = route.iterator(&first, "TRIM_HORIZON", None).await;
    let part_way = route
        .iterator(&first, "AFTER_SEQUENCE_NUMBER", Some(&numbers[0]))
        .await;
    let at_end = route.iterator(&first, "LATEST", None).await;

    route.set_stream("Kept", None).await;
    let second = latest_stream_arn(&route.set_stream("Kept", Some("NEW_IMAGE")).await);
    route.put("Kept", "c", "3").await;

    for (iterator, expected) in [
        (from_start, vec!["a", "b"]),
        (part_way, vec!["b"]),
        (at_end, vec![]),
    ] {
        let page = route.page(&iterator, None).await;
        assert_eq!(keys(page["Records"].as_array().unwrap()), expected);
        assert!(page.get("NextShardIterator").is_none(), "{page}");
    }
    let (records, ended) = route.read(&second).await;
    assert_eq!(keys(&records), ["c"]);
    assert!(!ended);
}

on_both_routes!(
    an_iterator_taken_before_a_disable_reads_to_its_streams_end_typed,
    an_iterator_taken_before_a_disable_reads_to_its_streams_end_over_http,
    an_iterator_taken_before_a_disable_reads_to_its_streams_end
);

/// A shard's StartingSequenceNumber is accepted back with AT_ and
/// AFTER_SEQUENCE_NUMBER, a table's first stream's included, and reads from
/// the stream's first record. A sequence number from another stream of the
/// table reads within the ARN's stream only, which was not captured.
async fn a_shards_starting_sequence_number_can_be_read_from(route: Route) {
    let first = latest_stream_arn(&route.create("Start", Some("KEYS_ONLY")).await);
    route.put("Start", "a", "1").await;
    route.put("Start", "b", "2").await;
    route.set_stream("Start", None).await;
    let second = latest_stream_arn(&route.set_stream("Start", Some("KEYS_ONLY")).await);
    route.put("Start", "c", "3").await;

    for (arn, expected) in [(&first, vec!["a", "b"]), (&second, vec!["c"])] {
        let start = shard(&route.describe_stream(arn).await)["SequenceNumberRange"]
            ["StartingSequenceNumber"]
            .as_str()
            .unwrap()
            .to_string();
        for kind in ["AT_SEQUENCE_NUMBER", "AFTER_SEQUENCE_NUMBER"] {
            let iterator = route.iterator(arn, kind, Some(&start)).await;
            let page = route.page(&iterator, None).await;
            assert_eq!(
                keys(page["Records"].as_array().unwrap()),
                expected,
                "{kind} {start}"
            );
        }
    }

    // The first record of the earlier stream, given with the later stream's
    // ARN, reads the later stream from its start.
    let (old, _) = route.read(&first).await;
    let iterator = route
        .iterator(
            &second,
            "AT_SEQUENCE_NUMBER",
            Some(sequence_numbers(&old)[0]),
        )
        .await;
    let page = route.page(&iterator, None).await;
    assert_eq!(keys(page["Records"].as_array().unwrap()), ["c"]);
}

on_both_routes!(
    a_shards_starting_sequence_number_can_be_read_from_typed,
    a_shards_starting_sequence_number_can_be_read_from_over_http,
    a_shards_starting_sequence_number_can_be_read_from
);

/// A stream that took no record ends where it starts, whether it was
/// disabled or its table deleted (eu-west-2, 26 November 2026, for a closed
/// shard with no records).
async fn a_stream_with_no_records_ends_where_it_starts(route: Route) {
    let disabled = latest_stream_arn(&route.create("Quiet", Some("KEYS_ONLY")).await);
    route.set_stream("Quiet", None).await;
    let deleted = latest_stream_arn(&route.create("Brief", Some("NEW_IMAGE")).await);
    route.ok("DeleteTable", json!({"TableName": "Brief"})).await;

    for arn in [&disabled, &deleted] {
        let described = route.describe_stream(arn).await;
        assert_eq!(described["StreamStatus"], "DISABLED");
        let range = &shard(&described)["SequenceNumberRange"];
        assert_eq!(
            sequence_number(&range["StartingSequenceNumber"], "the start"),
            sequence_number(&range["EndingSequenceNumber"], "the end")
        );
        assert_eq!(route.read(arn).await, (Vec::new(), true));
    }
}

on_both_routes!(
    a_stream_with_no_records_ends_where_it_starts_typed,
    a_stream_with_no_records_ends_where_it_starts_over_http,
    a_stream_with_no_records_ends_where_it_starts
);

/// ListStreams with a Limit of 1 walks a table's streams newest first, one
/// to a page, and the last page has no LastEvaluatedStreamArn.
async fn a_tables_streams_are_walked_one_page_at_a_time(route: Route) {
    let mut made = vec![latest_stream_arn(
        &route.create("Walk", Some("KEYS_ONLY")).await,
    )];
    for _ in 0..3 {
        route.set_stream("Walk", None).await;
        made.push(latest_stream_arn(
            &route.set_stream("Walk", Some("KEYS_ONLY")).await,
        ));
    }
    made.reverse();

    let mut walked = Vec::new();
    let mut start: Option<String> = None;
    loop {
        let mut request = json!({"TableName": "Walk", "Limit": 1});
        if let Some(start) = &start {
            request["ExclusiveStartStreamArn"] = json!(start);
        }
        let page = route.ok("ListStreams", request).await;
        let streams = page["Streams"].as_array().unwrap();
        assert!(streams.len() <= 1, "{page}");
        walked.extend(
            streams
                .iter()
                .map(|stream| stream["StreamArn"].as_str().unwrap().to_string()),
        );
        match page.get("LastEvaluatedStreamArn").and_then(Value::as_str) {
            Some(last) => start = Some(last.to_string()),
            None => break,
        }
    }
    assert_eq!(walked, made);
}

on_both_routes!(
    a_tables_streams_are_walked_one_page_at_a_time_typed,
    a_tables_streams_are_walked_one_page_at_a_time_over_http,
    a_tables_streams_are_walked_one_page_at_a_time
);
