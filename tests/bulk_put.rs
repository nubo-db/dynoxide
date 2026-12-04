//! StartBulkPutItems, DescribeBulkOperation, ListBulkOperations and
//! CancelBulkOperation through the library, with a folder standing in for S3.
//!
//! Every answer here was captured on DynamoDB in eu-west-2 and us-west-2 on
//! 2 December 2026, identical in both regions, unless its test says it is an
//! inference or Dynoxide's own choice.

#![cfg(feature = "bulk-put")]

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use dynoxide::Database;
use dynoxide::storage_backend::ManualClock;
use serde_json::{Value, json};

/// Seconds since the epoch the clock starts at.
const BASE: u64 = 1_800_000_000;

fn from<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

/// A temporary S3 root holding the buckets `in` and `out`.
struct Root {
    dir: tempfile::TempDir,
}

impl Root {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        for bucket in ["in", "out"] {
            std::fs::create_dir_all(dir.path().join(bucket)).unwrap();
        }
        Self { dir }
    }

    fn path(&self) -> &Path {
        self.dir.path()
    }

    /// Write object `key` in bucket `in` as `text`.
    fn write(&self, key: &str, text: &str) -> u64 {
        let path = self.path().join("in").join(key);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, text).unwrap();
        text.len() as u64
    }

    /// Write object `key` with one line per value.
    fn lines(&self, key: &str, lines: &[Value]) -> u64 {
        let text: String = lines.iter().map(|l| format!("{l}\n")).collect();
        self.write(key, &text)
    }

    /// The folder of an operation's manifest (`suffix` "") or of its
    /// reports (`suffix` "-0"), below `prefix` in bucket `out`.
    fn job(&self, prefix: &str, arn: &str, suffix: &str) -> PathBuf {
        let id = arn.rsplit('/').next().unwrap();
        let colon = if cfg!(windows) { "%3A" } else { ":" };
        self.path()
            .join("out")
            .join(prefix)
            .join("AWSDynamoDB/BulkOperation")
            .join(format!("000000000000{colon}{id}{suffix}"))
    }

    fn manifest(&self, prefix: &str, arn: &str) -> Vec<Value> {
        let text =
            std::fs::read_to_string(self.job(prefix, arn, "").join("manifest-files.json")).unwrap();
        text.lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect()
    }

    /// The lines of a report (`errors` or `condition-check-failures`), or
    /// `None` when it has no file.
    fn report(&self, prefix: &str, arn: &str, kind: &str) -> Option<Vec<Value>> {
        let path = self
            .job(prefix, arn, "-0")
            .join("output")
            .join(kind)
            .join("output-00000.json.gz");
        path.exists().then(|| gunzip_lines(&path))
    }
}

fn gunzip_lines(path: &Path) -> Vec<Value> {
    use std::io::Read;
    let mut text = String::new();
    flate2::read::MultiGzDecoder::new(std::fs::File::open(path).unwrap())
        .read_to_string(&mut text)
        .unwrap();
    text.lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

/// Lines as a set of their JSON text, for comparing reports whose order
/// DynamoDB doesn't keep.
fn as_set(lines: &[Value]) -> BTreeSet<String> {
    lines.iter().map(Value::to_string).collect()
}

/// A database on a manual clock at `BASE`, with `root` as its S3 root.
fn database(root: &Root) -> (Database, ManualClock) {
    let clock = ManualClock::new(BASE);
    let db = Database::memory_with_clock(clock.arc())
        .unwrap()
        .with_s3_root(root.path())
        .unwrap();
    (db, clock)
}

fn hash_table(db: &Database, name: &str) {
    db.create_table(from(json!({
        "TableName": name,
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST"
    })))
    .unwrap();
}

fn put(db: &Database, table: &str, item: Value) {
    db.put_item(from(json!({"TableName": table, "Item": item})))
        .unwrap();
}

/// A start request for `table` reading all of bucket `in` as DynamoDB JSON
/// and writing both reports to bucket `out`.
fn request(table: &str) -> Value {
    json!({
        "ClientToken": uuid::Uuid::new_v4().to_string(),
        "TableName": table,
        "InputS3Configuration": {"S3Bucket": "in", "InputFormat": "DYNAMODB_JSON"},
        "OutputS3Configuration": {
            "S3Bucket": "out",
            "OutputType": ["ERROR", "CONDITION_CHECK_FAILURE"]
        }
    })
}

fn start(db: &Database, body: Value) -> Value {
    serde_json::to_value(
        db.start_bulk_put_items(from(body))
            .unwrap()
            .bulk_operation_description,
    )
    .unwrap()
}

fn start_arn(db: &Database, body: Value) -> String {
    start(db, body)["BulkOperationArn"]
        .as_str()
        .unwrap()
        .to_string()
}

fn refused(db: &Database, body: Value) -> String {
    db.start_bulk_put_items(from(body)).unwrap_err().to_string()
}

fn describe(db: &Database, arn: &str) -> Value {
    serde_json::to_value(
        db.describe_bulk_operation(from(json!({"BulkOperationArn": arn})))
            .unwrap()
            .bulk_operation_description,
    )
    .unwrap()
}

/// Describe the operation until it has ended, for up to 60 seconds.
fn wait(db: &Database, arn: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let description = describe(db, arn);
        let status = description["BulkOperationStatus"].as_str().unwrap();
        if status != "IN_PROGRESS" && status != "CANCELLING" {
            return description;
        }
        assert!(Instant::now() < deadline, "still {status}: {description}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Start, then wait for the end.
fn run(db: &Database, body: Value) -> (String, Value) {
    let arn = start_arn(db, body);
    let ended = wait(db, &arn);
    (arn, ended)
}

fn scan(db: &Database, table: &str) -> Vec<Value> {
    let items = db
        .scan(from(json!({"TableName": table})))
        .unwrap()
        .items
        .unwrap_or_default();
    let mut items: Vec<Value> = items
        .into_iter()
        .map(|i| serde_json::to_value(i).unwrap())
        .collect();
    items.sort_by_key(|i| i["pk"]["S"].as_str().unwrap_or("").to_string());
    items
}

/// Both byte counts are present and equal to `total`.
fn assert_bytes(description: &Value, total: u64) {
    assert_eq!(
        description["TotalInputBytes"].as_u64(),
        Some(total),
        "{description}"
    );
    assert_eq!(
        description["ProcessedInputBytes"].as_u64(),
        Some(total),
        "{description}"
    );
}

fn tiny(pk: &str) -> Value {
    json!({"Item": {"pk": {"S": pk}}})
}

/// Every stream record of `table`, from the start of its one shard.
fn stream_records(db: &Database, table: &str) -> Vec<Value> {
    let arn = db
        .describe_table(from(json!({"TableName": table})))
        .unwrap()
        .table
        .latest_stream_arn
        .unwrap();
    let shards = db
        .describe_stream(from(json!({"StreamArn": arn})))
        .unwrap()
        .stream_description
        .shards;
    let mut records = Vec::new();
    for shard in shards {
        let iterator = db
            .get_shard_iterator(from(json!({
                "StreamArn": arn,
                "ShardId": shard.shard_id,
                "ShardIteratorType": "TRIM_HORIZON"
            })))
            .unwrap()
            .shard_iterator
            .unwrap();
        let got = db
            .get_records(from(json!({"ShardIterator": iterator, "Limit": 1000})))
            .unwrap();
        records.extend(
            got.records
                .into_iter()
                .map(|r| serde_json::to_value(r).unwrap()),
        );
    }
    records
}

#[test]
fn a_start_answers_with_the_captured_keys_and_the_run_fills_every_index_and_the_stream() {
    let root = Root::new();
    let (db, clock) = database(&root);
    db.create_table(from(json!({
        "TableName": "Things",
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"}
        ],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
            {"AttributeName": "g", "AttributeType": "S"},
            {"AttributeName": "l", "AttributeType": "S"}
        ],
        "GlobalSecondaryIndexes": [{
            "IndexName": "by_g",
            "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"}
        }],
        "LocalSecondaryIndexes": [{
            "IndexName": "by_l",
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "l", "KeyType": "RANGE"}
            ],
            "Projection": {"ProjectionType": "ALL"}
        }],
        "VectorIndexes": [{
            "IndexName": "vix",
            "VectorAttribute": {"AttributeName": "embedding"},
            "Dimensions": 3,
            "DistanceFunction": "COSINE",
            "Projection": {"ProjectionType": "ALL"}
        }],
        "BillingMode": "PAY_PER_REQUEST",
        "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_AND_OLD_IMAGES"}
    })))
    .unwrap();
    // Past the vector index's creation window.
    clock.tick(Duration::from_secs(3600));
    let full = |n: u32| {
        json!({"Item": {
            "pk": {"S": format!("p{n}")},
            "sk": {"S": "s"},
            "g": {"S": "g"},
            "l": {"S": "l"},
            "embedding": {"L": [{"N": "1"}, {"N": "0"}, {"N": "0"}]}
        }})
    };
    let bare = |n: u32| json!({"Item": {"pk": {"S": format!("p{n}")}, "sk": {"S": "s"}}});
    let total = root.lines("a.json", &[full(0), full(1), full(2)])
        + root.lines("nested/b.json", &[bare(3), bare(4)]);

    let mut body = request("Things");
    body["MaxWriteRequestUnits"] = 2048.into();
    let started = start(&db, body.clone());
    let keys: BTreeSet<&str> = started
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(
        keys,
        BTreeSet::from([
            "BulkOperationArn",
            "BulkOperationStatus",
            "ClientToken",
            "FailedItemCount",
            "InputS3Configuration",
            "MaxWriteRequestUnits",
            "OutputS3Configuration",
            "PerformanceTier",
            "ProcessedItemCount",
            "StartTime",
            "TableDetails",
        ])
    );
    assert_eq!(started["BulkOperationStatus"], "IN_PROGRESS");
    assert_eq!(started["ClientToken"], body["ClientToken"]);
    assert_eq!(started["FailedItemCount"], 0);
    assert_eq!(started["ProcessedItemCount"], 0);
    assert_eq!(started["PerformanceTier"], "STANDARD");
    assert_eq!(
        started["InputS3Configuration"],
        json!({
            "S3Bucket": "in",
            "S3BucketOwner": "000000000000",
            "InputFormat": "DYNAMODB_JSON",
            "InputCompressionType": "NONE"
        })
    );
    assert_eq!(
        started["OutputS3Configuration"]["S3BucketOwner"],
        "000000000000"
    );
    let arn = started["BulkOperationArn"].as_str().unwrap();
    // The id is the start's epoch milliseconds in 14 digits, a hyphen and
    // eight hex characters.
    let id = arn
        .strip_prefix("arn:aws:dynamodb:dynoxide:000000000000:bulk-operation/")
        .unwrap();
    assert!(
        id.starts_with(&format!("0{}", (BASE + 3600) * 1000)),
        "{id}"
    );
    assert_eq!(started["StartTime"].as_f64(), Some((BASE + 3600) as f64));

    let ended = wait(&db, arn);
    assert_eq!(ended["BulkOperationStatus"], "COMPLETED", "{ended}");
    assert_eq!(ended["ProcessedItemCount"], 5);
    assert_eq!(ended["FailedItemCount"], 0);
    assert_bytes(&ended, total);
    assert_eq!(ended["TableDetails"][0]["TableName"], "Things");
    // Each item under 1 KB counts 1,024 bytes for the table and for each
    // secondary index it is in; the vector index counts its own bytes, as
    // PutItem reports them.
    assert_eq!(
        ended["BulkOperationUsage"],
        json!([{
            "TableName": "Things",
            "BulkPutBytes": 5 * 1024 + 3 * 1024 + 3 * 1024,
            "Table": {"BulkPutBytes": 5 * 1024},
            "GlobalSecondaryIndexes": {"by_g": {"BulkPutBytes": 3 * 1024}},
            "LocalSecondaryIndexes": {"by_l": {"BulkPutBytes": 3 * 1024}},
            "VectorIndexes": {"vix": {"BulkPutVectorBytes": 3 * 1024}}
        }])
    );

    assert_eq!(scan(&db, "Things").len(), 5);
    let by_g = db
        .query(from(json!({
            "TableName": "Things",
            "IndexName": "by_g",
            "KeyConditionExpression": "g = :g",
            "ExpressionAttributeValues": {":g": {"S": "g"}}
        })))
        .unwrap();
    assert_eq!(by_g.count, 3);
    let by_l = db
        .query(from(json!({
            "TableName": "Things",
            "IndexName": "by_l",
            "KeyConditionExpression": "pk = :p",
            "ExpressionAttributeValues": {":p": {"S": "p0"}}
        })))
        .unwrap();
    assert_eq!(by_l.count, 1);
    let found = db
        .search_vectors(from(json!({
            "TableName": "Things",
            "IndexName": "vix",
            "SearchVector": [{"N": "1"}, {"N": "0"}, {"N": "0"}],
            "TopK": 10
        })))
        .unwrap();
    assert_eq!(found.search_results.len(), 3);
    assert_eq!(stream_records(&db, "Things").len(), 5);
    // Nothing to report: only the manifest is written, each object read to
    // its end.
    assert_eq!(root.report("", arn, "errors"), None);
    assert_eq!(root.report("", arn, "condition-check-failures"), None);
    let manifest = root.manifest("", arn);
    let md5 = |key: &str| {
        format!(
            "{:x}",
            md5::compute(std::fs::read(root.path().join("in").join(key)).unwrap())
        )
    };
    assert_eq!(
        manifest,
        [
            json!({
                "inputSourceArn": "arn:aws:s3:::in/a.json",
                "fileProcessingStatus": "FULLY_PROCESSED",
                "processedRanges": [[0, 2]],
                "etag": md5("a.json")
            }),
            json!({
                "inputSourceArn": "arn:aws:s3:::in/nested/b.json",
                "fileProcessingStatus": "FULLY_PROCESSED",
                "processedRanges": [[0, 1]],
                "etag": md5("nested/b.json")
            }),
        ]
    );
}

/// The keys of `table`'s stream records an `AT_TIMESTAMP` iterator at `at`
/// finds, across every shard, sorted.
fn keys_from(db: &Database, table: &str, at: f64) -> Vec<String> {
    let stream = db
        .describe_table(from(json!({"TableName": table})))
        .unwrap()
        .table
        .latest_stream_arn
        .unwrap();
    let shards = db
        .describe_stream(from(json!({"StreamArn": stream})))
        .unwrap()
        .stream_description
        .shards;
    let mut keys = Vec::new();
    for shard in shards {
        let iterator = db
            .get_shard_iterator(from(json!({
                "StreamArn": stream,
                "ShardId": shard.shard_id,
                "ShardIteratorType": "AT_TIMESTAMP",
                "Timestamp": at
            })))
            .unwrap()
            .shard_iterator
            .unwrap();
        for record in db
            .get_records(from(json!({"ShardIterator": iterator})))
            .unwrap()
            .records
        {
            let record = serde_json::to_value(record).unwrap();
            keys.push(
                record["dynamodb"]["Keys"]["pk"]["S"]
                    .as_str()
                    .unwrap()
                    .to_string(),
            );
        }
    }
    keys.sort();
    keys
}

#[test]
fn stream_records_from_a_bulk_put_keep_their_write_time_in_milliseconds_as_putitem_s_do() {
    let root = Root::new();
    let (db, clock) = database(&root);
    db.create_table(from(json!({
        "TableName": "Events",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST",
        "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"}
    })))
    .unwrap();
    clock.tick(Duration::from_millis(250));
    put(&db, "Events", json!({"pk": {"S": "by-putitem"}}));
    root.lines("a.json", &[tiny("by-bulk-1"), tiny("by-bulk-2")]);
    clock.tick(Duration::from_millis(500));
    run(&db, request("Events"));
    // GetRecords shows the second each record was written in.
    for record in stream_records(&db, "Events") {
        assert_eq!(
            record["dynamodb"]["ApproximateCreationDateTime"].as_f64(),
            Some(BASE as f64)
        );
    }
    // AT_TIMESTAMP finds each record by the millisecond it was written in:
    // PutItem's at .250, the bulk put's at .750.
    let base = BASE as f64;
    assert_eq!(
        keys_from(&db, "Events", base + 0.25),
        ["by-bulk-1", "by-bulk-2", "by-putitem"]
    );
    assert_eq!(
        keys_from(&db, "Events", base + 0.251),
        ["by-bulk-1", "by-bulk-2"]
    );
    assert_eq!(
        keys_from(&db, "Events", base + 0.75),
        ["by-bulk-1", "by-bulk-2"]
    );
    assert!(keys_from(&db, "Events", base + 0.751).is_empty());
}

#[test]
fn with_point_in_time_recovery_on_a_bulk_put_is_journalled_like_putitem() {
    let root = Root::new();
    let (db, clock) = database(&root);
    hash_table(&db, "Journalled");
    db.update_continuous_backups(from(json!({
        "TableName": "Journalled",
        "PointInTimeRecoverySpecification": {"PointInTimeRecoveryEnabled": true}
    })))
    .unwrap();
    clock.tick(Duration::from_secs(10));
    put(&db, "Journalled", json!({"pk": {"S": "before"}}));
    clock.tick(Duration::from_secs(10));
    root.lines("a.json", &[tiny("bulk-1"), tiny("bulk-2")]);
    let (_, ended) = run(&db, request("Journalled"));
    assert_eq!(ended["BulkOperationStatus"], "COMPLETED");
    clock.tick(Duration::from_secs(10));

    let restore = |target: &str, at: f64| {
        db.restore_table_to_point_in_time(from(json!({
            "SourceTableName": "Journalled",
            "TargetTableName": target,
            "RestoreDateTime": at
        })))
        .unwrap();
        scan(&db, target)
            .iter()
            .map(|i| i["pk"]["S"].as_str().unwrap().to_string())
            .collect::<Vec<_>>()
    };
    assert_eq!(restore("before_bulk", (BASE + 15) as f64), ["before"]);
    assert_eq!(
        restore("after_bulk", (BASE + 25) as f64),
        ["before", "bulk-1", "bulk-2"]
    );
}

#[test]
fn a_record_whose_condition_fails_is_reported_counted_as_processed_and_leaves_no_stream_record() {
    let root = Root::new();
    let (db, _) = database(&root);
    db.create_table(from(json!({
        "TableName": "Guarded",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST",
        "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"}
    })))
    .unwrap();
    put(
        &db,
        "Guarded",
        json!({"pk": {"S": "taken"}, "v": {"S": "old"}}),
    );
    root.lines(
        "a.json",
        &[
            json!({"Item": {"pk": {"S": "taken"}, "v": {"S": "new"}},
                   "ConditionExpression": "attribute_not_exists(pk)"}),
            tiny("free"),
        ],
    );
    let (arn, ended) = run(&db, request("Guarded"));
    assert_eq!(ended["BulkOperationStatus"], "COMPLETED", "{ended}");
    assert_eq!(ended["ProcessedItemCount"], 2);
    assert_eq!(ended["FailedItemCount"], 0);
    // One record from the PutItem before, one from the record written.
    assert_eq!(stream_records(&db, "Guarded").len(), 2);
    assert_eq!(root.report("", &arn, "errors"), None);
    assert_eq!(
        root.report("", &arn, "condition-check-failures").unwrap(),
        [json!({
            "itemLocation": {"inputSourceArn": "arn:aws:s3:::in/a.json", "itemIndex": 0},
            "errorMessages": ["The conditional request failed"],
            "newImage": {"Item": {"pk": {"S": "taken"}, "v": {"S": "new"}}},
            "oldImage": {"Item": {"pk": {"S": "taken"}, "v": {"S": "old"}}}
        })]
    );
}

#[test]
fn an_object_of_record_faults_and_condition_failures_ends_completed_with_errors() {
    let root = Root::new();
    let (db, _) = database(&root);
    hash_table(&db, "Mixed");
    put(&db, "Mixed", json!({"pk": {"S": "existing"}}));
    let big = "x".repeat(410 * 1024);
    let text = [
        tiny("good-0").to_string(),
        tiny("good-1").to_string(),
        json!({"Item": {"pk": {"S": "existing"}, "n": {"S": "new"}},
               "ConditionExpression": "attribute_not_exists(pk)"})
        .to_string(),
        String::new(),
        json!({"Item": {"pk": {"S": "good-3"}},
               "ConditionExpression": "attribute_not_exists(#k)",
               "ExpressionAttributeNames": {"#k": "pk"}})
        .to_string(),
        json!({"Item": {"x": {"S": "no key"}}}).to_string(),
        json!({"Item": {"pk": {"N": "5"}}}).to_string(),
        json!({"Item": {"pk": {"S": "big"}, "d": {"S": big}}}).to_string(),
        json!({"Item": {"pk": {"S": "syntax"}}, "ConditionExpression": "attribute_not_exists("})
            .to_string(),
        json!({"Item": {"pk": {"S": "undefined"}}, "ConditionExpression": "pk = :nope"})
            .to_string(),
        json!({"Item": {}}).to_string(),
        json!({"Item": {"pk": {"S": "good-10"}},
               "ConditionExpression": "attribute_not_exists(pk) OR pk <> :v",
               "ExpressionAttributeValues": {":v": {"S": "x"}}})
        .to_string(),
        json!({"Item": {"pk": {"S": "missing"}},
               "ConditionExpression": "attribute_exists(pk)"})
        .to_string(),
        "   \t".to_string(),
        tiny("good-12").to_string(),
        tiny("good-13").to_string(),
        tiny("good-14").to_string(),
    ]
    .join("\n")
        + "\n";
    assert_eq!(text.lines().count(), 17);
    let total = root.write("a.json", &text);
    let (arn, ended) = run(&db, request("Mixed"));
    assert_eq!(
        ended["BulkOperationStatus"], "COMPLETED_WITH_ERRORS",
        "{ended}"
    );
    assert_eq!(ended["ProcessedItemCount"], 15);
    assert_eq!(ended["FailedItemCount"], 6);
    assert_bytes(&ended, total);
    // Seven tiny items written and two condition failures, one on a tiny
    // existing item and one on a missing item, at 1,024 bytes each.
    assert_eq!(ended["BulkOperationUsage"][0]["BulkPutBytes"], 9 * 1024);
    let source = "arn:aws:s3:::in/a.json";
    let error = |index: u64, message: &str, image: Option<Value>| {
        let mut line = json!({
            "itemLocation": {"inputSourceArn": source, "itemIndex": index},
            "errorMessages": [message]
        });
        if let Some(item) = image {
            line["newImage"] = json!({"Item": item});
        }
        line
    };
    let missing_key = "One or more parameter values were invalid: Missing the key pk in the item";
    assert_eq!(
        as_set(&root.report("", &arn, "errors").unwrap()),
        as_set(&[
            error(4, missing_key, Some(json!({"x": {"S": "no key"}}))),
            error(
                5,
                "One or more parameter values were invalid: Type mismatch for key pk expected: \
                 S actual: N",
                None
            ),
            error(6, "Item size has exceeded the maximum allowed size", None),
            error(7, "Syntax error; token: \"<EOF>\", near: \"(\"", None),
            error(
                8,
                "An expression attribute value used in expression is not defined; attribute \
                 value: :nope",
                None
            ),
            error(9, missing_key, None),
        ])
    );
    assert_eq!(
        as_set(&root.report("", &arn, "condition-check-failures").unwrap()),
        as_set(&[
            json!({
                "itemLocation": {"inputSourceArn": source, "itemIndex": 2},
                "errorMessages": ["The conditional request failed"],
                "newImage": {"Item": {"pk": {"S": "existing"}, "n": {"S": "new"}}},
                "oldImage": {"Item": {"pk": {"S": "existing"}}}
            }),
            json!({
                "itemLocation": {"inputSourceArn": source, "itemIndex": 11},
                "errorMessages": ["The conditional request failed"],
                "newImage": {"Item": {"pk": {"S": "missing"}}}
            }),
        ])
    );
    // The blank and whitespace-only lines take no index.
    assert_eq!(
        root.manifest("", &arn)[0]["processedRanges"],
        json!([[0, 14]])
    );
    let written: Vec<String> = scan(&db, "Mixed")
        .iter()
        .map(|i| i["pk"]["S"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(
        written,
        [
            "existing", "good-0", "good-1", "good-10", "good-12", "good-13", "good-14", "good-3"
        ]
    );
}

#[test]
fn an_empty_string_key_among_good_records_is_reported_alone() {
    let root = Root::new();
    let (db, _) = database(&root);
    hash_table(&db, "Keys");
    root.lines(
        "a.json",
        &[tiny("a"), json!({"Item": {"pk": {"S": ""}}}), tiny("b")],
    );
    let (arn, ended) = run(&db, request("Keys"));
    assert_eq!(ended["BulkOperationStatus"], "COMPLETED_WITH_ERRORS");
    assert_eq!(ended["FailedItemCount"], 1);
    let errors = root.report("", &arn, "errors").unwrap();
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0]["itemLocation"]["itemIndex"], 1);
    assert_eq!(scan(&db, "Keys").len(), 2);
}

#[test]
fn objects_stopped_at_a_bad_line_end_completed_with_errors_with_their_first_record_written() {
    let root = Root::new();
    let (db, _) = database(&root);
    hash_table(&db, "Stops");
    let mut total = 0;
    let bad = [
        ("a-stops", "{\"Item\": {\"pk\": {\"S\": \"open\""),
        ("b-unknown-field", "{\"Foo\": 1}"),
        ("c-no-item", "{}"),
        (
            "d-dup-item",
            "{\"Item\": {\"pk\": {\"S\": \"x\"}}, \"Item\": {\"pk\": {\"S\": \"y\"}}}",
        ),
    ];
    for (key, line) in bad {
        total += root.write(
            &format!("{key}.json"),
            &format!(
                "{}\n{line}\n{}\n",
                tiny(&format!("{key}-first")),
                tiny(&format!("{key}-third"))
            ),
        );
    }
    total += root.lines("e-good.json", &[tiny("e-1"), tiny("e-2")]);
    let (arn, ended) = run(&db, request("Stops"));
    assert_eq!(
        ended["BulkOperationStatus"], "COMPLETED_WITH_ERRORS",
        "{ended}"
    );
    assert_eq!(ended["ProcessedItemCount"], 10);
    assert_eq!(ended["FailedItemCount"], 4);
    assert_bytes(&ended, total);
    assert_eq!(ended["BulkOperationUsage"][0]["BulkPutBytes"], 6 * 1024);
    let stop = |key: &str, message: &str| {
        json!({
            "itemLocation": {"inputSourceArn": format!("arn:aws:s3:::in/{key}.json")},
            "errorMessages": [format!("{message} Remainder of the file will not be processed.")]
        })
    };
    assert_eq!(
        as_set(&root.report("", &arn, "errors").unwrap()),
        as_set(&[
            stop("a-stops", "Unexpected token."),
            stop(
                "b-unknown-field",
                "Unexpected top-level field. Expected one of [Item, ConditionExpression, \
                 ExpressionAttributeNames, ExpressionAttributeValues]."
            ),
            stop("c-no-item", "Expected 'Item' top level container."),
            stop("d-dup-item", "Expected character }."),
        ])
    );
    let ranges: Vec<(String, Value)> = root
        .manifest("", &arn)
        .iter()
        .map(|l| {
            (
                l["fileProcessingStatus"].as_str().unwrap().to_string(),
                l["processedRanges"].clone(),
            )
        })
        .collect();
    let partly = ("PARTIALLY_PROCESSED".to_string(), json!([[0, 0]]));
    assert_eq!(
        ranges,
        [
            partly.clone(),
            partly.clone(),
            partly.clone(),
            partly,
            ("FULLY_PROCESSED".to_string(), json!([[0, 1]])),
        ]
    );
    let written: Vec<String> = scan(&db, "Stops")
        .iter()
        .map(|i| i["pk"]["S"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(
        written,
        [
            "a-stops-first",
            "b-unknown-field-first",
            "c-no-item-first",
            "d-dup-item-first",
            "e-1",
            "e-2"
        ]
    );
}

#[test]
fn a_condition_failure_on_an_existing_item_meters_the_existing_item() {
    let root = Root::new();
    let (db, _) = database(&root);
    hash_table(&db, "Metered");
    // pk "existing" (2 + 8 bytes) and d of 2,000 characters (1 + 2,000
    // bytes): 2,011 bytes.
    let existing = json!({"pk": {"S": "existing"}, "d": {"S": "y".repeat(2000)}});
    put(&db, "Metered", existing);
    root.lines(
        "a.json",
        &[
            json!({"Item": {"pk": {"S": "existing"}, "d": {"S": "z".repeat(3000)}},
                 "ConditionExpression": "attribute_not_exists(pk)"}),
        ],
    );
    let (_, ended) = run(&db, request("Metered"));
    assert_eq!(
        ended["BulkOperationUsage"][0]["BulkPutBytes"], 2011,
        "{ended}"
    );
}

#[test]
fn reports_go_below_the_output_prefix_and_only_the_requested_types_are_written() {
    let root = Root::new();
    let (db, _) = database(&root);
    hash_table(&db, "Paths");
    put(&db, "Paths", json!({"pk": {"S": "taken"}}));
    root.lines(
        "a.json",
        &[
            json!({"Item": {"pk": {"S": "taken"}}, "ConditionExpression": "attribute_not_exists(pk)"}),
            json!({"Item": {}}),
        ],
    );
    // A prefix with no trailing slash gets one; a prefix with one keeps it.
    for prefix in ["out/runs/first", "reports/"] {
        let mut body = request("Paths");
        body["OutputS3Configuration"]["S3KeyPrefix"] = prefix.into();
        let (arn, _) = run(&db, body);
        let folder = prefix.trim_end_matches('/');
        assert_eq!(root.manifest(folder, &arn).len(), 1);
        assert_eq!(root.report(folder, &arn, "errors").unwrap().len(), 1);
        assert_eq!(
            root.report(folder, &arn, "condition-check-failures")
                .unwrap()
                .len(),
            1
        );
    }
    // Only ERROR asked for: no condition report.
    let mut body = request("Paths");
    body["OutputS3Configuration"]["OutputType"] = json!(["ERROR"]);
    let (arn, _) = run(&db, body);
    assert!(root.report("", &arn, "errors").is_some());
    assert!(root.report("", &arn, "condition-check-failures").is_none());
    // Only a condition failure: the manifest and the condition report.
    std::fs::remove_file(root.path().join("in/a.json")).unwrap();
    root.lines(
        "c.json",
        &[json!({"Item": {"pk": {"S": "taken"}}, "ConditionExpression": "attribute_not_exists(pk)"})],
    );
    let (arn, _) = run(&db, request("Paths"));
    assert!(root.report("", &arn, "errors").is_none());
    assert!(root.report("", &arn, "condition-check-failures").is_some());
}

#[test]
fn a_key_prefix_is_a_plain_prefix_of_the_whole_key() {
    let root = Root::new();
    let (db, _) = database(&root);
    hash_table(&db, "Prefixed");
    root.lines("q/x.json", &[tiny("x")]);
    root.lines("q/x.json.more", &[tiny("x-more")]);
    root.lines("q/xy.json", &[tiny("xy")]);
    let mut body = request("Prefixed");
    body["InputS3Configuration"]["S3KeyPrefix"] = "q/x.json".into();
    let (arn, ended) = run(&db, body);
    assert_eq!(ended["ProcessedItemCount"], 2);
    let read: Vec<&str> = root
        .manifest("", &arn)
        .iter()
        .map(|l| {
            l["inputSourceArn"]
                .as_str()
                .unwrap()
                .rsplit('/')
                .next()
                .unwrap()
        })
        .map(|s| {
            if s == "x.json" {
                "x.json"
            } else {
                "x.json.more"
            }
        })
        .collect();
    assert_eq!(read, ["x.json", "x.json.more"]);
}

#[test]
fn a_start_by_table_arn_describes_the_bare_name() {
    let root = Root::new();
    let (db, _) = database(&root);
    hash_table(&db, "Named");
    root.lines("a.json", &[tiny("a")]);
    let table_arn = db
        .describe_table(from(json!({"TableName": "Named"})))
        .unwrap()
        .table
        .table_arn;
    let (_, ended) = run(&db, request(&table_arn));
    assert!(ended.get("TableName").is_none());
    assert_eq!(ended["TableDetails"][0]["TableName"], "Named");
    assert_eq!(ended["BulkOperationUsage"][0]["TableName"], "Named");
}

#[test]
fn describe_and_cancel_answer_unknown_malformed_and_ended_operations() {
    let root = Root::new();
    let (db, _) = database(&root);
    for arn in [
        "arn:aws:dynamodb:dynoxide:000000000000:bulk-operation/01796228296813-0a1b2c3d",
        "arn:aws:dynamodb:us-west-2:000000000000:bulk-operation/01796228296813-0a1b2c3d",
    ] {
        let message = format!("Bulk operation with arn: {arn} does not exist");
        let described = db
            .describe_bulk_operation(from(json!({"BulkOperationArn": arn})))
            .unwrap_err();
        assert_eq!(described.to_string(), message);
        let cancelled = db
            .cancel_bulk_operation(from(json!({"BulkOperationArn": arn})))
            .unwrap_err();
        assert_eq!(cancelled.to_string(), message);
    }
    let malformed = db
        .describe_bulk_operation(from(json!({"BulkOperationArn": "abc"})))
        .unwrap_err();
    assert_eq!(malformed.to_string(), "Invalid Bulk operation ARN");

    hash_table(&db, "Ended");
    root.lines("a.json", &[tiny("a")]);
    let (arn, ended) = run(&db, request("Ended"));
    assert_eq!(ended["BulkOperationStatus"], "COMPLETED");
    for _ in 0..2 {
        let refused = db
            .cancel_bulk_operation(from(json!({"BulkOperationArn": arn})))
            .unwrap_err();
        assert_eq!(
            refused.to_string(),
            "Invalid Request: Operation already in terminal state: COMPLETED"
        );
    }
    assert_eq!(describe(&db, &arn), ended);
}

#[test]
fn list_pages_newest_first_with_160_character_tokens() {
    let root = Root::new();
    let (db, clock) = database(&root);
    root.lines("a.json", &[tiny("a")]);
    let mut arns = Vec::new();
    for n in 0..12 {
        let table = format!("Table{n:02}");
        hash_table(&db, &table);
        arns.push(run(&db, request(&table)).0);
        clock.tick(Duration::from_secs(1));
    }
    arns.reverse();
    let list =
        |body: Value| serde_json::to_value(db.list_bulk_operations(from(body)).unwrap()).unwrap();

    let first = list(json!({}));
    let summaries = first["BulkOperationsSummaryList"].as_array().unwrap();
    assert_eq!(summaries.len(), 10);
    let keys: BTreeSet<&str> = summaries[0]
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(
        keys,
        BTreeSet::from([
            "BulkOperationArn",
            "BulkOperationStatus",
            "EndTime",
            "StartTime"
        ])
    );
    assert!(first["NextToken"].is_string());

    for size in [1, 2, 25] {
        let mut seen = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let mut body = json!({"MaxResults": size});
            if let Some(token) = &token {
                body["NextToken"] = token.clone().into();
            }
            let page = list(body);
            let summaries = page["BulkOperationsSummaryList"].as_array().unwrap();
            assert!(summaries.len() <= size);
            seen.extend(
                summaries
                    .iter()
                    .map(|s| s["BulkOperationArn"].as_str().unwrap().to_string()),
            );
            match page["NextToken"].as_str() {
                Some(next) => {
                    assert_eq!(next.len(), 160);
                    assert!(
                        next.bytes()
                            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                    );
                    token = Some(next.to_string());
                }
                None => break,
            }
        }
        assert_eq!(seen, arns, "pages of {size}");
    }

    // Not captured: a well-formed token Dynoxide didn't give.
    let foreign = db
        .list_bulk_operations(from(json!({"NextToken": "ab".repeat(80)})))
        .unwrap_err();
    assert_eq!(
        foreign.to_string(),
        "Invalid Request: The NextToken was not given by ListBulkOperations"
    );

    // Not captured: after 90 days an operation is no longer listed, and is
    // still described.
    clock.tick(Duration::from_secs(91 * 24 * 3600));
    let later = list(json!({}));
    assert_eq!(later["BulkOperationsSummaryList"], json!([]));
    assert_eq!(describe(&db, &arns[0])["BulkOperationStatus"], "COMPLETED");
}

#[test]
fn without_an_s3_root_the_operation_fails_naming_the_setting() {
    let db = Database::memory().unwrap();
    hash_table(&db, "Rootless");
    let (_, ended) = run(&db, request("Rootless"));
    assert_eq!(ended["BulkOperationStatus"], "FAILED");
    assert_eq!(ended["FailureCode"], "S3AccessDenied");
    assert!(
        ended["FailureMessage"]
            .as_str()
            .unwrap()
            .contains("--s3-root"),
        "{ended}"
    );
}

#[test]
fn a_bad_output_prefix_fails_the_operation_before_any_item_is_written() {
    let root = Root::new();
    let (db, _) = database(&root);
    hash_table(&db, "Prefix");
    root.lines("a.json", &[tiny("a")]);
    let mut body = request("Prefix");
    body["OutputS3Configuration"]["S3KeyPrefix"] = "out/../elsewhere".into();
    let (_, ended) = run(&db, body);
    assert_eq!(ended["BulkOperationStatus"], "FAILED", "{ended}");
    assert_eq!(ended["ProcessedItemCount"], 0);
    assert!(scan(&db, "Prefix").is_empty());
}

#[test]
fn a_start_is_refused_while_an_index_is_being_built() {
    // A GSI being built under strict timing was captured; a vector index in
    // its creation window, with strict timing off, is inferred from it.
    const ONGOING: &str = "Table has ongoing index operations, please wait and try again";
    let root = Root::new();
    let clock = ManualClock::new(BASE);
    let db = Database::memory_with_clock(clock.arc())
        .unwrap()
        .with_s3_root(root.path())
        .unwrap()
        .with_strict_timing(true);
    hash_table(&db, "Building");
    for _ in 0..2 {
        db.describe_table(from(json!({"TableName": "Building"})))
            .unwrap();
    }
    db.update_table(from(json!({
        "TableName": "Building",
        "AttributeDefinitions": [{"AttributeName": "g", "AttributeType": "S"}],
        "GlobalSecondaryIndexUpdates": [{"Create": {
            "IndexName": "by_g",
            "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"}
        }}]
    })))
    .unwrap();
    assert_eq!(refused(&db, request("Building")), ONGOING);

    let (db, _) = database(&root);
    hash_table(&db, "Vectors");
    db.update_table(from(json!({
        "TableName": "Vectors",
        "VectorIndexUpdates": [{"Create": {
            "IndexName": "vix",
            "VectorAttribute": {"AttributeName": "embedding"},
            "Dimensions": 3,
            "DistanceFunction": "COSINE",
            "Projection": {"ProjectionType": "ALL"}
        }}]
    })))
    .unwrap();
    assert_eq!(refused(&db, request("Vectors")), ONGOING);
}

#[test]
fn the_captured_start_refusals_that_come_from_the_table() {
    let root = Root::new();
    let (db, clock) = database(&root);
    assert_eq!(
        refused(&db, request("absent")),
        "Requested resource not found: Table: absent not found"
    );
    // Tokens of 37, 64 and 1,000 characters reach the table lookup.
    for length in [37, 64, 1000] {
        let mut body = request("absent");
        body["ClientToken"] = "t".repeat(length).into();
        assert_eq!(
            refused(&db, body),
            "Requested resource not found: Table: absent not found"
        );
    }
    db.create_table(from(json!({
        "TableName": "WithVectors",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "VectorIndexes": [{
            "IndexName": "vix",
            "VectorAttribute": {"AttributeName": "embedding"},
            "Dimensions": 3,
            "DistanceFunction": "COSINE",
            "Projection": {"ProjectionType": "ALL"}
        }],
        "BillingMode": "PAY_PER_REQUEST"
    })))
    .unwrap();
    clock.tick(Duration::from_secs(3600));
    let mut body = request("WithVectors");
    body["PerformanceTier"] = "ACCELERATED".into();
    assert_eq!(
        refused(&db, body),
        "Invalid Request: Value provided for parameter PerformanceTier is not supported for \
         tables with vector indexes."
    );
}
