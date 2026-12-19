//! Tests of bulk put that stop the worker part way, make it fail, or lower
//! its limits, through the engine's test controls. Where a test pins an
//! answer DynamoDB gave, it says so; the rest pin Dynoxide's own choices.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use super::worker::{Act, Limits, Point};
use crate::Database;

fn from<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

/// A folder holding the S3 root, with buckets `in` and `out`, and a
/// database file beside it.
struct Folder {
    dir: tempfile::TempDir,
}

impl Folder {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        for bucket in ["in", "out"] {
            std::fs::create_dir_all(dir.path().join("s3").join(bucket)).unwrap();
        }
        Self { dir }
    }

    fn root(&self) -> PathBuf {
        self.dir.path().join("s3")
    }

    fn db_path(&self) -> String {
        self.dir
            .path()
            .join("db.sqlite")
            .to_string_lossy()
            .into_owned()
    }

    /// A database on the file, with the S3 root set.
    fn file_db(&self) -> Database {
        Database::new(&self.db_path())
            .unwrap()
            .with_s3_root(self.root())
            .unwrap()
    }

    /// Write object `key` in bucket `in`, one JSON value per line.
    fn object(&self, key: &str, lines: &[Value]) {
        let path = self.root().join("in").join(key);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let text: String = lines.iter().map(|l| format!("{l}\n")).collect();
        std::fs::write(path, text).unwrap();
    }

    /// Write `count` items, `p0` onwards, to object `key`.
    fn items(&self, key: &str, from: usize, count: usize) {
        let lines: Vec<Value> = (from..from + count)
            .map(|i| json!({"Item": {"pk": {"S": format!("p{i}")}}}))
            .collect();
        self.object(key, &lines);
    }

    fn snapshot(&self, name: &str) -> String {
        self.dir.path().join(name).to_string_lossy().into_owned()
    }
}

fn table(db: &Database, name: &str) {
    db.create_table(from(json!({
        "TableName": name,
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST"
    })))
    .unwrap();
}

fn add_gsi(db: &Database, table: &str, index: &str) {
    db.update_table(from(json!({
        "TableName": table,
        "AttributeDefinitions": [{"AttributeName": "g", "AttributeType": "S"}],
        "GlobalSecondaryIndexUpdates": [{"Create": {
            "IndexName": index,
            "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"}
        }}]
    })))
    .unwrap();
}

fn drop_gsi(db: &Database, table: &str, index: &str) {
    db.update_table(from(json!({
        "TableName": table,
        "GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": index}}]
    })))
    .unwrap();
}

fn start_request(table: &str) -> Value {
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

fn start(db: &Database, table: &str) -> String {
    db.start_bulk_put_items(from(start_request(table)))
        .unwrap()
        .bulk_operation_description
        .bulk_operation_arn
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
        let status = description["BulkOperationStatus"]
            .as_str()
            .unwrap()
            .to_string();
        if status != "IN_PROGRESS" && status != "CANCELLING" {
            return description;
        }
        assert!(Instant::now() < deadline, "still {status}: {description}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Wait up to 10 seconds for `done`.
fn until(done: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !done() {
        assert!(Instant::now() < deadline, "timed out");
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn count(db: &Database, table: &str) -> usize {
    db.scan(from(json!({"TableName": table})))
        .unwrap()
        .items
        .map_or(0, |items| items.len())
}

fn set_limits(db: &Database, change: impl FnOnce(&mut Limits)) {
    let mut limits = Limits::default();
    change(&mut limits);
    db.bulk_put.test_controls().limits = Some(limits);
}

fn set_hook(db: &Database, hook: impl Fn(Point) -> Act + Send + Sync + 'static) {
    db.bulk_put.test_controls().hook = Some(Arc::new(hook));
}

/// Hold the worker the first time it reaches a point `at` accepts: the first
/// `wait` on the barrier returns once it is held there, and the second lets
/// it go.
fn gate(db: &Database, at: impl Fn(Point) -> bool + Send + Sync + 'static) -> Arc<Barrier> {
    let barrier = Arc::new(Barrier::new(2));
    let held = Arc::clone(&barrier);
    let used = AtomicBool::new(false);
    set_hook(db, move |point| {
        if at(point) && !used.swap(true, Ordering::SeqCst) {
            held.wait();
            held.wait();
        }
        Act::Go
    });
    barrier
}

/// A gate run while the worker is held: `meanwhile` runs between the two
/// waits.
fn held(barrier: &Barrier, meanwhile: impl FnOnce()) {
    barrier.wait();
    meanwhile();
    barrier.wait();
}

/// The folder of the job's manifest, or with `-0`, of its reports.
fn job(folder: &Folder, arn: &str, suffix: &str) -> PathBuf {
    let id = arn.rsplit('/').next().unwrap();
    folder
        .root()
        .join("out/AWSDynamoDB/BulkOperation")
        .join(super::report::job_part(id, suffix))
}

fn manifest(folder: &Folder, arn: &str) -> Vec<Value> {
    let path = job(folder, arn, "").join("manifest-files.json");
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

/// Every operation row's status and owner, read straight from the file.
fn rows(db: &Database) -> Vec<super::record::OperationRow> {
    db.with_storage(|s| pollster::block_on(super::record::all(s)))
        .unwrap()
}

fn assert_failed(description: &Value, code: &str, message: &str) {
    assert_eq!(
        description["BulkOperationStatus"], "FAILED",
        "{description}"
    );
    assert_eq!(description["FailureCode"], code, "{description}");
    assert_eq!(description["FailureMessage"], message, "{description}");
}

const INDEX_ADDED: &str = "Attempt to change a resource which is still in use: Cannot start \
     bulk put operation on a table while indexes are being created";

#[test]
fn with_s3_root_takes_a_folder_and_refuses_a_file_or_a_missing_path() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("file");
    std::fs::write(&file, "x").unwrap();
    let missing = dir.path().join("missing");
    for path in [&file, &missing] {
        let err = Database::memory()
            .unwrap()
            .with_s3_root(path)
            .err()
            .expect("refused");
        assert!(
            err.to_string().contains(&*path.to_string_lossy()),
            "the error names the path: {err}"
        );
    }

    let db = Database::memory().unwrap();
    let clone = db.clone();
    assert!(clone.bulk_put.s3_root().is_none());
    let db = db.with_s3_root(dir.path()).unwrap();
    let root = db.bulk_put.s3_root().unwrap();
    assert_eq!(root.path(), std::fs::canonicalize(dir.path()).unwrap());
    // The setting belongs to the engine: a clone made before shares it.
    assert_eq!(clone.bulk_put.s3_root().unwrap().path(), root.path());
}

#[test]
fn a_cancel_at_a_page_boundary_ends_the_run_cancelled_and_keeps_what_was_written() {
    let folder = Folder::new();
    let db = folder.file_db();
    table(&db, "Things");
    folder.items("a.json", 0, 2);
    folder.items("b.json", 2, 2);
    folder.items("c.json", 4, 2);
    set_limits(&db, |l| l.page_records = 2);
    let barrier = gate(&db, |p| p == Point::BetweenPages { page: 1 });
    let arn = start(&db, "Things");
    held(&barrier, || {
        let answer = db
            .cancel_bulk_operation(from(json!({"BulkOperationArn": arn})))
            .unwrap();
        assert_eq!(
            serde_json::to_value(answer).unwrap(),
            json!({"BulkOperationArn": arn, "BulkOperationStatus": "CANCELLING"})
        );
        assert_eq!(describe(&db, &arn)["BulkOperationStatus"], "CANCELLING");
    });
    let ended = wait(&db, &arn);
    assert_eq!(ended["BulkOperationStatus"], "CANCELLED");
    assert_eq!(ended["FailureCode"], "RequestCancelled");
    assert_eq!(ended["FailureMessage"], "The request was cancelled");
    assert!(ended["EndTime"].is_number());
    // Neither byte count, as DynamoDB showed for a cancelled operation; for
    // one cancelled after its input was listed, that is an inference.
    assert!(ended.get("TotalInputBytes").is_none());
    assert!(ended.get("ProcessedInputBytes").is_none());
    assert_eq!(ended["ProcessedItemCount"], 2);
    assert_eq!(count(&db, "Things"), 2);
    let manifest = manifest(&folder, &arn);
    let statuses: Vec<&str> = manifest
        .iter()
        .map(|l| l["fileProcessingStatus"].as_str().unwrap())
        .collect();
    assert_eq!(
        statuses,
        ["FULLY_PROCESSED", "NOT_PROCESSED", "NOT_PROCESSED"]
    );
    assert_eq!(manifest[1]["processedRanges"], json!([]));
    // After a cancel, objects never reached aren't hashed, so have no ETag.
    assert!(manifest[2].get("etag").is_none(), "{manifest:?}");
}

#[test]
fn a_cancel_after_the_last_page_leaves_the_operation_completed() {
    // Not captured: there is nothing left to stop, so the run completes.
    let folder = Folder::new();
    let db = folder.file_db();
    table(&db, "Things");
    folder.items("a.json", 0, 2);
    set_limits(&db, |l| l.page_records = 2);
    let barrier = gate(&db, |p| p == Point::BetweenPages { page: 1 });
    let arn = start(&db, "Things");
    held(&barrier, || {
        db.cancel_bulk_operation(from(json!({"BulkOperationArn": arn})))
            .unwrap();
    });
    let ended = wait(&db, &arn);
    assert_eq!(ended["BulkOperationStatus"], "COMPLETED", "{ended}");
    assert!(ended.get("FailureCode").is_none());
}

/// A page's bytes count the whole record, its condition, names and values
/// as well as its item, so records with small items and large values make
/// pages of fewer records.
#[test]
fn a_pages_bytes_count_the_condition_names_and_values_too() {
    let folder = Folder::new();
    let db = folder.file_db();
    table(&db, "Things");
    let filler = "v".repeat(400);
    let lines: Vec<Value> = (0..4)
        .map(|i| {
            json!({
                "Item": {"pk": {"S": format!("p{i}")}},
                "ConditionExpression": "attribute_not_exists(#k) OR #k <> :v",
                "ExpressionAttributeNames": {"#k": "pk"},
                "ExpressionAttributeValues": {":v": {"S": filler}}
            })
        })
        .collect();
    folder.object("a.json", &lines);
    // Each record's item is far under the page's bytes; the whole record is
    // over them, so each page holds one record.
    set_limits(&db, |l| l.page_bytes = 300);
    let pages = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&pages);
    set_hook(&db, move |point| {
        if let Point::BetweenPages { page } = point {
            seen.fetch_max(usize::try_from(page).unwrap(), Ordering::SeqCst);
        }
        Act::Go
    });
    let arn = start(&db, "Things");
    let ended = wait(&db, &arn);
    assert_eq!(ended["BulkOperationStatus"], "COMPLETED", "{ended}");
    assert_eq!(count(&db, "Things"), 4);
    assert_eq!(pages.load(Ordering::SeqCst), 4);
}

#[test]
fn a_table_deleted_between_pages_fails_the_operation() {
    let folder = Folder::new();
    let db = folder.file_db();
    table(&db, "Things");
    folder.items("a.json", 0, 4);
    folder.items("b.json", 4, 2);
    set_limits(&db, |l| l.page_records = 2);
    let barrier = gate(&db, |p| p == Point::BetweenPages { page: 1 });
    let arn = start(&db, "Things");
    held(&barrier, || {
        db.delete_table(from(json!({"TableName": "Things"})))
            .unwrap();
    });
    let ended = wait(&db, &arn);
    assert_failed(
        &ended,
        "DynamoDBResourceNotFoundException",
        "Requested resource not found",
    );
    assert_eq!(ended["ProcessedItemCount"], 2);
    // A failed run, like a cancelled one, doesn't hash the objects it didn't
    // read to their end, so the failure is seen without waiting on them.
    let manifest = manifest(&folder, &arn);
    assert_eq!(manifest.len(), 2, "{manifest:?}");
    assert!(
        manifest.iter().all(|l| l.get("etag").is_none()),
        "{manifest:?}"
    );
}

#[test]
fn an_index_added_before_the_first_step_fails_the_operation_with_nothing_written() {
    // As DynamoDB answered a GSI requested straight after a start (eu-west-2
    // and us-west-2, 2 December 2026): UpdateTable succeeds, and the
    // operation fails with no items, zero usage and no byte counts.
    let folder = Folder::new();
    let db = folder.file_db();
    table(&db, "Things");
    folder.items("a.json", 0, 3);
    let barrier = gate(&db, |p| p == Point::BeforeFirstStep);
    let arn = start(&db, "Things");
    held(&barrier, || add_gsi(&db, "Things", "gsi1"));
    let ended = wait(&db, &arn);
    assert_failed(&ended, "ResourceInUseException", INDEX_ADDED);
    assert_eq!(ended["ProcessedItemCount"], 0);
    assert_eq!(ended["BulkOperationUsage"][0]["BulkPutBytes"], 0);
    assert!(ended.get("TotalInputBytes").is_none());
    assert!(ended.get("ProcessedInputBytes").is_none());
    assert_eq!(count(&db, "Things"), 0);
}

#[test]
fn an_index_added_after_the_listing_fails_the_operation_before_any_write() {
    let folder = Folder::new();
    let db = folder.file_db();
    table(&db, "Things");
    folder.items("a.json", 0, 3);
    let barrier = gate(&db, |p| p == Point::AfterListing);
    let arn = start(&db, "Things");
    held(&barrier, || add_gsi(&db, "Things", "gsi1"));
    let ended = wait(&db, &arn);
    assert_failed(&ended, "ResourceInUseException", INDEX_ADDED);
    assert_eq!(ended["ProcessedItemCount"], 0);
    assert_eq!(count(&db, "Things"), 0);
    // An operation an added index failed shows neither byte count, as
    // DynamoDB showed, though its input had been listed here.
    assert!(ended.get("TotalInputBytes").is_none(), "{ended}");
    assert!(ended.get("ProcessedInputBytes").is_none(), "{ended}");
}

#[test]
fn an_index_added_after_some_pages_fails_the_operation_at_the_next_page() {
    // Inferred from the capture of an index added before any write.
    let folder = Folder::new();
    let db = folder.file_db();
    table(&db, "Things");
    folder.items("a.json", 0, 4);
    set_limits(&db, |l| l.page_records = 1);
    let barrier = gate(&db, |p| p == Point::BetweenPages { page: 2 });
    let arn = start(&db, "Things");
    held(&barrier, || add_gsi(&db, "Things", "gsi1"));
    let ended = wait(&db, &arn);
    assert_failed(&ended, "ResourceInUseException", INDEX_ADDED);
    assert_eq!(ended["ProcessedItemCount"], 2);
    assert_eq!(
        ended["BulkOperationUsage"][0]["Table"]["BulkPutBytes"],
        2048
    );
    assert_eq!(count(&db, "Things"), 2);
}

#[test]
fn an_index_added_by_another_engine_mid_page_stops_at_the_record_that_sees_it() {
    // Inferred from the capture of an index added before any write.
    let folder = Folder::new();
    let db = folder.file_db();
    let other = folder.file_db();
    table(&db, "Things");
    folder.items("a.json", 0, 4);
    let barrier = gate(&db, |p| p == Point::BeforeItem { page: 1, item: 2 });
    let arn = start(&db, "Things");
    held(&barrier, || add_gsi(&other, "Things", "gsi1"));
    let ended = wait(&db, &arn);
    assert_failed(&ended, "ResourceInUseException", INDEX_ADDED);
    assert_eq!(ended["ProcessedItemCount"], 2);
    assert_eq!(count(&db, "Things"), 2);
}

#[test]
fn a_table_made_again_by_another_engine_mid_page_receives_nothing() {
    let folder = Folder::new();
    let db = folder.file_db();
    let other = folder.file_db();
    table(&db, "Things");
    folder.items("a.json", 0, 4);
    let barrier = gate(&db, |p| p == Point::BeforeItem { page: 1, item: 2 });
    let arn = start(&db, "Things");
    held(&barrier, || {
        other
            .delete_table(from(json!({"TableName": "Things"})))
            .unwrap();
        table(&other, "Things");
    });
    let ended = wait(&db, &arn);
    assert_failed(
        &ended,
        "DynamoDBResourceNotFoundException",
        "Requested resource not found",
    );
    assert_eq!(ended["ProcessedItemCount"], 2);
    assert_eq!(count(&db, "Things"), 0);
}

#[test]
fn an_index_dropped_by_another_engine_mid_page_is_retried_and_the_run_completes() {
    let folder = Folder::new();
    let db = folder.file_db();
    let other = folder.file_db();
    table(&db, "Things");
    add_gsi(&db, "Things", "gsi1");
    folder.items("a.json", 0, 4);
    let barrier = gate(&db, |p| p == Point::BeforeItem { page: 1, item: 2 });
    let arn = start(&db, "Things");
    held(&barrier, || drop_gsi(&other, "Things", "gsi1"));
    let ended = wait(&db, &arn);
    assert_eq!(ended["BulkOperationStatus"], "COMPLETED", "{ended}");
    assert_eq!(ended["ProcessedItemCount"], 4);
    assert_eq!(count(&db, "Things"), 4);
}

/// `db` with its connection waiting 100 ms for a lock, not 5 s, so a held
/// lock shows as a storage fault quickly.
fn short_busy_timeout(db: Database) -> Database {
    db.with_storage(|s| Ok(s.conn().busy_timeout(Duration::from_millis(100))?))
        .unwrap();
    db
}

/// Hold the file's write lock from a plain connection.
fn hold_write_lock(path: &str) -> rusqlite::Connection {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.execute_batch("BEGIN IMMEDIATE").unwrap();
    conn
}

#[test]
fn a_write_lock_held_past_the_busy_timeout_is_waited_out_with_no_error_line() {
    let folder = Folder::new();
    let db = short_busy_timeout(folder.file_db());
    table(&db, "Things");
    folder.items("a.json", 0, 3);
    let path = folder.db_path();
    let blocker: Arc<std::sync::Mutex<Option<rusqlite::Connection>>> = Arc::default();
    let (take, release) = (Arc::clone(&blocker), Arc::clone(&blocker));
    let pauses = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&pauses);
    set_hook(&db, move |point| {
        match point {
            Point::BeforeItem { page: 1, item: 1 } if take.lock().unwrap().is_none() => {
                *take.lock().unwrap() = Some(hold_write_lock(&path));
            }
            Point::RetryPause => {
                seen.fetch_add(1, Ordering::SeqCst);
                if let Some(conn) = release.lock().unwrap().take() {
                    conn.execute_batch("COMMIT").unwrap();
                }
            }
            _ => {}
        }
        Act::Go
    });
    let arn = start(&db, "Things");
    let ended = wait(&db, &arn);
    assert_eq!(ended["BulkOperationStatus"], "COMPLETED", "{ended}");
    assert_eq!(ended["FailedItemCount"], 0);
    assert_eq!(ended["ProcessedItemCount"], 3);
    assert!(pauses.load(Ordering::SeqCst) >= 1);
    assert_eq!(count(&db, "Things"), 3);
    assert!(
        !folder
            .root()
            .join("out/AWSDynamoDB/BulkOperation")
            .read_dir()
            .unwrap()
            .any(|e| e.unwrap().file_name().to_string_lossy().ends_with("-0")),
        "no report was written"
    );
}

#[test]
fn a_write_lock_held_past_the_retry_budget_fails_the_operation() {
    let folder = Folder::new();
    let db = short_busy_timeout(folder.file_db());
    table(&db, "Things");
    folder.items("a.json", 0, 2);
    set_limits(&db, |l| l.retry_budget = Duration::from_millis(1));
    let path = folder.db_path();
    let blocker: Arc<std::sync::Mutex<Option<rusqlite::Connection>>> = Arc::default();
    let pauses = AtomicUsize::new(0);
    set_hook(&db, move |point| {
        match point {
            Point::BeforeItem { page: 1, item: 1 } if blocker.lock().unwrap().is_none() => {
                *blocker.lock().unwrap() = Some(hold_write_lock(&path));
            }
            // The first pause follows the record's fault. The next fault,
            // at the retry, is past the budget and fails the operation; the
            // second pause is the final write's, which the lock is let go
            // for.
            Point::RetryPause if pauses.fetch_add(1, Ordering::SeqCst) == 1 => {
                if let Some(conn) = blocker.lock().unwrap().take() {
                    conn.execute_batch("COMMIT").unwrap();
                }
            }
            _ => {}
        }
        Act::Go
    });
    let arn = start(&db, "Things");
    let ended = wait(&db, &arn);
    assert_eq!(ended["BulkOperationStatus"], "FAILED", "{ended}");
    assert_eq!(ended["FailureCode"], "InternalServerError");
    assert_eq!(ended["FailedItemCount"], 0);
    assert_eq!(ended["ProcessedItemCount"], 1);
}

#[test]
fn a_cancel_written_by_another_engine_between_steps_survives_step_4() {
    let folder = Folder::new();
    let db = folder.file_db();
    let other = folder.file_db();
    table(&db, "Things");
    folder.items("a.json", 0, 4);
    set_limits(&db, |l| l.page_records = 2);
    let barrier = gate(&db, |p| p == Point::BeforeStep4 { page: 1 });
    let arn = start(&db, "Things");
    held(&barrier, || {
        other
            .cancel_bulk_operation(from(json!({"BulkOperationArn": arn})))
            .unwrap();
    });
    let ended = wait(&db, &arn);
    assert_eq!(ended["BulkOperationStatus"], "CANCELLED", "{ended}");
    assert_eq!(ended["ProcessedItemCount"], 2);
}

#[test]
fn a_settle_written_by_another_engine_between_steps_survives_step_4() {
    let folder = Folder::new();
    let db = folder.file_db();
    let other = folder.file_db();
    table(&db, "Things");
    folder.items("a.json", 0, 4);
    set_limits(&db, |l| l.page_records = 2);
    let barrier = gate(&db, |p| p == Point::BeforeStep4 { page: 1 });
    let arn = start(&db, "Things");
    held(&barrier, || {
        other
            .with_storage(|s| {
                pollster::block_on(async {
                    let mut row = super::record::all(s).await?.remove(0);
                    row.settle_abandoned();
                    super::record::store(s, &row).await
                })
            })
            .unwrap();
    });
    let deadline = Instant::now() + Duration::from_secs(30);
    while db.bulk_put.is_running(&rows(&db)[0].id) {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
    let ended = describe(&db, &arn);
    assert_failed(
        &ended,
        "InternalServerError",
        super::record::STOPPED_PROCESS,
    );
    // The page's step 4 found the nonce changed and counted nothing.
    assert_eq!(ended["ProcessedItemCount"], 0);
}

#[test]
fn a_restore_during_a_retried_step_4_stops_the_worker_without_counting_the_page() {
    let folder = Folder::new();
    let db = folder.file_db();
    table(&db, "Things");
    folder.items("a.json", 0, 4);
    set_limits(&db, |l| l.page_records = 2);
    let snapshot = folder.snapshot("snap.sqlite");
    let (db2, snap2) = (db.clone(), snapshot.clone());
    let faulted = AtomicBool::new(false);
    let restored = AtomicBool::new(false);
    set_hook(&db, move |point| match point {
        Point::BetweenPages { page: 1 } => {
            db2.vacuum_into(&snap2).unwrap();
            Act::Go
        }
        Point::Step4 { page: 2 } if !faulted.swap(true, Ordering::SeqCst) => Act::StorageFault,
        Point::RetryPause if !restored.swap(true, Ordering::SeqCst) => {
            db2.restore_from(&snap2).unwrap();
            Act::Go
        }
        _ => Act::Go,
    });
    let arn = start(&db, "Things");
    let ended = wait(&db, &arn);
    // The restored row is the one from after page 1, its worker gone.
    assert_failed(
        &ended,
        "InternalServerError",
        super::record::STOPPED_PROCESS,
    );
    assert_eq!(ended["ProcessedItemCount"], 2);
}

/// The lease is paced by a monotonic clock and compared with the wall
/// clock, which a machine's sleep or a clock set forward can move past it
/// while the worker runs. A worker that still holds the row, which nothing
/// has ended meanwhile, renews the lease and carries on.
#[test]
fn a_lease_the_clock_passes_while_the_worker_holds_the_row_is_renewed() {
    let clock = crate::storage_backend::ManualClock::new(1_800_000_000);
    let folder = Folder::new();
    let db = Database::memory_with_clock(clock.arc())
        .unwrap()
        .with_s3_root(folder.root())
        .unwrap();
    table(&db, "Things");
    folder.items("a.json", 0, 4);
    set_limits(&db, |l| l.page_records = 2);
    let barrier = gate(&db, |p| p == Point::BetweenPages { page: 1 });
    let arn = start(&db, "Things");
    held(&barrier, || {
        assert_eq!(describe(&db, &arn)["BulkOperationStatus"], "IN_PROGRESS");
        clock.tick(Duration::from_secs(61));
    });
    let ended = wait(&db, &arn);
    assert_eq!(ended["BulkOperationStatus"], "COMPLETED", "{ended}");
    assert_eq!(ended["ProcessedItemCount"], 4);
    assert_eq!(count(&db, "Things"), 4);
}

#[test]
fn a_restored_snapshot_stops_the_worker_unless_no_write_came_between() {
    // Restored after a worker write, by this engine and by a second one on
    // the same file: the nonce no longer matches.
    for from_other in [false, true] {
        let folder = Folder::new();
        let db = folder.file_db();
        table(&db, "Things");
        folder.items("a.json", 0, 6);
        set_limits(&db, |l| l.page_records = 2);
        let snapshot = folder.snapshot("snap.sqlite");
        let restorer = if from_other {
            folder.file_db()
        } else {
            db.clone()
        };
        let (db2, snap2) = (db.clone(), snapshot.clone());
        set_hook(&db, move |point| {
            match point {
                Point::BetweenPages { page: 1 } => db2.vacuum_into(&snap2).unwrap(),
                Point::BetweenPages { page: 2 } => restorer.restore_from(&snap2).unwrap(),
                _ => {}
            }
            Act::Go
        });
        let arn = start(&db, "Things");
        let ended = wait(&db, &arn);
        assert_failed(
            &ended,
            "InternalServerError",
            super::record::STOPPED_PROCESS,
        );
    }

    // Restored with no worker write between: the nonce matches, and the
    // worker carries on. This is the gap the docs accept.
    let folder = Folder::new();
    let db = folder.file_db();
    table(&db, "Things");
    folder.items("a.json", 0, 6);
    set_limits(&db, |l| l.page_records = 2);
    let snapshot = folder.snapshot("snap.sqlite");
    let (db2, snap2) = (db.clone(), snapshot.clone());
    set_hook(&db, move |point| {
        if point == (Point::BetweenPages { page: 1 }) {
            db2.vacuum_into(&snap2).unwrap();
            db2.restore_from(&snap2).unwrap();
            // A restore that fails leaves the worker running.
            assert!(db2.restore_from("/no/such/snapshot.sqlite").is_err());
        }
        Act::Go
    });
    let arn = start(&db, "Things");
    let ended = wait(&db, &arn);
    assert_eq!(ended["BulkOperationStatus"], "COMPLETED", "{ended}");
    assert_eq!(ended["ProcessedItemCount"], 6);
}

#[test]
fn a_panic_with_a_transaction_open_rolls_back_before_a_queued_request_runs() {
    let folder = Folder::new();
    let db = folder.file_db();
    table(&db, "Things");
    folder.items("a.json", 0, 3);
    let writes = AtomicUsize::new(0);
    let queued = Arc::new(std::sync::Mutex::new(None));
    let (db2, slot) = (db.clone(), Arc::clone(&queued));
    set_hook(&db, move |point| {
        // The first step's write, the listing's, then the first page's step
        // 1: panic in that one, with a PutItem waiting for the lock.
        if point == Point::InRowWrite && writes.fetch_add(1, Ordering::SeqCst) == 2 {
            let db3 = db2.clone();
            *slot.lock().unwrap() = Some(std::thread::spawn(move || {
                db3.put_item(from(
                    json!({"TableName": "Things", "Item": {"pk": {"S": "queued"}}}),
                ))
            }));
            let deadline = Instant::now() + Duration::from_secs(10);
            while db2.inner.waiting() == 0 && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(1));
            }
            return Act::Panic;
        }
        Act::Go
    });
    let arn = start(&db, "Things");
    let ended = wait(&db, &arn);
    assert_failed(&ended, "InternalServerError", super::worker::PANICKED);
    let put = queued.lock().unwrap().take().unwrap().join().unwrap();
    assert!(put.is_ok(), "{put:?}");
    let item = db
        .get_item(from(
            json!({"TableName": "Things", "Key": {"pk": {"S": "queued"}}}),
        ))
        .unwrap();
    assert!(item.item.is_some(), "the queued write is still there");
}

#[test]
fn a_panic_outside_a_page_fails_the_operation_with_its_own_message() {
    for at in [Point::Listing, Point::LineRead] {
        let folder = Folder::new();
        let db = folder.file_db();
        table(&db, "Things");
        folder.items("a.json", 0, 2);
        set_hook(
            &db,
            move |point| if point == at { Act::Panic } else { Act::Go },
        );
        let arn = start(&db, "Things");
        let ended = wait(&db, &arn);
        assert_failed(&ended, "InternalServerError", super::worker::PANICKED);
    }
}

#[test]
fn stopping_the_engine_ends_its_operations_and_frees_the_table() {
    let folder = Folder::new();
    let db = folder.file_db();
    table(&db, "Things");
    folder.items("a.json", 0, 4);
    set_limits(&db, |l| l.page_records = 1);
    let barrier = gate(&db, |p| p == Point::BetweenPages { page: 1 });
    let arn = start(&db, "Things");
    barrier.wait();
    let stopper = {
        let db = db.clone();
        std::thread::spawn(move || db.stop_bulk_operations())
    };
    // Let the stop flags be set before the worker moves on.
    until(|| db.bulk_put.all_asked_to_stop());
    barrier.wait();
    stopper.join().unwrap().unwrap();
    let ended = describe(&db, &arn);
    assert_failed(&ended, "InternalServerError", super::worker::SHUT_DOWN);
    set_hook(&db, |_| Act::Go);
    let again = start(&db, "Things");
    assert_eq!(wait(&db, &again)["BulkOperationStatus"], "COMPLETED");
}

#[test]
fn a_worker_in_a_retry_pause_sees_the_stop_flag() {
    let folder = Folder::new();
    let db = folder.file_db();
    table(&db, "Things");
    folder.items("a.json", 0, 2);
    let stopper = Arc::new(std::sync::Mutex::new(None));
    let (db2, slot) = (db.clone(), Arc::clone(&stopper));
    set_hook(&db, move |point| match point {
        Point::Step4 { page: 1 } => Act::StorageFault,
        Point::RetryPause if slot.lock().unwrap().is_none() => {
            let db3 = db2.clone();
            *slot.lock().unwrap() = Some(std::thread::spawn(move || {
                let began = Instant::now();
                db3.stop_bulk_operations().unwrap();
                began.elapsed()
            }));
            // Let the stop flag be set before the pause is watched.
            until(|| db2.bulk_put.all_asked_to_stop());
            Act::Go
        }
        _ => Act::Go,
    });
    let arn = start(&db, "Things");
    let ended = wait(&db, &arn);
    assert_failed(&ended, "InternalServerError", super::worker::SHUT_DOWN);
    let took = stopper.lock().unwrap().take().unwrap().join().unwrap();
    assert!(took < Duration::from_secs(5), "{took:?}");
}

#[test]
fn a_start_forgets_the_workers_that_have_finished() {
    let folder = Folder::new();
    let db = folder.file_db();
    folder.items("a.json", 0, 1);
    for name in ["TableA", "TableB", "TableC"] {
        table(&db, name);
        let arn = start(&db, name);
        wait(&db, &arn);
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    while !db.bulk_put.all_finished() {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(5));
    }
    table(&db, "TableD");
    let barrier = gate(&db, |p| p == Point::BeforeFirstStep);
    let arn = start(&db, "TableD");
    held(&barrier, || assert_eq!(db.bulk_put.worker_count(), 1));
    wait(&db, &arn);
}

#[test]
fn a_worker_that_cannot_be_started_leaves_no_operation() {
    let folder = Folder::new();
    let db = folder.file_db();
    table(&db, "Things");
    db.bulk_put.test_controls().fail_spawn = true;
    let err = db
        .start_bulk_put_items(from(start_request("Things")))
        .unwrap_err();
    assert!(
        matches!(err, crate::DynoxideError::InternalServerError(_)),
        "{err:?}"
    );
    assert!(rows(&db).is_empty());
    assert_eq!(db.bulk_put.worker_count(), 0);
}

#[test]
fn each_after_start_limit_fails_the_operation() {
    type Lower = fn(&mut Limits);
    let cases: [(Lower, &str); 3] = [
        (|l| l.max_objects = 1, "S3ObjectsCountLimitExceeded"),
        (|l| l.max_object_bytes = 10, "InputObjectTooLarge"),
        (|l| l.max_standard_bytes = 40, "SizeLimitExceeded"),
    ];
    for (lower, code) in cases {
        let folder = Folder::new();
        let db = folder.file_db();
        table(&db, "Things");
        folder.items("a.json", 0, 1);
        folder.items("b.json", 1, 1);
        set_limits(&db, lower);
        let arn = start(&db, "Things");
        let ended = wait(&db, &arn);
        assert_eq!(ended["BulkOperationStatus"], "FAILED", "{ended}");
        assert_eq!(ended["FailureCode"], code, "{ended}");
        assert_eq!(count(&db, "Things"), 0);
        assert!(ended.get("TotalInputBytes").is_none());
    }
}

/// The listing stops once it has found one object more than the limit, so
/// the rest of a large input isn't walked before the operation fails.
#[cfg(unix)]
#[test]
fn a_listing_stops_once_it_finds_more_objects_than_the_limit() {
    let folder = Folder::new();
    let db = folder.file_db();
    table(&db, "Things");
    for part in ["p1", "p2", "p3", "p4"] {
        folder.items(&format!("{part}/a.json"), 0, 1);
    }
    set_limits(&db, |l| l.max_objects = 1);
    let walked = Arc::new(AtomicUsize::new(0));
    for part in ["p1", "p2", "p3", "p4"] {
        let path = std::fs::canonicalize(folder.root().join("in").join(part)).unwrap();
        let walked = Arc::clone(&walked);
        super::folder::seam::at(path, move || {
            walked.fetch_add(1, Ordering::SeqCst);
        });
    }
    let arn = start(&db, "Things");
    let ended = wait(&db, &arn);
    assert_eq!(
        ended["FailureCode"], "S3ObjectsCountLimitExceeded",
        "{ended}"
    );
    assert_eq!(
        ended["FailureMessage"],
        "The input holds more than the 1 S3 objects a bulk operation can read."
    );
    assert_eq!(walked.load(Ordering::SeqCst), 2);
}

#[test]
fn reports_rotate_at_the_size_limit() {
    let folder = Folder::new();
    let db = folder.file_db();
    table(&db, "Things");
    // Six records with no key, a page each, so each page writes one line.
    let lines: Vec<Value> = (0..6)
        .map(|i| json!({"Item": {"x": {"N": i.to_string()}}}))
        .collect();
    folder.object("a.json", &lines);
    set_limits(&db, |l| {
        l.page_records = 1;
        l.rotate_bytes = 300;
    });
    let arn = start(&db, "Things");
    let ended = wait(&db, &arn);
    assert_eq!(ended["FailedItemCount"], 6);
    let errors = job(&folder, &arn, "-0").join("output/errors");
    let mut names: Vec<String> = errors
        .read_dir()
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    assert!(names.len() > 1, "{names:?}");
    assert_eq!(names[0], "output-00000.json.gz");
    assert_eq!(names[1], "output-00001.json.gz");
    let total: usize = names
        .iter()
        .map(|n| gunzip_lines(&errors.join(n)).len())
        .sum();
    assert_eq!(total, 6);
}

/// Every line of a gzip file, all its members read.
pub(super) fn gunzip_lines(path: &Path) -> Vec<Value> {
    use std::io::Read;
    let mut text = String::new();
    flate2::read::MultiGzDecoder::new(std::fs::File::open(path).unwrap())
        .read_to_string(&mut text)
        .unwrap();
    text.lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

#[test]
fn a_report_read_part_way_through_holds_each_page_as_a_gzip_member() {
    let folder = Folder::new();
    let db = folder.file_db();
    table(&db, "Things");
    let lines: Vec<Value> = (0..4)
        .map(|i| json!({"Item": {"x": {"N": i.to_string()}}}))
        .collect();
    folder.object("a.json", &lines);
    set_limits(&db, |l| l.page_records = 1);
    let barrier = gate(&db, |p| p == Point::BetweenPages { page: 2 });
    let arn = start(&db, "Things");
    let report = job(&folder, &arn, "-0").join("output/errors/output-00000.json.gz");
    held(&barrier, || {
        let read = gunzip_lines(&report);
        assert_eq!(read.len(), 2);
        // Two members: each starts with the gzip magic number.
        let bytes = std::fs::read(&report).unwrap();
        let members = bytes
            .windows(3)
            .filter(|w| *w == [0x1f, 0x8b, 0x08])
            .count();
        assert_eq!(members, 2);
    });
    wait(&db, &arn);
    assert_eq!(gunzip_lines(&report).len(), 4);
}

#[test]
fn a_report_that_cannot_be_written_fails_the_operation() {
    let folder = Folder::new();
    let db = folder.file_db();
    table(&db, "Things");
    folder.object("a.json", &[json!({"Item": {"x": {"N": "1"}}})]);
    let barrier = gate(&db, |p| p == Point::AfterListing);
    let arn = start(&db, "Things");
    held(&barrier, || {
        // A file where the job's report folder goes.
        let job = job(&folder, &arn, "-0");
        std::fs::write(job, "x").unwrap();
    });
    let ended = wait(&db, &arn);
    assert_eq!(ended["BulkOperationStatus"], "FAILED", "{ended}");
    assert_eq!(ended["FailureCode"], "S3AccessDenied");
}

#[test]
fn a_manifest_that_cannot_be_written_fails_the_operation_saying_so() {
    let folder = Folder::new();
    let db = folder.file_db();
    table(&db, "Things");
    folder.items("a.json", 0, 1);
    let barrier = gate(&db, |p| p == Point::AfterListing);
    let arn = start(&db, "Things");
    held(&barrier, || {
        // A folder where the manifest goes, so the rename into place fails.
        let job = job(&folder, &arn, "");
        std::fs::create_dir_all(job.join("manifest-files.json").join("x")).unwrap();
    });
    let ended = wait(&db, &arn);
    assert_eq!(ended["BulkOperationStatus"], "FAILED", "{ended}");
    assert_eq!(ended["FailureCode"], "S3AccessDenied");
    assert!(
        ended["FailureMessage"]
            .as_str()
            .unwrap()
            .starts_with("Manifest is not available."),
        "{ended}"
    );
    let job = job(&folder, &arn, "");
    assert!(!job.join(".manifest-files.json").exists());
}

#[test]
fn the_manifest_is_in_place_before_the_status_reads_completed() {
    let folder = Folder::new();
    let db = folder.file_db();
    table(&db, "Things");
    folder.items("a.json", 0, 2);
    let arn = start(&db, "Things");
    // Whenever the status first reads ended, the manifest is already there.
    let job = job(&folder, &arn, "");
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let status = describe(&db, &arn)["BulkOperationStatus"]
            .as_str()
            .unwrap()
            .to_string();
        if status != "IN_PROGRESS" {
            assert!(job.join("manifest-files.json").exists());
            break;
        }
        assert!(Instant::now() < deadline);
    }
    assert!(!job.join(".manifest-files.json").exists());
}

#[test]
fn a_run_with_strict_timing_on_does_not_move_a_hold_on_its_table() {
    let folder = Folder::new();
    let db = folder.file_db().with_strict_timing(true);
    db.create_table(from(json!({
        "TableName": "Things",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}
    })))
    .unwrap();
    for _ in 0..2 {
        db.describe_table(from(json!({"TableName": "Things"})))
            .unwrap();
    }
    db.update_table(from(json!({
        "TableName": "Things",
        "ProvisionedThroughput": {"ReadCapacityUnits": 2, "WriteCapacityUnits": 2}
    })))
    .unwrap();
    // Ten records, each written by the worker: as requests, eight would end
    // the hold.
    folder.items("a.json", 0, 10);
    let arn = start(&db, "Things");
    assert_eq!(wait(&db, &arn)["BulkOperationStatus"], "COMPLETED");
    let meta = db
        .with_storage(|s| {
            Ok(pollster::block_on(
                crate::storage_backend::StorageBackend::get_table_metadata(s, "Things"),
            )?)
        })
        .unwrap()
        .unwrap();
    assert!(
        db.pending_changes.on_table(&meta).table(),
        "the table is still UPDATING"
    );
}

/// Store an `IN_PROGRESS` operation on `table` owned by an engine that has
/// gone, its lease starting now, and return its ARN.
fn row_of_another_engine(db: &Database, table: &str) -> String {
    row_of_another_engine_for(db, table, start_request(table))
}

/// [`row_of_another_engine`] for a given start request.
fn row_of_another_engine_for(db: &Database, table: &str, request: Value) -> String {
    db.with_storage(|s| {
        pollster::block_on(async {
            use crate::storage_backend::StorageBackend;
            let checked = crate::actions::start_bulk_put_items::check(from(request))?;
            let meta = StorageBackend::get_table_metadata(s, table).await?.unwrap();
            let now = s.clock().now_unix_secs_f64();
            let row = super::record::OperationRow::start(
                crate::actions::operation_id(now),
                &checked,
                checked.idempotency_key(),
                &meta,
                crate::actions::table_id_of(&meta),
                "an-engine-that-has-gone",
                now,
            )?;
            super::record::store(s, &row).await?;
            Ok(row.arn())
        })
    })
    .unwrap()
}

#[test]
fn another_engine_s_operation_reads_failed_once_its_lease_passes_and_frees_the_table() {
    let clock = crate::storage_backend::ManualClock::new(1_800_000_000);
    let folder = Folder::new();
    let db = Database::memory_with_clock(clock.arc())
        .unwrap()
        .with_s3_root(folder.root())
        .unwrap();
    table(&db, "Things");
    folder.items("a.json", 0, 1);
    let arn = row_of_another_engine(&db, "Things");
    let refused = db
        .start_bulk_put_items(from(start_request("Things")))
        .unwrap_err();
    assert_eq!(
        refused.to_string(),
        "Table Things already has a bulk operation in progress"
    );
    // At the lease's last instant the operation is still running.
    clock.tick(Duration::from_secs(60));
    assert_eq!(describe(&db, &arn)["BulkOperationStatus"], "IN_PROGRESS");
    clock.tick(Duration::from_millis(1));
    let ended = describe(&db, &arn);
    assert_failed(
        &ended,
        "InternalServerError",
        super::record::STOPPED_PROCESS,
    );
    assert_eq!(ended["EndTime"].as_f64(), Some(1_800_000_000.0));
    clock.tick(Duration::from_secs(5));
    assert_eq!(
        describe(&db, &arn),
        ended,
        "the same EndTime on every Describe"
    );
    let again = start(&db, "Things");
    assert_eq!(wait(&db, &again)["BulkOperationStatus"], "COMPLETED");
}

#[test]
fn cancelling_an_abandoned_operation_stores_its_settle_and_is_refused() {
    let clock = crate::storage_backend::ManualClock::new(1_800_000_000);
    let db = Database::memory_with_clock(clock.arc()).unwrap();
    table(&db, "Things");
    let arn = row_of_another_engine(&db, "Things");
    clock.tick(Duration::from_secs(61));
    let refused = db
        .cancel_bulk_operation(from(json!({"BulkOperationArn": arn})))
        .unwrap_err();
    assert_eq!(
        refused.to_string(),
        "Invalid Request: Operation already in terminal state: FAILED"
    );
    let row = &rows(&db)[0];
    assert_eq!(row.status, "FAILED", "the settle was stored");
    assert_failed(
        &describe(&db, &arn),
        "InternalServerError",
        super::record::STOPPED_PROCESS,
    );
}

#[test]
fn a_second_start_on_a_table_and_a_sixth_in_a_tier_are_refused_while_the_others_run() {
    // Neither message was captured: both are Dynoxide's own words.
    let clock = crate::storage_backend::ManualClock::new(1_800_000_000);
    let folder = Folder::new();
    let db = Database::memory_with_clock(clock.arc())
        .unwrap()
        .with_s3_root(folder.root())
        .unwrap();
    for i in 0..6 {
        table(&db, &format!("Table{i}"));
    }
    for i in 0..5 {
        row_of_another_engine(&db, &format!("Table{i}"));
    }
    let second = db
        .start_bulk_put_items(from(start_request("Table0")))
        .unwrap_err();
    assert!(
        matches!(second, crate::DynoxideError::ResourceInUseException(_)),
        "{second:?}"
    );
    let sixth = db
        .start_bulk_put_items(from(start_request("Table5")))
        .unwrap_err();
    assert!(
        matches!(sixth, crate::DynoxideError::LimitExceededException(_)),
        "{sixth:?}"
    );
    assert_eq!(
        sixth.to_string(),
        "Too many bulk operations in progress for performance tier STANDARD. The limit is 5"
    );
    // The other tier has room.
    let mut accelerated = start_request("Table5");
    accelerated["PerformanceTier"] = "ACCELERATED".into();
    let arn = db
        .start_bulk_put_items(from(accelerated))
        .unwrap()
        .bulk_operation_description
        .bulk_operation_arn;
    wait(&db, &arn);
}

#[test]
fn a_start_repeated_with_its_token_gets_its_own_operation_back() {
    // As DynamoDB answered a repeated start (eu-west-2 and us-west-2,
    // 2 December 2026), except the 8-hour window, which is from its
    // documentation.
    let clock = crate::storage_backend::ManualClock::new(1_800_000_000);
    let folder = Folder::new();
    let db = Database::memory_with_clock(clock.arc())
        .unwrap()
        .with_s3_root(folder.root())
        .unwrap();
    table(&db, "Things");
    folder.items("a.json", 0, 2);
    let mut request = start_request("Things");
    request["ClientToken"] = "the-same-token".into();
    let replay = |request: &Value| {
        serde_json::to_value(
            db.start_bulk_put_items(from(request.clone()))
                .unwrap()
                .bulk_operation_description,
        )
        .unwrap()
    };

    // While it runs: the same operation, IN_PROGRESS, not ResourceInUse.
    let arn = row_of_another_engine_for(&db, "Things", request.clone());
    let running = replay(&request);
    assert_eq!(running["BulkOperationArn"], arn);
    assert_eq!(running["BulkOperationStatus"], "IN_PROGRESS");
    let mut changed = request.clone();
    changed["MaxWriteRequestUnits"] = 2048.into();
    let mismatch = db.start_bulk_put_items(from(changed)).unwrap_err();
    assert!(
        matches!(
            mismatch,
            crate::DynoxideError::IdempotentParameterMismatchException(_)
        ),
        "{mismatch:?}"
    );
    assert_eq!(
        mismatch.to_string(),
        "Specified idempotent token was already used with different request parameters \
         within the idempotency window"
    );
    // PerformanceTier left out and sent as STANDARD are the same request.
    let mut standard = request.clone();
    standard["PerformanceTier"] = "STANDARD".into();
    assert_eq!(replay(&standard)["BulkOperationArn"], arn);

    // Ended: the ended operation, with its end time and byte counts and
    // without its usage. This one ended when its lease ran out, before its
    // input was listed, so it has no byte counts.
    clock.tick(Duration::from_secs(61));
    let ended = replay(&request);
    assert_eq!(ended["BulkOperationArn"], arn);
    assert_eq!(ended["BulkOperationStatus"], "FAILED");
    assert!(ended["EndTime"].is_number());
    assert!(ended.get("BulkOperationUsage").is_none());

    // After 8 hours the token starts a new operation.
    clock.tick(Duration::from_secs(8 * 3600));
    let fresh = replay(&request);
    assert_ne!(fresh["BulkOperationArn"], arn);
    let fresh_arn = fresh["BulkOperationArn"].as_str().unwrap().to_string();
    let completed = wait(&db, &fresh_arn);
    assert_eq!(completed["BulkOperationStatus"], "COMPLETED");
    // A replay of a completed operation shows both byte counts.
    let again = replay(&request);
    assert_eq!(again["BulkOperationArn"], fresh_arn);
    assert_eq!(again["BulkOperationStatus"], "COMPLETED");
    let total = again["TotalInputBytes"].as_i64().expect("TotalInputBytes");
    assert_eq!(again["ProcessedInputBytes"].as_i64(), Some(total));
    assert!(again.get("BulkOperationUsage").is_none());
    assert!(
        describe(&db, &fresh_arn)
            .get("BulkOperationUsage")
            .is_some()
    );
}

#[test]
fn the_accelerated_tier_has_its_own_size_limit() {
    let folder = Folder::new();
    let db = folder.file_db();
    table(&db, "Things");
    folder.items("a.json", 0, 2);
    set_limits(&db, |l| l.max_accelerated_bytes = 10);
    let mut request = start_request("Things");
    request["PerformanceTier"] = "ACCELERATED".into();
    let arn = db
        .start_bulk_put_items(from(request))
        .unwrap()
        .bulk_operation_description
        .bulk_operation_arn;
    let ended = wait(&db, &arn);
    assert_eq!(ended["FailureCode"], "SizeLimitExceeded", "{ended}");
    // The standard tier's limit is not the one applied.
    let folder = Folder::new();
    let db = folder.file_db();
    table(&db, "Things");
    folder.items("a.json", 0, 2);
    set_limits(&db, |l| l.max_accelerated_bytes = 10);
    let arn = start(&db, "Things");
    assert_eq!(wait(&db, &arn)["BulkOperationStatus"], "COMPLETED");
}

#[cfg(feature = "bulk-put-ion")]
#[test]
fn a_panic_reading_an_ion_object_fails_the_operation_with_its_own_message() {
    let folder = Folder::new();
    let db = folder.file_db();
    table(&db, "Things");
    std::fs::write(
        folder.root().join("in/a.ion"),
        "$ion_1_0 {Item:{pk:\"a\"}}\n{Item:{pk:\"b\"}}\n",
    )
    .unwrap();
    set_hook(&db, |point| {
        if point == Point::LineRead {
            Act::Panic
        } else {
            Act::Go
        }
    });
    let mut request = start_request("Things");
    request["InputS3Configuration"]["InputFormat"] = "ION".into();
    let arn = db
        .start_bulk_put_items(from(request))
        .unwrap()
        .bulk_operation_description
        .bulk_operation_arn;
    assert_failed(
        &wait(&db, &arn),
        "InternalServerError",
        super::worker::PANICKED,
    );
}

#[test]
fn an_object_that_changes_mid_run_fails_the_operation() {
    let folder = Folder::new();
    let db = folder.file_db();
    table(&db, "Things");
    folder.items("a.json", 0, 3);
    set_limits(&db, |l| l.page_records = 1);
    let barrier = gate(&db, |p| p == Point::BetweenPages { page: 1 });
    let arn = start(&db, "Things");
    held(&barrier, || {
        use std::io::Write;
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(folder.root().join("in/a.json"))
            .unwrap();
        writeln!(file, "{}", json!({"Item": {"pk": {"S": "added"}}})).unwrap();
    });
    let ended = wait(&db, &arn);
    assert_eq!(ended["BulkOperationStatus"], "FAILED", "{ended}");
    assert_eq!(ended["FailureCode"], "ObjectModifiedInS3DuringImport");
    assert_eq!(count(&db, "Things"), 1);
}

#[test]
fn a_report_that_cannot_be_written_still_counts_the_page_written_before_it() {
    let folder = Folder::new();
    let db = folder.file_db();
    table(&db, "Things");
    folder.object(
        "a.json",
        &[
            json!({"Item": {"pk": {"S": "a"}}}),
            json!({"Item": {"pk": {"S": "b"}}}),
            json!({"Item": {"x": {"N": "1"}}}),
        ],
    );
    let barrier = gate(&db, |p| p == Point::AfterListing);
    let arn = start(&db, "Things");
    held(&barrier, || {
        // A file where the job's report folder goes, so the page's error
        // report can't be written after its two items are.
        std::fs::write(job(&folder, &arn, "-0"), "x").unwrap();
    });
    let ended = wait(&db, &arn);
    assert_eq!(ended["BulkOperationStatus"], "FAILED", "{ended}");
    assert_eq!(ended["FailureCode"], "S3AccessDenied");
    assert_eq!(count(&db, "Things"), 2);
    assert_eq!(ended["ProcessedItemCount"], 3, "{ended}");
    assert_eq!(ended["FailedItemCount"], 1, "{ended}");
    assert_eq!(
        ended["BulkOperationUsage"][0]["Table"]["BulkPutBytes"], 2048,
        "{ended}"
    );
    let manifest = manifest(&folder, &arn);
    assert_eq!(manifest[0]["fileProcessingStatus"], "PARTIALLY_PROCESSED");
    assert_eq!(manifest[0]["processedRanges"], json!([[0, 2]]));
}

/// Append a record to object `a.json` in bucket `in`.
fn append_to_a(folder: &Folder) {
    use std::io::Write;
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(folder.root().join("in/a.json"))
        .unwrap();
    writeln!(file, "{}", json!({"Item": {"pk": {"S": "added"}}})).unwrap();
}

#[test]
fn an_object_changed_between_its_pages_shows_the_records_written_in_the_manifest() {
    let folder = Folder::new();
    let db = folder.file_db();
    table(&db, "Things");
    folder.items("a.json", 0, 3);
    set_limits(&db, |l| l.page_records = 1);
    let barrier = gate(&db, |p| p == Point::BetweenPages { page: 1 });
    let arn = start(&db, "Things");
    held(&barrier, || append_to_a(&folder));
    let ended = wait(&db, &arn);
    assert_eq!(ended["FailureCode"], "ObjectModifiedInS3DuringImport");
    assert_eq!(ended["ProcessedItemCount"], 1);
    assert_eq!(count(&db, "Things"), 1);
    let manifest = manifest(&folder, &arn);
    assert_eq!(manifest[0]["fileProcessingStatus"], "PARTIALLY_PROCESSED");
    assert_eq!(manifest[0]["processedRanges"], json!([[0, 0]]));
    assert!(manifest[0].get("etag").is_none(), "{manifest:?}");
}

#[test]
fn an_object_changed_after_its_last_page_shows_every_record_written_in_the_manifest() {
    let folder = Folder::new();
    let db = folder.file_db();
    table(&db, "Things");
    folder.items("a.json", 0, 2);
    let barrier = gate(&db, |p| p == Point::BetweenPages { page: 1 });
    let arn = start(&db, "Things");
    held(&barrier, || append_to_a(&folder));
    let ended = wait(&db, &arn);
    assert_eq!(ended["FailureCode"], "ObjectModifiedInS3DuringImport");
    assert_eq!(count(&db, "Things"), 2);
    let manifest = manifest(&folder, &arn);
    assert_eq!(manifest[0]["fileProcessingStatus"], "PARTIALLY_PROCESSED");
    assert_eq!(manifest[0]["processedRanges"], json!([[0, 1]]));
}

#[cfg(unix)]
#[test]
fn the_manifest_is_never_written_through_a_link_at_its_temporary_name() {
    // A link to a file outside the root, and a link to nothing.
    for target_exists in [true, false] {
        let folder = Folder::new();
        let db = folder.file_db();
        table(&db, "Things");
        folder.items("a.json", 0, 1);
        let outside = folder.dir.path().join("outside.txt");
        if target_exists {
            std::fs::write(&outside, "kept\n").unwrap();
        }
        let barrier = gate(&db, |p| p == Point::AfterListing);
        let arn = start(&db, "Things");
        held(&barrier, || {
            let link = job(&folder, &arn, "").join(".manifest-files.json");
            std::os::unix::fs::symlink(&outside, link).unwrap();
        });
        let ended = wait(&db, &arn);
        assert_eq!(ended["FailureCode"], "S3AccessDenied", "{ended}");
        assert!(
            ended["FailureMessage"]
                .as_str()
                .unwrap()
                .starts_with("Manifest is not available."),
            "{ended}"
        );
        if target_exists {
            assert_eq!(std::fs::read_to_string(&outside).unwrap(), "kept\n");
        } else {
            assert!(!outside.exists());
        }
    }
}

#[test]
fn a_run_of_blank_lines_renews_the_lease_as_it_is_read() {
    let folder = Folder::new();
    let db = folder.file_db();
    table(&db, "Things");
    let text = format!(
        "{}{}\n",
        "\n".repeat(1 << 20),
        json!({"Item": {"pk": {"S": "a"}}})
    );
    std::fs::write(folder.root().join("in/a.json"), text).unwrap();
    set_limits(&db, |l| {
        l.read_budget = 4096;
        l.renew_every = Duration::ZERO;
    });
    let writes = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&writes);
    set_hook(&db, move |point| {
        if point == Point::InRowWrite {
            seen.fetch_add(1, Ordering::SeqCst);
        }
        Act::Go
    });
    let arn = start(&db, "Things");
    assert_eq!(wait(&db, &arn)["BulkOperationStatus"], "COMPLETED");
    // A megabyte in 4 KiB reads, with a renewal after each.
    let writes = writes.load(Ordering::SeqCst);
    assert!(writes > 200, "{writes} writes to the row");
}

#[test]
fn a_cancel_is_seen_while_a_run_of_blank_lines_is_read() {
    let folder = Folder::new();
    let db = folder.file_db();
    table(&db, "Things");
    std::fs::write(folder.root().join("in/a.json"), "\n".repeat(1 << 20)).unwrap();
    set_limits(&db, |l| {
        l.read_budget = 4096;
        l.renew_every = Duration::ZERO;
    });
    let barrier = gate(&db, |p| p == Point::AfterListing);
    let arn = start(&db, "Things");
    held(&barrier, || {
        db.cancel_bulk_operation(from(json!({"BulkOperationArn": arn})))
            .unwrap();
    });
    let ended = wait(&db, &arn);
    // The object has no records, so no page is ever written: only a read
    // that returns to the worker sees the cancel.
    assert_eq!(ended["BulkOperationStatus"], "CANCELLED", "{ended}");
    assert_eq!(
        manifest(&folder, &arn)[0]["fileProcessingStatus"],
        "NOT_PROCESSED"
    );
}

#[test]
fn a_cancel_is_seen_at_a_listing_checkpoint() {
    let folder = Folder::new();
    let db = folder.file_db();
    table(&db, "Things");
    folder.items("a.json", 0, 2);
    for i in 0..super::folder::LIST_CHECK_EVERY {
        std::fs::write(folder.root().join("in").join(format!("e{i}.json")), "").unwrap();
    }
    set_limits(&db, |l| l.renew_every = Duration::ZERO);
    let barrier = Arc::new(Barrier::new(2));
    let (hold, listed) = (Arc::clone(&barrier), Arc::new(AtomicBool::new(false)));
    let past_listing = Arc::clone(&listed);
    let used = AtomicBool::new(false);
    set_hook(&db, move |point| {
        match point {
            Point::Listing if !used.swap(true, Ordering::SeqCst) => {
                hold.wait();
                hold.wait();
            }
            Point::AfterListing => past_listing.store(true, Ordering::SeqCst),
            _ => {}
        }
        Act::Go
    });
    let arn = start(&db, "Things");
    held(&barrier, || {
        db.cancel_bulk_operation(from(json!({"BulkOperationArn": arn})))
            .unwrap();
    });
    let ended = wait(&db, &arn);
    assert_eq!(ended["BulkOperationStatus"], "CANCELLED", "{ended}");
    assert!(!listed.load(Ordering::SeqCst), "the listing ran to its end");
}

/// The write that ends an operation at a shutdown is tried again after a
/// storage fault, rather than leaving the operation to read as running until
/// its lease runs out.
#[test]
fn a_shutdowns_final_write_is_tried_again_after_a_storage_fault() {
    let folder = Folder::new();
    let db = folder.file_db();
    table(&db, "Things");
    folder.items("a.json", 0, 2);
    set_limits(&db, |l| l.page_records = 1);
    let stopping = Arc::new(AtomicBool::new(false));
    let faults = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(Barrier::new(2));
    let (seen_stop, seen_faults, held_at) = (
        Arc::clone(&stopping),
        Arc::clone(&faults),
        Arc::clone(&barrier),
    );
    // Held between the pages until the shutdown has asked the worker to
    // stop; then its writes to the row fault twice.
    set_hook(&db, move |point| {
        match point {
            Point::BetweenPages { page: 1 } => {
                held_at.wait();
                held_at.wait();
            }
            Point::InRowWrite
                if seen_stop.load(Ordering::SeqCst)
                    && seen_faults.fetch_add(1, Ordering::SeqCst) < 2 =>
            {
                return Act::StorageFault;
            }
            _ => {}
        }
        Act::Go
    });
    let arn = start(&db, "Things");
    barrier.wait();
    stopping.store(true, Ordering::SeqCst);
    let other = db.clone();
    let stopper = std::thread::spawn(move || other.stop_bulk_operations());
    until(|| db.bulk_put.all_asked_to_stop());
    barrier.wait();
    stopper.join().unwrap().unwrap();
    let ended = describe(&db, &arn);
    assert_failed(&ended, "InternalServerError", super::worker::SHUT_DOWN);
    assert!(faults.load(Ordering::SeqCst) >= 3);
}

#[test]
fn no_manifest_is_written_once_a_stop_has_ended_the_operation() {
    let folder = Folder::new();
    let db = folder.file_db();
    table(&db, "Things");
    folder.items("a.json", 0, 2);
    set_limits(&db, |l| l.page_records = 1);
    // The worker is held between its pages until the engine's stop has given
    // up waiting for it and ended the operation itself.
    let barrier = gate(&db, |p| p == Point::BetweenPages { page: 1 });
    let arn = start(&db, "Things");
    held(&barrier, || db.stop_bulk_operations().unwrap());
    let ended = wait(&db, &arn);
    assert_failed(&ended, "InternalServerError", super::worker::SHUT_DOWN);
    until(|| db.bulk_put.all_finished());
    assert!(
        !job(&folder, &arn, "").join("manifest-files.json").exists(),
        "a manifest was written after the stop ended the operation"
    );
}

fn table_with_gsi(db: &Database, name: &str, index: &str, key: &str) {
    db.create_table(from(json!({
        "TableName": name,
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": key, "AttributeType": "S"}
        ],
        "GlobalSecondaryIndexes": [{
            "IndexName": index,
            "KeySchema": [{"AttributeName": key, "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"}
        }],
        "BillingMode": "PAY_PER_REQUEST"
    })))
    .unwrap();
}

fn add_gsi_on(db: &Database, table: &str, index: &str, key: &str) {
    db.update_table(from(json!({
        "TableName": table,
        "AttributeDefinitions": [{"AttributeName": key, "AttributeType": "S"}],
        "GlobalSecondaryIndexUpdates": [{"Create": {
            "IndexName": index,
            "KeySchema": [{"AttributeName": key, "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"}
        }}]
    })))
    .unwrap();
}

#[test]
fn an_index_made_again_under_its_name_with_another_key_fails_the_operation() {
    // Inferred from the capture of an index added before any write.
    let folder = Folder::new();
    let db = folder.file_db();
    table_with_gsi(&db, "Things", "gsi1", "g");
    folder.items("a.json", 0, 3);
    set_limits(&db, |l| l.page_records = 1);
    let barrier = gate(&db, |p| p == Point::BetweenPages { page: 1 });
    let arn = start(&db, "Things");
    held(&barrier, || {
        drop_gsi(&db, "Things", "gsi1");
        add_gsi_on(&db, "Things", "gsi1", "h");
    });
    let ended = wait(&db, &arn);
    assert_failed(&ended, "ResourceInUseException", INDEX_ADDED);
    assert_eq!(ended["ProcessedItemCount"], 1);
    assert_eq!(count(&db, "Things"), 1);
}

#[test]
fn an_index_made_again_under_its_name_with_the_same_definition_is_not_an_added_index() {
    // The table's record holds nothing that tells the two apart.
    let folder = Folder::new();
    let db = folder.file_db();
    table_with_gsi(&db, "Things", "gsi1", "g");
    folder.items("a.json", 0, 3);
    set_limits(&db, |l| l.page_records = 1);
    let barrier = gate(&db, |p| p == Point::BetweenPages { page: 1 });
    let arn = start(&db, "Things");
    held(&barrier, || {
        drop_gsi(&db, "Things", "gsi1");
        add_gsi_on(&db, "Things", "gsi1", "g");
    });
    let ended = wait(&db, &arn);
    assert_eq!(ended["BulkOperationStatus"], "COMPLETED", "{ended}");
    assert_eq!(count(&db, "Things"), 3);
}

/// Records each after a run of blank lines shorter than 4 KiB: 600 KiB in all.
fn records_after_short_blank_runs() -> String {
    let record = json!({"Item": {"pk": {"S": "a"}}});
    format!("{}{record}\n", "\n".repeat(3000)).repeat(200)
}

#[test]
fn reads_pause_by_the_bytes_read_across_lines_not_within_each_line() {
    let folder = Folder::new();
    let db = folder.file_db();
    table(&db, "Things");
    std::fs::write(
        folder.root().join("in/a.json"),
        records_after_short_blank_runs(),
    )
    .unwrap();
    set_limits(&db, |l| {
        l.read_budget = 4096;
        l.renew_every = Duration::ZERO;
    });
    let writes = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&writes);
    set_hook(&db, move |point| {
        if point == Point::InRowWrite {
            seen.fetch_add(1, Ordering::SeqCst);
        }
        Act::Go
    });
    let arn = start(&db, "Things");
    assert_eq!(wait(&db, &arn)["BulkOperationStatus"], "COMPLETED");
    // No line comes after 4 KiB of reading, but 600 KiB in 4 KiB pauses
    // still renews at each.
    let writes = writes.load(Ordering::SeqCst);
    assert!(writes > 100, "{writes} writes to the row");
}

#[test]
fn a_stop_is_seen_while_a_run_of_blank_lines_is_read() {
    let folder = Folder::new();
    let db = folder.file_db();
    table(&db, "Things");
    std::fs::write(folder.root().join("in/a.json"), "\n".repeat(1 << 20)).unwrap();
    set_limits(&db, |l| l.read_budget = 4096);
    let stopper = Arc::new(std::sync::Mutex::new(None));
    let (db2, slot) = (db.clone(), Arc::clone(&stopper));
    set_hook(&db, move |point| {
        if point == Point::BetweenReads && slot.lock().unwrap().is_none() {
            let db3 = db2.clone();
            *slot.lock().unwrap() = Some(std::thread::spawn(move || {
                let began = Instant::now();
                db3.stop_bulk_operations().unwrap();
                began.elapsed()
            }));
            until(|| db2.bulk_put.all_asked_to_stop());
        }
        Act::Go
    });
    let arn = start(&db, "Things");
    let ended = wait(&db, &arn);
    // The object has no records, so no page is ever reached: only a read
    // that returns to the worker sees the stop.
    assert_failed(&ended, "InternalServerError", super::worker::SHUT_DOWN);
    let took = stopper.lock().unwrap().take().unwrap().join().unwrap();
    assert!(took < Duration::from_secs(5), "{took:?}");
}

#[test]
fn a_stop_while_the_rest_of_a_stopped_object_is_read_ends_it_promptly() {
    let folder = Folder::new();
    let db = folder.file_db();
    table(&db, "Things");
    // The first line stops the object; the 4 MiB after it are read only for
    // the object's ETag.
    let mut body = b"not json\n".to_vec();
    body.resize(body.len() + (4 << 20), b'x');
    std::fs::write(folder.root().join("in/a.json"), body).unwrap();
    set_limits(&db, |l| l.read_budget = 4096);
    let pauses = Arc::new(AtomicUsize::new(0));
    let stopper = Arc::new(std::sync::Mutex::new(None));
    let (db2, slot, seen) = (db.clone(), Arc::clone(&stopper), Arc::clone(&pauses));
    set_hook(&db, move |point| {
        if point == Point::BetweenReads && seen.fetch_add(1, Ordering::SeqCst) == 0 {
            let db3 = db2.clone();
            *slot.lock().unwrap() = Some(std::thread::spawn(move || {
                let began = Instant::now();
                db3.stop_bulk_operations().unwrap();
                began.elapsed()
            }));
            until(|| db2.bulk_put.all_asked_to_stop());
        }
        Act::Go
    });
    let arn = start(&db, "Things");
    let ended = wait(&db, &arn);
    assert_failed(&ended, "InternalServerError", super::worker::SHUT_DOWN);
    let took = stopper.lock().unwrap().take().unwrap().join().unwrap();
    assert!(took < Duration::from_secs(5), "{took:?}");
    // Asked at the first pause and seen at the next, not after the 1,024
    // pauses the rest of the object would take.
    let pauses = pauses.load(Ordering::SeqCst);
    assert!(pauses <= 2, "{pauses} pauses");
}

/// Two megabytes of empty gzip members, then a member holding one record.
fn empty_gzip_members_then_a_record() -> Vec<u8> {
    let gzip = |text: &str| {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        std::io::Write::write_all(&mut encoder, text.as_bytes()).unwrap();
        encoder.finish().unwrap()
    };
    let empty = gzip("");
    let mut bytes = Vec::new();
    while bytes.len() < 2 << 20 {
        bytes.extend_from_slice(&empty);
    }
    bytes.extend_from_slice(&gzip(&format!("{}\n", json!({"Item": {"pk": {"S": "a"}}}))));
    bytes
}

fn start_gzip(db: &Database, table: &str) -> String {
    let mut request = start_request(table);
    request["InputS3Configuration"]["InputCompressionType"] = json!("GZIP");
    db.start_bulk_put_items(from(request))
        .unwrap()
        .bulk_operation_description
        .bulk_operation_arn
}

#[test]
fn a_run_of_empty_gzip_members_renews_the_lease_as_it_is_read() {
    let folder = Folder::new();
    let db = folder.file_db();
    table(&db, "Things");
    std::fs::write(
        folder.root().join("in/a.json.gz"),
        empty_gzip_members_then_a_record(),
    )
    .unwrap();
    set_limits(&db, |l| {
        l.read_budget = 4096;
        l.renew_every = Duration::ZERO;
    });
    let writes = Arc::new(AtomicUsize::new(0));
    let reading = Arc::new(AtomicBool::new(false));
    let (seen, flag) = (Arc::clone(&writes), Arc::clone(&reading));
    set_hook(&db, move |point| {
        match point {
            Point::AfterListing => flag.store(true, Ordering::SeqCst),
            Point::LineRead => flag.store(false, Ordering::SeqCst),
            Point::InRowWrite if flag.load(Ordering::SeqCst) => {
                seen.fetch_add(1, Ordering::SeqCst);
            }
            _ => {}
        }
        Act::Go
    });
    let arn = start_gzip(&db, "Things");
    assert_eq!(wait(&db, &arn)["BulkOperationStatus"], "COMPLETED");
    assert_eq!(count(&db, "Things"), 1);
    // Two megabytes of stored bytes in 4 KiB reads, with a renewal after
    // each, before the record is reached.
    let writes = writes.load(Ordering::SeqCst);
    assert!(writes > 200, "{writes} writes to the row");
}

#[test]
fn a_cancel_is_seen_while_a_run_of_empty_gzip_members_is_read() {
    let folder = Folder::new();
    let db = folder.file_db();
    table(&db, "Things");
    std::fs::write(
        folder.root().join("in/a.json.gz"),
        empty_gzip_members_then_a_record(),
    )
    .unwrap();
    set_limits(&db, |l| {
        l.read_budget = 4096;
        l.renew_every = Duration::ZERO;
    });
    let asked = Arc::new(AtomicBool::new(false));
    let started = Arc::new(std::sync::OnceLock::<String>::new());
    let (other, once, slot) = (db.clone(), Arc::clone(&asked), Arc::clone(&started));
    set_hook(&db, move |point| {
        if point == Point::BetweenReads && !once.swap(true, Ordering::SeqCst) {
            until(|| slot.get().is_some());
            other
                .cancel_bulk_operation(from(json!({"BulkOperationArn": slot.get().unwrap()})))
                .unwrap();
        }
        Act::Go
    });
    let arn = start_gzip(&db, "Things");
    started.set(arn.clone()).unwrap();
    let ended = wait(&db, &arn);
    // The cancel is asked at the first pause, a few kilobytes in, and seen
    // at the next, long before the record at the end is reached.
    assert!(asked.load(Ordering::SeqCst), "the read never paused");
    assert_eq!(ended["BulkOperationStatus"], "CANCELLED", "{ended}");
    assert_eq!(count(&db, "Things"), 0);
}
