//! UpdateTimeToLive refusing a second change to a table's time to live for an
//! hour after the first.
//!
//! Observed on an on-demand table keyed on `pk`: time to live was enabled,
//! and a disable sent straight after was refused and left it enabled
//! (eu-west-2 and us-west-2, 30 November 2026), as was a disable sent once
//! DescribeTimeToLive had reported the enable ENABLED (eu-west-2, 29 November
//! 2026).
//!
//! The rest is from DynamoDB's API reference for UpdateTimeToLive, which
//! says: "It can take up to one hour for the change to fully process. Any
//! additional UpdateTimeToLive calls for the same table during this one hour
//! duration result in a ValidationException." So here a call inside the hour
//! after an accepted change that would turn time to live on or off again is
//! refused, and "up to one hour" makes the fixed hour an upper bound on
//! DynamoDB's own wait. The tests that rest on the reference say so. A call
//! that would change nothing is refused for that first, as already enabled
//! or already disabled, and starts no wait.
//!
//! The wait is one of the transient states strict timing stands for, so it
//! applies only with strict timing on. The tests of the wait switch it on;
//! with it off every change is taken at once, as it was before the wait.

use std::time::Duration;

use dynoxide::Database;
use dynoxide::storage_backend::ManualClock;
use serde_json::{Value, json};

const TABLE: &str = "Expiring";
const ATTRIBUTE: &str = "expires_at";

const TOO_SOON: &str = "Time to live has been modified multiple times within a fixed interval";

const MINUTE: Duration = Duration::from_secs(60);

/// A code and message, as `(String, String)`.
type Refusal = (String, String);

fn too_soon() -> Refusal {
    ("ValidationException".to_string(), TOO_SOON.to_string())
}

/// `TimeToLive is already enabled` or `already disabled`.
fn already(state: &str) -> Refusal {
    (
        "ValidationException".to_string(),
        format!("TimeToLive is already {state}"),
    )
}

/// `db` with strict timing on, which the wait applies under.
fn strict(db: Database) -> Database {
    db.with_strict_timing(true)
}

fn create_table(db: &Database) {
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
}

fn update(db: &Database, enabled: bool) -> Result<Value, Refusal> {
    db.update_time_to_live(
        serde_json::from_value(json!({
            "TableName": TABLE,
            "TimeToLiveSpecification": {"Enabled": enabled, "AttributeName": ATTRIBUTE}
        }))
        .unwrap(),
    )
    .map(|response| serde_json::to_value(response).unwrap()["TimeToLiveSpecification"].clone())
    .map_err(|e| {
        let code = e.error_type().rsplit('#').next().unwrap().to_string();
        (code, e.to_string())
    })
}

fn described(db: &Database) -> Value {
    let response = db
        .describe_time_to_live(serde_json::from_value(json!({"TableName": TABLE})).unwrap())
        .unwrap();
    serde_json::to_value(response).unwrap()["TimeToLiveDescription"].clone()
}

fn enabled() -> Value {
    json!({"TimeToLiveStatus": "ENABLED", "AttributeName": ATTRIBUTE})
}

fn disabled() -> Value {
    json!({"TimeToLiveStatus": "DISABLED"})
}

#[test]
fn a_disable_after_the_enable_is_described_is_refused_and_leaves_it_enabled() {
    let db = strict(Database::memory().unwrap());
    create_table(&db);
    assert_eq!(described(&db), disabled());

    assert_eq!(
        update(&db, true),
        Ok(json!({"Enabled": true, "AttributeName": ATTRIBUTE}))
    );
    // Describing it doesn't end the wait.
    assert_eq!(described(&db), enabled());

    assert_eq!(update(&db, false), Err(too_soon()));
    assert_eq!(described(&db), enabled());
}

/// With strict timing off, the default, there is no wait: a disable straight
/// after the enable is taken, and so is an enable straight after that.
#[test]
fn with_strict_timing_off_every_change_is_taken_at_once() {
    let db = Database::memory().unwrap();
    create_table(&db);
    assert!(update(&db, true).is_ok());
    assert_eq!(
        update(&db, false),
        Ok(json!({"Enabled": false, "AttributeName": ATTRIBUTE}))
    );
    assert_eq!(described(&db), disabled());
    assert!(update(&db, true).is_ok());
    assert_eq!(described(&db), enabled());
}

/// The hour is the API reference's, not an observation. A refused call
/// doesn't start it again: the wait runs from the last change that was taken.
#[test]
fn the_next_change_is_taken_an_hour_after_the_last() {
    let clock = ManualClock::new(1_800_000_000);
    let db = strict(Database::memory_with_clock(clock.arc()).unwrap());
    create_table(&db);
    update(&db, true).unwrap();

    clock.tick(59 * MINUTE);
    assert_eq!(update(&db, false), Err(too_soon()));
    clock.tick(MINUTE - Duration::from_secs(1));
    assert_eq!(update(&db, false), Err(too_soon()));
    assert_eq!(described(&db), enabled());

    clock.tick(Duration::from_secs(1));
    assert_eq!(
        update(&db, false),
        Ok(json!({"Enabled": false, "AttributeName": ATTRIBUTE}))
    );
    assert_eq!(described(&db), disabled());

    // The disable is a change too, and holds off the next one.
    assert_eq!(update(&db, true), Err(too_soon()));
    clock.tick(60 * MINUTE);
    assert!(update(&db, true).is_ok());
    assert_eq!(described(&db), enabled());
}

/// An enable that repeats the one just taken is refused as already enabled,
/// not for the wait, though it is inside the hour (eu-west-2 and us-west-2,
/// 30 November 2026).
#[test]
fn a_repeat_of_the_enable_inside_the_hour_is_refused_as_already_enabled() {
    let db = strict(Database::memory().unwrap());
    create_table(&db);
    update(&db, true).unwrap();
    assert_eq!(update(&db, true), Err(already("enabled")));
    assert_eq!(described(&db), enabled());
}

/// From the API reference, not observed: a disable is a change like an
/// enable, and for the hour after it an enable is refused. A second disable
/// is refused as already disabled.
#[test]
fn an_enable_is_refused_for_the_hour_after_a_disable() {
    let clock = ManualClock::new(1_800_000_000);
    let db = strict(Database::memory_with_clock(clock.arc()).unwrap());
    create_table(&db);
    update(&db, true).unwrap();
    clock.tick(60 * MINUTE);
    update(&db, false).unwrap();

    clock.tick(MINUTE);
    assert_eq!(update(&db, false), Err(already("disabled")));
    assert_eq!(update(&db, true), Err(too_soon()));
    assert_eq!(described(&db), disabled());

    clock.tick(59 * MINUTE);
    assert!(update(&db, true).is_ok());
    assert_eq!(described(&db), enabled());
}

/// A disable on a table whose time to live is off is refused as already
/// disabled, and starts no wait: an enable straight after is taken (eu-west-2
/// and us-west-2, 30 November 2026).
#[test]
fn a_disable_where_time_to_live_is_off_is_refused_and_starts_no_wait() {
    let db = strict(Database::memory().unwrap());
    create_table(&db);
    assert_eq!(update(&db, false), Err(already("disabled")));
    assert_eq!(update(&db, false), Err(already("disabled")));
    assert!(update(&db, true).is_ok());
    assert_eq!(described(&db), enabled());
}

/// Once the hour after the enable is over, a repeat of the enable is still
/// refused as already enabled, and a disable is taken.
#[test]
fn after_the_hour_a_repeat_of_the_enable_is_still_refused_and_a_disable_is_taken() {
    let clock = ManualClock::new(1_800_000_000);
    let db = strict(Database::memory_with_clock(clock.arc()).unwrap());
    create_table(&db);
    update(&db, true).unwrap();

    clock.tick(60 * MINUTE);
    assert_eq!(update(&db, true), Err(already("enabled")));
    assert_eq!(described(&db), enabled());
    assert!(update(&db, false).is_ok());
    assert_eq!(described(&db), disabled());
}

/// The time of the change is stored with the database, so closing it doesn't
/// end the wait.
#[test]
fn the_wait_holds_when_the_database_is_opened_again() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("expiring.db");
    let path = path.to_str().unwrap();

    let db = strict(Database::new(path).unwrap());
    create_table(&db);
    update(&db, true).unwrap();
    drop(db);

    let db = strict(Database::new(path).unwrap());
    assert_eq!(update(&db, false), Err(too_soon()));
    assert_eq!(described(&db), enabled());
}

/// The time of the change is read from the file on every call, so a second
/// handle on the same file is held off by a change the first one made. The
/// second handle has read the table before that change, and reads it again
/// once the first has committed.
#[test]
fn a_second_handle_on_the_file_is_held_off_by_the_first_ones_change() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("expiring.db");
    let first = strict(Database::new(path.to_str().unwrap()).unwrap());
    create_table(&first);
    let second = strict(Database::new(path.to_str().unwrap()).unwrap());
    assert_eq!(described(&second), disabled());

    update(&first, true).unwrap();
    assert_eq!(update(&second, false), Err(too_soon()));
    assert_eq!(described(&second), enabled());
    assert_eq!(described(&first), enabled());
}

/// The time of the last change is read once the call holds the file's write
/// lock, not before it. Another process holds the lock here, records a change
/// and commits while the call waits, and the call is held off by that change.
/// Read before the lock, the record would have shown no change and the call
/// would have been taken.
#[test]
fn a_change_committed_while_the_call_waits_for_the_file_holds_it_off() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("expiring.db");
    let db = strict(Database::new(path.to_str().unwrap()).unwrap());
    create_table(&db);
    let table = db
        .describe_table(serde_json::from_value(json!({"TableName": TABLE})).unwrap())
        .unwrap();
    let table_id = serde_json::to_value(table).unwrap()["Table"]["TableId"].clone();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs_f64();
    let record = json!({"TableId": table_id, "TimeToLiveChange": now});

    let other = rusqlite::Connection::open(&path).unwrap();
    other.execute_batch("BEGIN IMMEDIATE").unwrap();
    other
        .execute(
            "INSERT OR REPLACE INTO _config (key, value) VALUES (?1, ?2)",
            [format!("setting_changes:{TABLE}"), record.to_string()],
        )
        .unwrap();

    std::thread::scope(|scope| {
        let waiting = scope.spawn(|| update(&db, true));
        std::thread::sleep(Duration::from_millis(500));
        assert!(!waiting.is_finished(), "the call didn't wait for the file");
        other.execute_batch("COMMIT").unwrap();
        assert_eq!(waiting.join().unwrap(), Err(too_soon()));
    });
    assert_eq!(described(&db), disabled());
}

/// Not observed: a table created under the name of a deleted one is a new
/// table, and the old one's change isn't held against it.
#[test]
fn a_table_created_again_under_the_name_can_be_changed_at_once() {
    let db = strict(Database::memory().unwrap());
    create_table(&db);
    update(&db, true).unwrap();

    db.delete_table(serde_json::from_value(json!({"TableName": TABLE})).unwrap())
        .unwrap();
    // With strict timing on the name is held as DELETING until its second
    // describe, which no longer finds the table.
    for _ in 0..2 {
        let _ = db.describe_table(serde_json::from_value(json!({"TableName": TABLE})).unwrap());
    }
    create_table(&db);
    assert_eq!(described(&db), disabled());
    assert!(update(&db, true).is_ok());
}

#[cfg(feature = "http-server")]
mod over_http {
    use super::*;

    async fn start_server(strict_timing: bool) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let db = Database::memory()
            .unwrap()
            .with_strict_timing(strict_timing);
        tokio::spawn(async move {
            dynoxide::server::serve_on(listener, db).await;
        });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        url
    }

    /// The HTTP status and the body of the answer to a request.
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

    fn ttl(enabled: bool) -> Value {
        json!({
            "TableName": TABLE,
            "TimeToLiveSpecification": {"Enabled": enabled, "AttributeName": ATTRIBUTE}
        })
    }

    async fn create_table_over_http(url: &str) {
        let (status, created) = send(
            url,
            "CreateTable",
            json!({
                "TableName": TABLE,
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "BillingMode": "PAY_PER_REQUEST"
            }),
        )
        .await;
        assert_eq!(status, 200, "{created}");
    }

    #[tokio::test]
    async fn with_strict_timing_off_a_disable_straight_after_the_enable_is_taken() {
        let url = start_server(false).await;
        create_table_over_http(&url).await;

        let (status, answer) = send(&url, "UpdateTimeToLive", ttl(true)).await;
        assert_eq!(status, 200, "{answer}");
        let (status, answer) = send(&url, "UpdateTimeToLive", ttl(false)).await;
        assert_eq!(status, 200, "{answer}");
        let (_, answer) = send(&url, "DescribeTimeToLive", json!({"TableName": TABLE})).await;
        assert_eq!(answer["TimeToLiveDescription"], disabled());
    }

    #[tokio::test]
    async fn the_refusal_reaches_a_client_as_a_validation_error() {
        let url = start_server(true).await;
        create_table_over_http(&url).await;

        let (status, answer) = send(&url, "UpdateTimeToLive", ttl(true)).await;
        assert_eq!(status, 200, "{answer}");
        let describe = json!({"TableName": TABLE});
        let (_, answer) = send(&url, "DescribeTimeToLive", describe.clone()).await;
        assert_eq!(answer["TimeToLiveDescription"], enabled());

        let (status, answer) = send(&url, "UpdateTimeToLive", ttl(false)).await;
        assert_eq!(status, 400, "{answer}");
        assert_eq!(
            answer["__type"],
            "com.amazon.coral.validate#ValidationException"
        );
        assert_eq!(answer["message"], TOO_SOON);

        let (_, answer) = send(&url, "DescribeTimeToLive", describe).await;
        assert_eq!(answer["TimeToLiveDescription"], enabled());
    }
}
