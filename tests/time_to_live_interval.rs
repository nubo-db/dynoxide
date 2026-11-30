//! UpdateTimeToLive refusing a second change to a table's time to live soon
//! after the first.
//!
//! Observed in eu-west-2 on 29 November 2026 on an on-demand table keyed on
//! `pk`: time to live was enabled on `expires_at`, DescribeTimeToLive
//! reported it ENABLED, and a disable sent then was refused and left it
//! ENABLED. How long the refusal lasts wasn't observed. DynamoDB's API
//! reference for UpdateTimeToLive gives an hour, and says any further call
//! for the table inside it is refused. The tests that rest on that say so.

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
    let db = Database::memory().unwrap();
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

/// The hour is the API reference's, not an observation. A refused call
/// doesn't start it again: the wait runs from the last change that was taken.
#[test]
fn the_next_change_is_taken_an_hour_after_the_last() {
    let clock = ManualClock::new(1_800_000_000);
    let db = Database::memory_with_clock(clock.arc()).unwrap();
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

/// From the API reference, which refuses any further call for the table: an
/// enable that repeats the one just taken is refused like a disable.
#[test]
fn a_repeat_of_the_enable_is_refused_inside_the_hour() {
    let db = Database::memory().unwrap();
    create_table(&db);
    update(&db, true).unwrap();
    assert_eq!(update(&db, true), Err(too_soon()));
    assert_eq!(described(&db), enabled());
}

/// Not observed: a disable on a table whose time to live is already off is
/// accepted, as it was before, and changes nothing, so it starts no hour.
#[test]
fn a_call_that_changes_nothing_holds_nothing_off() {
    let db = Database::memory().unwrap();
    create_table(&db);
    assert!(update(&db, false).is_ok());
    assert!(update(&db, false).is_ok());
    assert!(update(&db, true).is_ok());
    assert_eq!(described(&db), enabled());
}

/// The time of the change is stored with the database, so closing it doesn't
/// end the wait.
#[test]
fn the_wait_holds_when_the_database_is_opened_again() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("expiring.db");
    let path = path.to_str().unwrap();

    let db = Database::new(path).unwrap();
    create_table(&db);
    update(&db, true).unwrap();
    drop(db);

    let db = Database::new(path).unwrap();
    assert_eq!(update(&db, false), Err(too_soon()));
    assert_eq!(described(&db), enabled());
}

/// Not observed: a table created under the name of a deleted one is a new
/// table, and the old one's change isn't held against it.
#[test]
fn a_table_created_again_under_the_name_can_be_changed_at_once() {
    let db = Database::memory().unwrap();
    create_table(&db);
    update(&db, true).unwrap();

    db.delete_table(serde_json::from_value(json!({"TableName": TABLE})).unwrap())
        .unwrap();
    create_table(&db);
    assert_eq!(described(&db), disabled());
    assert!(update(&db, true).is_ok());
}

#[cfg(feature = "http-server")]
mod over_http {
    use super::*;

    async fn start_server() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let db = Database::memory().unwrap();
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

    #[tokio::test]
    async fn the_refusal_reaches_a_client_as_a_validation_error() {
        let url = start_server().await;
        let (status, created) = send(
            &url,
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
