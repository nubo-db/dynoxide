//! UpdateTable changing a table's class: the limit of two changes in 30 days,
//! and the time of the change in the table's description.
//!
//! Observed in eu-west-2 on 29 November 2026 on an on-demand table keyed on
//! `pk`: the class went to STANDARD_INFREQUENT_ACCESS and back to STANDARD, a
//! third change straight after was refused and left the class at STANDARD,
//! and the description after a change carried a `LastUpdateDateTime`. The
//! tests that go further than that say so.

use std::time::Duration;

use dynoxide::Database;
use dynoxide::storage_backend::ManualClock;
use serde_json::{Value, json};

const TABLE: &str = "Classed";

const LIMIT: &str =
    "Subscriber limit exceeded: Updates to TableClass are limited to 2 times in 30 day(s).";

const DAY: Duration = Duration::from_secs(24 * 60 * 60);

/// A code and message, as `(String, String)`.
type Refusal = (String, String);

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

/// Ask for `class`, and answer with the summary UpdateTable returns.
fn change_class(db: &Database, class: &str) -> Result<Value, Refusal> {
    db.update_table(
        serde_json::from_value(json!({"TableName": TABLE, "TableClass": class})).unwrap(),
    )
    .map(|response| {
        serde_json::to_value(response).unwrap()["TableDescription"]["TableClassSummary"].clone()
    })
    .map_err(|e| {
        let code = e.error_type().rsplit('#').next().unwrap().to_string();
        (code, e.to_string())
    })
}

/// The table's `TableClassSummary` as DescribeTable gives it.
fn summary(db: &Database) -> Value {
    let response = db
        .describe_table(serde_json::from_value(json!({"TableName": TABLE})).unwrap())
        .unwrap();
    serde_json::to_value(response).unwrap()["Table"]["TableClassSummary"].clone()
}

fn limit_exceeded() -> Refusal {
    ("LimitExceededException".to_string(), LIMIT.to_string())
}

#[test]
fn a_third_change_is_refused_and_leaves_the_class_as_it_was() {
    let db = Database::memory().unwrap();
    create_table(&db);

    change_class(&db, "STANDARD_INFREQUENT_ACCESS").unwrap();
    assert_eq!(summary(&db)["TableClass"], "STANDARD_INFREQUENT_ACCESS");
    change_class(&db, "STANDARD").unwrap();
    assert_eq!(summary(&db)["TableClass"], "STANDARD");

    assert_eq!(
        change_class(&db, "STANDARD_INFREQUENT_ACCESS"),
        Err(limit_exceeded())
    );
    assert_eq!(summary(&db)["TableClass"], "STANDARD");
}

/// Not observed: the 30 days are the message's, counted here from each change.
#[test]
fn a_change_is_taken_again_thirty_days_after_the_first() {
    let clock = ManualClock::new(1_800_000_000);
    let db = Database::memory_with_clock(clock.arc()).unwrap();
    create_table(&db);

    change_class(&db, "STANDARD_INFREQUENT_ACCESS").unwrap();
    clock.tick(DAY);
    change_class(&db, "STANDARD").unwrap();

    // 29 days and 23 hours after the first change.
    clock.tick(29 * DAY - Duration::from_secs(60 * 60));
    assert_eq!(
        change_class(&db, "STANDARD_INFREQUENT_ACCESS"),
        Err(limit_exceeded())
    );

    // 30 days after the first, and 29 after the second.
    clock.tick(Duration::from_secs(60 * 60));
    change_class(&db, "STANDARD_INFREQUENT_ACCESS").unwrap();
    assert_eq!(summary(&db)["TableClass"], "STANDARD_INFREQUENT_ACCESS");

    // That makes two inside 30 days again.
    assert_eq!(change_class(&db, "STANDARD"), Err(limit_exceeded()));
}

#[test]
fn the_description_carries_the_time_of_the_change() {
    let clock = ManualClock::new(1_800_000_000);
    let db = Database::memory_with_clock(clock.arc()).unwrap();
    create_table(&db);
    // A table that has had no class set is described without a summary.
    assert_eq!(summary(&db), Value::Null);

    clock.tick(Duration::from_millis(90_500));
    let changed = json!({
        "TableClass": "STANDARD_INFREQUENT_ACCESS",
        "LastUpdateDateTime": 1_800_000_090.5
    });
    // UpdateTable's own answer wasn't observed. It is given the same summary.
    assert_eq!(
        change_class(&db, "STANDARD_INFREQUENT_ACCESS"),
        Ok(changed.clone())
    );
    clock.tick(DAY);
    assert_eq!(summary(&db), changed);

    change_class(&db, "STANDARD").unwrap();
    assert_eq!(
        summary(&db),
        json!({"TableClass": "STANDARD", "LastUpdateDateTime": 1_800_086_490.5})
    );
}

/// Not observed: a request naming the class the table already has changes
/// nothing, so it isn't counted as one of the two and carries no new time.
#[test]
fn a_request_for_the_class_the_table_has_is_not_a_change() {
    let db = Database::memory().unwrap();
    create_table(&db);

    for _ in 0..3 {
        assert_eq!(
            change_class(&db, "STANDARD"),
            Ok(json!({"TableClass": "STANDARD"}))
        );
    }
    change_class(&db, "STANDARD_INFREQUENT_ACCESS").unwrap();
    change_class(&db, "STANDARD").unwrap();
    // The limit doesn't refuse a request that would change nothing either.
    assert!(change_class(&db, "STANDARD").is_ok());
    assert_eq!(
        change_class(&db, "STANDARD_INFREQUENT_ACCESS"),
        Err(limit_exceeded())
    );
}

/// The changes are stored with the database, so closing it doesn't clear them.
#[test]
fn the_limit_holds_when_the_database_is_opened_again() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("classed.db");
    let path = path.to_str().unwrap();

    let db = Database::new(path).unwrap();
    create_table(&db);
    change_class(&db, "STANDARD_INFREQUENT_ACCESS").unwrap();
    change_class(&db, "STANDARD").unwrap();
    let before = summary(&db);
    assert!(before["LastUpdateDateTime"].is_f64(), "{before}");
    drop(db);

    let db = Database::new(path).unwrap();
    assert_eq!(summary(&db), before);
    assert_eq!(
        change_class(&db, "STANDARD_INFREQUENT_ACCESS"),
        Err(limit_exceeded())
    );
}

/// Not observed: a table created under the name of a deleted one is a new
/// table, with none of the old one's changes held against it.
#[test]
fn a_table_created_again_under_the_name_starts_with_no_changes() {
    let db = Database::memory().unwrap();
    create_table(&db);
    change_class(&db, "STANDARD_INFREQUENT_ACCESS").unwrap();
    change_class(&db, "STANDARD").unwrap();

    db.delete_table(serde_json::from_value(json!({"TableName": TABLE})).unwrap())
        .unwrap();
    create_table(&db);
    assert_eq!(summary(&db), Value::Null);

    change_class(&db, "STANDARD_INFREQUENT_ACCESS").unwrap();
    change_class(&db, "STANDARD").unwrap();
    assert_eq!(
        change_class(&db, "STANDARD_INFREQUENT_ACCESS"),
        Err(limit_exceeded())
    );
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

    #[tokio::test]
    async fn the_third_change_reaches_a_client_as_a_limit_exceeded_error() {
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

        for class in ["STANDARD_INFREQUENT_ACCESS", "STANDARD"] {
            let (status, answer) = send(
                &url,
                "UpdateTable",
                json!({"TableName": TABLE, "TableClass": class}),
            )
            .await;
            assert_eq!(status, 200, "{answer}");
            let (_, described) = send(&url, "DescribeTable", json!({"TableName": TABLE})).await;
            let summary = &described["Table"]["TableClassSummary"];
            assert_eq!(summary["TableClass"], class);
            assert!(summary["LastUpdateDateTime"].is_f64(), "{summary}");
        }

        let (status, answer) = send(
            &url,
            "UpdateTable",
            json!({"TableName": TABLE, "TableClass": "STANDARD_INFREQUENT_ACCESS"}),
        )
        .await;
        assert_eq!(status, 400, "{answer}");
        assert_eq!(
            answer["__type"],
            "com.amazonaws.dynamodb.v20120810#LimitExceededException"
        );
        assert_eq!(answer["message"], LIMIT);

        let (_, described) = send(&url, "DescribeTable", json!({"TableName": TABLE})).await;
        assert_eq!(
            described["Table"]["TableClassSummary"]["TableClass"],
            "STANDARD"
        );
    }
}
