//! UpdateTable changing a table's class: the limit of two changes in 30 days,
//! and the time of the change in the table's description.
//!
//! The limit is a wait, like the states strict timing stands for, so it
//! applies only with strict timing on. The tests of the limit switch it on;
//! with it off a third change is taken, as it was before the limit, and the
//! time of each change is still reported.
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

/// `db` with strict timing on, which the limit applies under.
fn strict(db: Database) -> Database {
    db.with_strict_timing(true)
}

/// Create the table and describe it twice, which ends the CREATING state a
/// new table is in with strict timing on.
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
    for _ in 0..2 {
        db.describe_table(serde_json::from_value(json!({"TableName": TABLE})).unwrap())
            .unwrap();
    }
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

const INVALID_TABLE_CLASS: &str = "Invalid table-class parameter provided. Please try again with \
     a valid table-class value: [STANDARD, STANDARD_INFREQUENT_ACCESS].";

/// A class DynamoDB doesn't have, in lower case or empty included, gets
/// CreateTable's sentence, and the table keeps its class. A table that doesn't
/// exist gets it too: the class is checked before the table is looked up.
#[test]
fn a_class_it_doesnt_have_is_refused_ahead_of_a_missing_table() {
    let db = Database::memory().unwrap();
    let refused = (
        "ValidationException".to_string(),
        INVALID_TABLE_CLASS.to_string(),
    );
    for class in ["BOGUS", "standard", ""] {
        assert_eq!(change_class(&db, class), Err(refused.clone()), "{class:?}");
    }
    create_table(&db);
    for class in ["BOGUS", "standard", ""] {
        assert_eq!(change_class(&db, class), Err(refused.clone()), "{class:?}");
    }
    assert_eq!(summary(&db), Value::Null);
}

#[test]
fn a_third_change_is_refused_and_leaves_the_class_as_it_was() {
    let db = strict(Database::memory().unwrap());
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

/// With strict timing off, the default, a third change and a fourth are taken,
/// as they were before the limit, and each is reported with its time.
#[test]
fn with_strict_timing_off_every_change_is_taken() {
    let db = Database::memory().unwrap();
    create_table(&db);
    for class in [
        "STANDARD_INFREQUENT_ACCESS",
        "STANDARD",
        "STANDARD_INFREQUENT_ACCESS",
        "STANDARD",
    ] {
        let answered = change_class(&db, class).unwrap();
        assert_eq!(answered["TableClass"], class);
        assert!(answered["LastUpdateDateTime"].is_f64(), "{answered}");
        assert_eq!(summary(&db)["TableClass"], class);
    }
}

/// Not observed: the 30 days are the message's, counted here from each change.
#[test]
fn a_change_is_taken_again_thirty_days_after_the_first() {
    let clock = ManualClock::new(1_800_000_000);
    let db = strict(Database::memory_with_clock(clock.arc()).unwrap());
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
    let db = strict(Database::memory().unwrap());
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

    let db = strict(Database::new(path).unwrap());
    create_table(&db);
    change_class(&db, "STANDARD_INFREQUENT_ACCESS").unwrap();
    change_class(&db, "STANDARD").unwrap();
    let before = summary(&db);
    assert!(before["LastUpdateDateTime"].is_f64(), "{before}");
    drop(db);

    let db = strict(Database::new(path).unwrap());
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
    let db = strict(Database::memory().unwrap());
    create_table(&db);
    change_class(&db, "STANDARD_INFREQUENT_ACCESS").unwrap();
    change_class(&db, "STANDARD").unwrap();

    db.delete_table(serde_json::from_value(json!({"TableName": TABLE})).unwrap())
        .unwrap();
    // With strict timing on the name is held as DELETING until its second
    // describe, which no longer finds the table.
    for _ in 0..2 {
        let _ = db.describe_table(serde_json::from_value(json!({"TableName": TABLE})).unwrap());
    }
    create_table(&db);
    assert_eq!(summary(&db), Value::Null);

    change_class(&db, "STANDARD_INFREQUENT_ACCESS").unwrap();
    change_class(&db, "STANDARD").unwrap();
    assert_eq!(
        change_class(&db, "STANDARD_INFREQUENT_ACCESS"),
        Err(limit_exceeded())
    );
}

/// The whole description of the table, as DescribeTable gives it.
fn described(db: &Database) -> Value {
    let response = db
        .describe_table(serde_json::from_value(json!({"TableName": TABLE})).unwrap())
        .unwrap();
    serde_json::to_value(response).unwrap()["Table"].clone()
}

/// Other changes an UpdateTable can carry beside a change of class.
const BESIDE_A_CLASS_CHANGE: &[(&str, &str)] = &[
    (
        "deletion protection",
        r#"{"DeletionProtectionEnabled": true}"#,
    ),
    (
        "a switch to provisioned billing",
        r#"{"BillingMode": "PROVISIONED",
            "ProvisionedThroughput": {"ReadCapacityUnits": 3, "WriteCapacityUnits": 3}}"#,
    ),
    (
        "a stream",
        r#"{"StreamSpecification": {"StreamEnabled": true, "StreamViewType": "KEYS_ONLY"}}"#,
    ),
    (
        "a new global secondary index",
        r#"{"AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "g", "AttributeType": "S"}],
            "GlobalSecondaryIndexUpdates": [{"Create": {
                "IndexName": "byG",
                "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}}}]}"#,
    ),
];

/// Not observed: a request that asks for a third class change and for
/// something else. The class change is refused, so none of the request is
/// applied.
#[test]
fn a_refused_class_change_applies_nothing_else_in_the_request() {
    for (case, other) in BESIDE_A_CLASS_CHANGE {
        let db = strict(Database::memory().unwrap());
        create_table(&db);
        change_class(&db, "STANDARD_INFREQUENT_ACCESS").unwrap();
        change_class(&db, "STANDARD").unwrap();
        let before = described(&db);

        let mut request: Value = serde_json::from_str(other).unwrap();
        request["TableName"] = json!(TABLE);
        // The other change is one the table would take on its own.
        {
            let alone = strict(Database::memory().unwrap());
            create_table(&alone);
            let unchanged = described(&alone);
            alone
                .update_table(serde_json::from_value(request.clone()).unwrap())
                .unwrap_or_else(|e| panic!("{case} alone: {e}"));
            assert_ne!(described(&alone), unchanged, "{case} alone");
        }

        request["TableClass"] = json!("STANDARD_INFREQUENT_ACCESS");
        let refused = db
            .update_table(serde_json::from_value(request).unwrap())
            .map(|_| ())
            .map_err(|e| e.to_string());
        assert_eq!(refused, Err(LIMIT.to_string()), "{case}");
        assert_eq!(described(&db), before, "{case}");
        // Nothing is left pending either: a second description is the same.
        assert_eq!(described(&db), before, "{case}");
    }
}

/// Put `changes`, the times of class changes in seconds before now, in the
/// table's stored record in the order given.
fn store_class_changes(path: &std::path::Path, table_id: &str, seconds_ago: &[f64]) {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs_f64();
    let times: Vec<f64> = seconds_ago.iter().map(|ago| now - ago).collect();
    let record = json!({"TableId": table_id, "TableClassChanges": times});
    rusqlite::Connection::open(path)
        .unwrap()
        .execute(
            "INSERT OR REPLACE INTO _config (key, value) VALUES (?1, ?2)",
            [format!("setting_changes:{TABLE}"), record.to_string()],
        )
        .unwrap();
}

/// The stored times are not relied on to be in time order. With the latest
/// stored first, a change is taken, and the two latest are then the stored
/// one from ten seconds ago and the new one, so the next is refused.
#[test]
fn the_two_latest_changes_count_whatever_order_they_are_stored_in() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("classed.db");
    let db = strict(Database::new(path.to_str().unwrap()).unwrap());
    create_table(&db);
    let table_id = described(&db)["TableId"].as_str().unwrap().to_string();
    let day = DAY.as_secs_f64();

    store_class_changes(&path, &table_id, &[10.0, 31.0 * day]);
    // The time reported is the latest, not the last in the list.
    let before = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs_f64();
    change_class(&db, "STANDARD_INFREQUENT_ACCESS").unwrap();
    let reported = summary(&db)["LastUpdateDateTime"].as_f64().unwrap();
    assert!(reported >= before - 1.0, "{reported} is not the new change");
    assert_eq!(change_class(&db, "STANDARD"), Err(limit_exceeded()));

    // And with nothing but the stored record: the latest of its times is
    // the one reported.
    store_class_changes(&path, &table_id, &[10.0, 31.0 * day]);
    let reported = summary(&db)["LastUpdateDateTime"].as_f64().unwrap();
    assert!((before - reported - 10.0).abs() < 5.0, "{reported}");
}

/// The record is read from the file on every UpdateTable, so a second handle
/// on the same file counts the changes the first one made.
#[test]
fn a_second_handle_on_the_file_counts_the_changes_the_first_made() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("classed.db");
    let first = strict(Database::new(path.to_str().unwrap()).unwrap());
    create_table(&first);
    let second = strict(Database::new(path.to_str().unwrap()).unwrap());
    assert_eq!(summary(&second), Value::Null);

    change_class(&first, "STANDARD_INFREQUENT_ACCESS").unwrap();
    change_class(&first, "STANDARD").unwrap();
    assert_eq!(
        change_class(&second, "STANDARD_INFREQUENT_ACCESS"),
        Err(limit_exceeded())
    );
}

/// The record is read once UpdateTable holds the file's write lock, not
/// before it. Another process holds the lock here, records two changes and
/// commits while the call waits, and the call is refused on that count. Read
/// before the lock, the record would have shown no changes and the class
/// would have changed a third time.
#[test]
fn changes_committed_while_the_call_waits_for_the_file_are_counted() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("classed.db");
    let db = strict(Database::new(path.to_str().unwrap()).unwrap());
    create_table(&db);
    let table_id = described(&db)["TableId"].clone();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs_f64();
    let record = json!({"TableId": table_id, "TableClassChanges": [now - 20.0, now - 10.0]});

    let other = rusqlite::Connection::open(&path).unwrap();
    other.execute_batch("BEGIN IMMEDIATE").unwrap();
    other
        .execute(
            "INSERT OR REPLACE INTO _config (key, value) VALUES (?1, ?2)",
            [format!("setting_changes:{TABLE}"), record.to_string()],
        )
        .unwrap();

    std::thread::scope(|scope| {
        let waiting = scope.spawn(|| change_class(&db, "STANDARD_INFREQUENT_ACCESS"));
        std::thread::sleep(Duration::from_millis(500));
        assert!(!waiting.is_finished(), "the call didn't wait for the file");
        other.execute_batch("COMMIT").unwrap();
        assert_eq!(waiting.join().unwrap(), Err(limit_exceeded()));
    });
    // The table still has no class of its own.
    assert_eq!(summary(&db), Value::Null);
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

    /// Create the table and describe it twice, so it is ACTIVE either way.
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
        for _ in 0..2 {
            send(url, "DescribeTable", json!({"TableName": TABLE})).await;
        }
    }

    #[tokio::test]
    async fn with_strict_timing_off_a_third_change_is_taken_over_http() {
        let url = start_server(false).await;
        create_table_over_http(&url).await;
        for class in [
            "STANDARD_INFREQUENT_ACCESS",
            "STANDARD",
            "STANDARD_INFREQUENT_ACCESS",
        ] {
            let (status, answer) = send(
                &url,
                "UpdateTable",
                json!({"TableName": TABLE, "TableClass": class}),
            )
            .await;
            assert_eq!(status, 200, "{answer}");
        }
        let (_, described) = send(&url, "DescribeTable", json!({"TableName": TABLE})).await;
        assert_eq!(
            described["Table"]["TableClassSummary"]["TableClass"],
            "STANDARD_INFREQUENT_ACCESS"
        );
    }

    #[tokio::test]
    async fn a_class_it_doesnt_have_reaches_a_client_as_a_validation_error() {
        let url = start_server(false).await;
        for table_exists in [false, true] {
            if table_exists {
                create_table_over_http(&url).await;
            }
            let (status, answer) = send(
                &url,
                "UpdateTable",
                json!({"TableName": TABLE, "TableClass": "standard"}),
            )
            .await;
            assert_eq!(status, 400, "{answer}");
            assert_eq!(
                answer["__type"],
                "com.amazon.coral.validate#ValidationException"
            );
            assert_eq!(answer["message"], INVALID_TABLE_CLASS);
        }
    }

    #[tokio::test]
    async fn the_third_change_reaches_a_client_as_a_limit_exceeded_error() {
        let url = start_server(true).await;
        create_table_over_http(&url).await;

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
