//! `BillingModeSummary` and `TableThroughputModeSummary` in a table's
//! description: the time an on-demand table became one, and what UpdateTable
//! switching the billing mode does to them.
//!
//! Observed in eu-west-2 on 29 November 2026 on a table created on-demand and
//! keyed on `pk`: after a switch to PROVISIONED the description carried a
//! `BillingModeSummary` of PROVISIONED beside the new throughput, and after
//! the switch back it carried PAY_PER_REQUEST, a
//! `LastUpdateToPayPerRequestDateTime` and a throughput of zero.
//!
//! Observed on tables created on-demand and never switched: DescribeTable
//! gave a `LastUpdateToPayPerRequestDateTime` equal to `CreationDateTime` in
//! `BillingModeSummary` and in `TableThroughputModeSummary` (eu-west-2 and
//! us-east-1, 9 October 2026, read off the wire), and so did UpdateTable's
//! answer to a request that changed nothing, in `BillingModeSummary`, read
//! through a client that drops the other summary (eu-west-2, 29 November
//! 2026).
//!
//! Not observed, and left as they were: whether the PROVISIONED summary
//! keeps the time of an earlier switch to on demand, and what
//! `TableThroughputModeSummary` says of a table switched to PROVISIONED. The
//! tests assert the PROVISIONED summary's mode and nothing else about it.
//! The other tests that go further than the observations say so.

use std::time::Duration;

use dynoxide::Database;
use dynoxide::storage_backend::ManualClock;
use serde_json::{Value, json};

const TABLE: &str = "Billed";

fn create_table(db: &Database, billing: Value) {
    let mut request = json!({
        "TableName": TABLE,
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}]
    });
    for (member, value) in billing.as_object().unwrap() {
        request[member] = value.clone();
    }
    db.create_table(serde_json::from_value(request).unwrap())
        .unwrap();
}

fn on_demand() -> Value {
    json!({"BillingMode": "PAY_PER_REQUEST"})
}

/// Send an UpdateTable carrying `change`, and answer with its description.
fn update(db: &Database, change: Value) -> Value {
    let mut request = json!({"TableName": TABLE});
    for (member, value) in change.as_object().unwrap() {
        request[member] = value.clone();
    }
    let response = db
        .update_table(serde_json::from_value(request).unwrap())
        .unwrap();
    serde_json::to_value(response).unwrap()["TableDescription"].clone()
}

fn to_provisioned(read: u64, write: u64) -> Value {
    json!({
        "BillingMode": "PROVISIONED",
        "ProvisionedThroughput": {"ReadCapacityUnits": read, "WriteCapacityUnits": write}
    })
}

fn described(db: &Database) -> Value {
    let response = db
        .describe_table(serde_json::from_value(json!({"TableName": TABLE})).unwrap())
        .unwrap();
    serde_json::to_value(response).unwrap()["Table"].clone()
}

#[test]
fn a_switch_each_way_is_described_with_its_billing_mode() {
    let clock = ManualClock::new(1_800_000_000);
    let db = Database::memory_with_clock(clock.arc()).unwrap();
    create_table(&db, on_demand());

    update(&db, to_provisioned(3, 3));
    let table = described(&db);
    assert_eq!(table["BillingModeSummary"]["BillingMode"], "PROVISIONED");
    assert_eq!(table["ProvisionedThroughput"]["ReadCapacityUnits"], 3);

    clock.tick(Duration::from_millis(60_250));
    update(&db, json!({"BillingMode": "PAY_PER_REQUEST"}));
    let table = described(&db);
    assert_eq!(
        table["BillingModeSummary"],
        json!({
            "BillingMode": "PAY_PER_REQUEST",
            "LastUpdateToPayPerRequestDateTime": 1_800_000_060.25
        })
    );
    assert_eq!(table["ProvisionedThroughput"]["ReadCapacityUnits"], 0);
    // The time of the switch, and no longer the time the table was created,
    // which the test's clock doesn't set.
    assert!(table["CreationDateTime"].is_f64(), "{table}");
    assert_ne!(
        table["BillingModeSummary"]["LastUpdateToPayPerRequestDateTime"],
        table["CreationDateTime"]
    );
}

/// The time in `TableThroughputModeSummary` after a switch back wasn't
/// observed. It is given the same time as `BillingModeSummary`, which is
/// what the two carried on every table that was observed with both.
#[test]
fn a_switch_back_to_on_demand_puts_its_time_in_both_summaries() {
    let clock = ManualClock::new(1_800_000_000);
    let db = Database::memory_with_clock(clock.arc()).unwrap();
    create_table(&db, on_demand());
    update(&db, to_provisioned(3, 3));

    clock.tick(Duration::from_secs(90));
    // UpdateTable's own answer carries it, as well as DescribeTable's.
    for table in [
        update(&db, json!({"BillingMode": "PAY_PER_REQUEST"})),
        described(&db),
    ] {
        assert_eq!(
            table["BillingModeSummary"]["LastUpdateToPayPerRequestDateTime"],
            1_800_000_090.0
        );
        assert_eq!(
            table["TableThroughputModeSummary"],
            json!({
                "TableThroughputMode": "PAY_PER_REQUEST",
                "LastUpdateToPayPerRequestDateTime": 1_800_000_090.0
            })
        );
    }
}

#[test]
fn a_table_created_on_demand_carries_its_creation_time_in_both_summaries() {
    let clock = ManualClock::new(1_800_000_000);
    let db = Database::memory_with_clock(clock.arc()).unwrap();
    create_table(&db, on_demand());

    // Later descriptions give the same time: it is the time the table was
    // created, which the test's clock doesn't set, and not the time of the
    // description.
    let created = described(&db)["CreationDateTime"].clone();
    assert!(created.is_f64(), "{created}");
    for _ in 0..2 {
        clock.tick(Duration::from_secs(3600));
        let table = described(&db);
        assert_eq!(table["TableStatus"], "ACTIVE");
        assert_eq!(table["CreationDateTime"], created);
        assert_eq!(
            table["BillingModeSummary"],
            json!({
                "BillingMode": "PAY_PER_REQUEST",
                "LastUpdateToPayPerRequestDateTime": created
            })
        );
        assert_eq!(
            table["TableThroughputModeSummary"],
            json!({
                "TableThroughputMode": "PAY_PER_REQUEST",
                "LastUpdateToPayPerRequestDateTime": created
            })
        );
    }

    // UpdateTable's answer to a request that changes nothing carries it too.
    let answer = update(&db, json!({"DeletionProtectionEnabled": false}));
    assert_eq!(answer["TableStatus"], "ACTIVE");
    assert_eq!(
        answer["BillingModeSummary"]["LastUpdateToPayPerRequestDateTime"],
        answer["CreationDateTime"]
    );
}

/// CreateTable's own answer describes the table as CREATING, and carries the
/// mode without the time, as it did before.
#[test]
fn create_tables_own_answer_has_no_time() {
    let db = Database::memory().unwrap();
    let response = db
        .create_table(
            serde_json::from_value(json!({
                "TableName": TABLE,
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "BillingMode": "PAY_PER_REQUEST"
            }))
            .unwrap(),
        )
        .unwrap();
    let table = serde_json::to_value(response).unwrap()["TableDescription"].clone();
    assert_eq!(table["TableStatus"], "CREATING");
    assert_eq!(
        table["BillingModeSummary"],
        json!({"BillingMode": "PAY_PER_REQUEST"})
    );
    assert_eq!(
        table["TableThroughputModeSummary"],
        json!({"TableThroughputMode": "PAY_PER_REQUEST"})
    );
}

/// A table with no stored record of a switch reports its creation time. That
/// is every table a release before the record wrote, and the same holds for
/// one whose record has been removed from the file.
#[test]
fn a_table_with_no_stored_record_reports_its_creation_time() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("billed.db");
    let db = Database::new(path.to_str().unwrap()).unwrap();
    create_table(&db, to_provisioned(3, 3));
    update(&db, json!({"BillingMode": "PAY_PER_REQUEST"}));
    drop(db);

    let removed = rusqlite::Connection::open(&path)
        .unwrap()
        .execute("DELETE FROM _config WHERE key LIKE 'setting_changes:%'", [])
        .unwrap();
    assert_eq!(removed, 1);

    let db = Database::new(path.to_str().unwrap()).unwrap();
    let table = described(&db);
    assert!(table["CreationDateTime"].is_f64(), "{table}");
    for summary in ["BillingModeSummary", "TableThroughputModeSummary"] {
        assert_eq!(
            table[summary]["LastUpdateToPayPerRequestDateTime"], table["CreationDateTime"],
            "{summary}"
        );
    }
}

#[test]
fn a_switch_to_provisioned_answers_updating_and_keeps_its_throughput() {
    let db = Database::memory().unwrap();
    create_table(&db, on_demand());
    assert_eq!(
        described(&db)["BillingModeSummary"]["BillingMode"],
        "PAY_PER_REQUEST"
    );

    let answer = update(&db, to_provisioned(3, 4));
    assert_eq!(answer["TableStatus"], "UPDATING");

    let table = described(&db);
    assert_eq!(table["TableStatus"], "ACTIVE");
    assert_eq!(table["BillingModeSummary"]["BillingMode"], "PROVISIONED");
    assert_eq!(table["ProvisionedThroughput"]["ReadCapacityUnits"], 3);
    assert_eq!(table["ProvisionedThroughput"]["WriteCapacityUnits"], 4);
}

/// Not observed: a table that has been provisioned since it was created is
/// described as it always was, with no summary.
#[test]
fn a_provisioned_table_that_has_not_been_switched_has_no_summary() {
    let db = Database::memory().unwrap();
    create_table(
        &db,
        json!({
            "BillingMode": "PROVISIONED",
            "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}
        }),
    );
    assert_eq!(described(&db)["BillingModeSummary"], Value::Null);

    // Changing the throughput of a provisioned table is no switch.
    update(
        &db,
        json!({"ProvisionedThroughput": {"ReadCapacityUnits": 6, "WriteCapacityUnits": 6}}),
    );
    assert_eq!(described(&db)["BillingModeSummary"], Value::Null);
}

/// DynamoDB accepts PAY_PER_REQUEST for a table that is already on-demand and
/// still reports that mode. Whether it stamps a new time then wasn't
/// observed, and none is stamped here, because nothing was switched: the
/// time stays the table's creation time.
#[test]
fn a_request_for_the_mode_the_table_is_in_is_not_a_switch() {
    let clock = ManualClock::new(1_800_000_000);
    let db = Database::memory_with_clock(clock.arc()).unwrap();
    create_table(&db, on_demand());

    clock.tick(Duration::from_secs(600));
    update(&db, json!({"BillingMode": "PAY_PER_REQUEST"}));
    let table = described(&db);
    assert!(table["CreationDateTime"].is_f64(), "{table}");
    assert_eq!(
        table["BillingModeSummary"],
        json!({
            "BillingMode": "PAY_PER_REQUEST",
            "LastUpdateToPayPerRequestDateTime": table["CreationDateTime"]
        })
    );
}

/// The switch is stored with the database, so closing it doesn't lose it.
#[test]
fn the_summary_is_the_same_when_the_database_is_opened_again() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("billed.db");
    let path = path.to_str().unwrap();

    let db = Database::new(path).unwrap();
    create_table(&db, on_demand());
    update(&db, to_provisioned(3, 3));
    let provisioned = described(&db)["BillingModeSummary"].clone();
    assert_eq!(provisioned["BillingMode"], "PROVISIONED");
    drop(db);

    let db = Database::new(path).unwrap();
    assert_eq!(described(&db)["BillingModeSummary"], provisioned);
    update(&db, json!({"BillingMode": "PAY_PER_REQUEST"}));
    let on_demand = described(&db)["BillingModeSummary"].clone();
    assert!(
        on_demand["LastUpdateToPayPerRequestDateTime"].is_f64(),
        "{on_demand}"
    );
    drop(db);

    let db = Database::new(path).unwrap();
    assert_eq!(described(&db)["BillingModeSummary"], on_demand);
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

    /// The body of the answer to a request that is expected to succeed.
    async fn send(url: &str, operation: &str, body: Value) -> Value {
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
        let answer: Value = response.json().await.unwrap();
        assert_eq!(status, 200, "{operation}: {answer}");
        answer
    }

    #[tokio::test]
    async fn a_client_reads_the_summary_after_each_switch() {
        let url = start_server().await;
        send(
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
        let describe = json!({"TableName": TABLE});

        // Before any switch the time is the table's creation time, in both
        // summaries.
        let table = send(&url, "DescribeTable", describe.clone()).await["Table"].clone();
        assert!(table["CreationDateTime"].is_f64(), "{table}");
        for summary in ["BillingModeSummary", "TableThroughputModeSummary"] {
            assert_eq!(
                table[summary]["LastUpdateToPayPerRequestDateTime"], table["CreationDateTime"],
                "{summary}"
            );
        }

        let mut switch = to_provisioned(3, 4);
        switch["TableName"] = json!(TABLE);
        let answer = send(&url, "UpdateTable", switch).await;
        assert_eq!(answer["TableDescription"]["TableStatus"], "UPDATING");
        let table = send(&url, "DescribeTable", describe.clone()).await["Table"].clone();
        assert_eq!(table["BillingModeSummary"]["BillingMode"], "PROVISIONED");
        assert_eq!(table["ProvisionedThroughput"]["WriteCapacityUnits"], 4);

        send(
            &url,
            "UpdateTable",
            json!({"TableName": TABLE, "BillingMode": "PAY_PER_REQUEST"}),
        )
        .await;
        let table = send(&url, "DescribeTable", describe).await["Table"].clone();
        let summary = &table["BillingModeSummary"];
        assert_eq!(summary["BillingMode"], "PAY_PER_REQUEST");
        assert!(
            summary["LastUpdateToPayPerRequestDateTime"].is_f64(),
            "{summary}"
        );
        assert_eq!(table["ProvisionedThroughput"]["ReadCapacityUnits"], 0);
    }
}
