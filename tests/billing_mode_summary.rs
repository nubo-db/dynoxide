//! `BillingModeSummary` in a table's description after UpdateTable switches
//! its billing mode.
//!
//! Observed in eu-west-2 on 29 November 2026 on a table created on-demand and
//! keyed on `pk`: after a switch to PROVISIONED the description carried a
//! `BillingModeSummary` of PROVISIONED beside the new throughput, and after
//! the switch back it carried PAY_PER_REQUEST, a
//! `LastUpdateToPayPerRequestDateTime` and a throughput of zero. The tests
//! that go further than that say so.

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
    assert_eq!(
        table["BillingModeSummary"],
        json!({"BillingMode": "PROVISIONED"})
    );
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

/// Not observed here: a table that has never been switched is described as it
/// always was, with no time on an on-demand table and no summary on a
/// provisioned one.
#[test]
fn a_table_that_has_not_been_switched_is_described_as_before() {
    let db = Database::memory().unwrap();
    create_table(&db, on_demand());
    assert_eq!(
        described(&db)["BillingModeSummary"],
        json!({"BillingMode": "PAY_PER_REQUEST"})
    );
    db.delete_table(serde_json::from_value(json!({"TableName": TABLE})).unwrap())
        .unwrap();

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
/// still reports that mode. Whether it stamps a time then wasn't observed, and
/// none is stamped here, because nothing was switched.
#[test]
fn a_request_for_the_mode_the_table_is_in_is_not_a_switch() {
    let db = Database::memory().unwrap();
    create_table(&db, on_demand());

    update(&db, json!({"BillingMode": "PAY_PER_REQUEST"}));
    assert_eq!(
        described(&db)["BillingModeSummary"],
        json!({"BillingMode": "PAY_PER_REQUEST"})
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
    assert_eq!(provisioned, json!({"BillingMode": "PROVISIONED"}));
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

        let mut switch = to_provisioned(3, 4);
        switch["TableName"] = json!(TABLE);
        let answer = send(&url, "UpdateTable", switch).await;
        assert_eq!(answer["TableDescription"]["TableStatus"], "UPDATING");
        let table = send(&url, "DescribeTable", describe.clone()).await["Table"].clone();
        assert_eq!(
            table["BillingModeSummary"],
            json!({"BillingMode": "PROVISIONED"})
        );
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
