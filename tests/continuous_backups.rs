//! DescribeContinuousBackups, UpdateContinuousBackups and
//! RestoreTableToPointInTime over HTTP.
//!
//! The statuses, the window, the errors, their order and their wording follow
//! the conformance suite's continuous backups file, which was run on
//! DynamoDB. The recovery period's range and default, and the restore
//! overrides, follow DynamoDB's API reference and say so where they are
//! tested.

#![cfg(feature = "http-server")]

use std::time::Duration;

use dynoxide::Database;
use dynoxide::storage_backend::ManualClock;
use serde_json::{Value, json};

/// A time well after the epoch, a whole second.
const START: u64 = 1_700_000_000;

async fn start(db: Database) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(dynoxide::server::serve_on(listener, db));
    tokio::time::sleep(Duration::from_millis(50)).await;
    url
}

/// A server on an in-memory database whose clock the test moves.
async fn start_at(secs: u64) -> (String, ManualClock) {
    let clock = ManualClock::new(secs);
    let url = start(Database::memory_with_clock(clock.arc()).unwrap()).await;
    (url, clock)
}

async fn call(url: &str, operation: &str, body: Value) -> (u16, Value) {
    let response = reqwest::Client::new()
        .post(url)
        .header("x-amz-target", format!("DynamoDB_20120810.{operation}"))
        .header("content-type", "application/x-amz-json-1.0")
        .header(
            "authorization",
            "AWS4-HMAC-SHA256 Credential=fakekey/20260101/us-east-1/dynamodb/aws4_request, \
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

async fn ok(url: &str, operation: &str, body: Value) -> Value {
    let (status, answer) = call(url, operation, body).await;
    assert_eq!(status, 200, "{operation}: {answer}");
    answer
}

async fn refused(url: &str, operation: &str, body: Value, error: &str, message: &str) {
    let (status, answer) = call(url, operation, body).await;
    assert_eq!(status, 400, "{operation}: {answer}");
    assert!(
        answer["__type"].as_str().unwrap().ends_with(error),
        "{operation}: {answer}"
    );
    assert_eq!(answer["message"], message, "{operation}");
}

async fn hash_table(url: &str, name: &str) {
    ok(
        url,
        "CreateTable",
        json!({
            "TableName": name,
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST"
        }),
    )
    .await;
}

async fn put(url: &str, table: &str, pk: &str, data: &str) {
    ok(
        url,
        "PutItem",
        json!({"TableName": table, "Item": {"pk": {"S": pk}, "data": {"S": data}}}),
    )
    .await;
}

async fn enable(url: &str, table: &str) -> Value {
    ok(
        url,
        "UpdateContinuousBackups",
        json!({
            "TableName": table,
            "PointInTimeRecoverySpecification": {"PointInTimeRecoveryEnabled": true}
        }),
    )
    .await
}

async fn pitr(url: &str, table: &str) -> Value {
    ok(
        url,
        "DescribeContinuousBackups",
        json!({"TableName": table}),
    )
    .await["ContinuousBackupsDescription"]["PointInTimeRecoveryDescription"]
        .clone()
}

async fn scan(url: &str, table: &str) -> Value {
    let mut items = ok(url, "Scan", json!({"TableName": table})).await["Items"]
        .as_array()
        .unwrap()
        .clone();
    items.sort_by_key(|item| item["pk"]["S"].as_str().unwrap().to_string());
    Value::Array(items)
}

fn restore_at(source: &str, target: &str, at: f64) -> Value {
    json!({"SourceTableName": source, "TargetTableName": target, "RestoreDateTime": at})
}

#[tokio::test]
async fn recovery_is_off_on_a_new_table_and_on_with_a_35_day_window_once_enabled() {
    let (url, clock) = start_at(START).await;
    hash_table(&url, "cb_table").await;
    let described = ok(
        &url,
        "DescribeContinuousBackups",
        json!({"TableName": "cb_table"}),
    )
    .await;
    assert_eq!(
        described,
        json!({"ContinuousBackupsDescription": {
            "ContinuousBackupsStatus": "ENABLED",
            "PointInTimeRecoveryDescription": {"PointInTimeRecoveryStatus": "DISABLED"}
        }})
    );

    // Turned on part of the way through a second: the window opens on it.
    clock.tick(Duration::from_millis(250));
    let updated = enable(&url, "cb_table").await;
    let on = json!({
        "PointInTimeRecoveryStatus": "ENABLED",
        "RecoveryPeriodInDays": 35,
        "EarliestRestorableDateTime": START as f64,
        "LatestRestorableDateTime": START as f64
    });
    assert_eq!(
        updated["ContinuousBackupsDescription"],
        json!({"ContinuousBackupsStatus": "ENABLED", "PointInTimeRecoveryDescription": on})
    );
    assert_eq!(pitr(&url, "cb_table").await, on);

    // Enabling what is enabled is accepted and keeps the window.
    clock.tick(Duration::from_secs(2));
    assert_eq!(
        enable(&url, "cb_table").await["ContinuousBackupsDescription"]["PointInTimeRecoveryDescription"],
        on
    );

    // The latest restorable time stays on the enabling second for five
    // minutes, then follows five minutes behind the clock.
    clock.tick(Duration::from_secs(300));
    let later = pitr(&url, "cb_table").await;
    assert_eq!(later["EarliestRestorableDateTime"], START as f64);
    assert_eq!(later["LatestRestorableDateTime"], START as f64 + 2.25);

    // Turning it off answers DISABLED, and on again opens a new window.
    let off = ok(
        &url,
        "UpdateContinuousBackups",
        json!({
            "TableName": "cb_table",
            "PointInTimeRecoverySpecification": {"PointInTimeRecoveryEnabled": false}
        }),
    )
    .await;
    assert_eq!(
        off["ContinuousBackupsDescription"]["PointInTimeRecoveryDescription"],
        json!({"PointInTimeRecoveryStatus": "DISABLED"})
    );
    let again =
        enable(&url, "cb_table").await["ContinuousBackupsDescription"]["PointInTimeRecoveryDescription"]
            .clone();
    assert_eq!(again["EarliestRestorableDateTime"], (START + 302) as f64);

    // A table deleted takes its setting with it.
    ok(&url, "DeleteTable", json!({"TableName": "cb_table"})).await;
    hash_table(&url, "cb_table").await;
    assert_eq!(
        pitr(&url, "cb_table").await,
        json!({"PointInTimeRecoveryStatus": "DISABLED"})
    );
}

#[tokio::test]
async fn a_table_that_does_not_exist_is_not_found_by_all_three() {
    let (url, _clock) = start_at(START).await;
    refused(
        &url,
        "DescribeContinuousBackups",
        json!({"TableName": "absent"}),
        "TableNotFoundException",
        "Table not found: absent",
    )
    .await;
    refused(
        &url,
        "UpdateContinuousBackups",
        json!({
            "TableName": "absent",
            "PointInTimeRecoverySpecification": {"PointInTimeRecoveryEnabled": true}
        }),
        "TableNotFoundException",
        "Table not found: absent",
    )
    .await;
    refused(
        &url,
        "RestoreTableToPointInTime",
        json!({"SourceTableName": "absent", "TargetTableName": "refused", "UseLatestRestorableTime": true}),
        "TableNotFoundException",
        "Table not found: absent",
    )
    .await;
}

#[tokio::test]
async fn a_restore_is_refused_in_the_order_dynamodb_checks() {
    let (url, clock) = start_at(START).await;
    hash_table(&url, "plain").await;
    hash_table(&url, "src").await;
    enable(&url, "src").await;
    clock.tick(Duration::from_secs(60));

    // The times are checked first, even for a source without recovery.
    refused(
        &url,
        "RestoreTableToPointInTime",
        json!({"SourceTableName": "plain", "TargetTableName": "refused"}),
        "ValidationException",
        "Invalid Request: Either one of RestoreDateTime or UseLatestRestorableTime must be specified, but not both",
    )
    .await;
    refused(
        &url,
        "RestoreTableToPointInTime",
        json!({"SourceTableName": "src", "TargetTableName": "refused",
            "RestoreDateTime": START as f64, "UseLatestRestorableTime": true}),
        "ValidationException",
        "Invalid Request: Both RestoreDateTime and UseLatestRestorableTime cannot be set for \
         point-in-time restore request. Please specify either RestoreDateTime time or \
         UseLatestRestorableTime",
    )
    .await;
    refused(
        &url,
        "RestoreTableToPointInTime",
        json!({"SourceTableName": "plain", "TargetTableName": "refused", "UseLatestRestorableTime": true}),
        "PointInTimeRecoveryUnavailableException",
        "Point in time recovery is not enabled for table 'plain'",
    )
    .await;

    // A time outside the window, before the target's name: before it, half a
    // second before it, and after now.
    let window = |requested: &str| {
        format!(
            "RestoreDateTime '{requested}' must be within EarliestRestorableDateTime \
             '2023-11-14T22:13:20Z' and LatestRestorableDateTime '2023-11-14T22:13:20Z' \
             for table 'src'"
        )
    };
    for (at, quoted) in [
        (946_684_800.0, "2000-01-01T00:00:00Z"),
        (START as f64 - 0.5, "2023-11-14T22:13:19.500Z"),
        (START as f64 - 1.0, "2023-11-14T22:13:19Z"),
        ((START + 120) as f64, "2023-11-14T22:15:20Z"),
        (4_102_444_800.0, "2100-01-01T00:00:00Z"),
    ] {
        refused(
            &url,
            "RestoreTableToPointInTime",
            restore_at("src", "src", at),
            "InvalidRestoreTimeException",
            &window(quoted),
        )
        .await;
    }

    // Inside the window, the target's name: the earliest time, a time
    // seconds old, and the latest.
    for body in [
        restore_at("src", "src", START as f64),
        restore_at("src", "plain", (START + 59) as f64),
        json!({"SourceTableName": "src", "TargetTableName": "src", "UseLatestRestorableTime": true}),
    ] {
        let target = body["TargetTableName"].as_str().unwrap().to_string();
        refused(
            &url,
            "RestoreTableToPointInTime",
            body,
            "TableAlreadyExistsException",
            &format!("Table already exists: {target}"),
        )
        .await;
    }
    // Nothing refused made a table.
    let tables = ok(&url, "ListTables", json!({})).await;
    assert_eq!(tables["TableNames"], json!(["plain", "src"]));
}

/// The source is written before recovery is turned on and not after, as
/// the suite's restore does; a restore to the latest restorable time then
/// holds every item.
#[tokio::test]
async fn a_restore_to_the_latest_time_makes_a_table_with_the_items_and_recovery_off() {
    let (url, clock) = start_at(START).await;
    hash_table(&url, "pitr_src").await;
    let source_arn =
        ok(&url, "DescribeTable", json!({"TableName": "pitr_src"})).await["Table"]["TableArn"]
            .clone();
    for k in ["a", "b", "c"] {
        put(
            &url,
            "pitr_src",
            &format!("item-{k}"),
            &format!("value-{k}"),
        )
        .await;
    }
    clock.tick(Duration::from_secs(5));
    enable(&url, "pitr_src").await;
    clock.tick(Duration::from_millis(1200));

    let accepted = ok(
        &url,
        "RestoreTableToPointInTime",
        json!({"SourceTableName": "pitr_src", "TargetTableName": "pitr_restored", "UseLatestRestorableTime": true}),
    )
    .await["TableDescription"]
        .clone();
    assert_eq!(accepted["TableName"], "pitr_restored");
    assert_eq!(accepted["TableStatus"], "CREATING");
    assert_eq!(
        accepted["RestoreSummary"],
        json!({
            "SourceTableArn": source_arn,
            "RestoreDateTime": (START + 5) as f64,
            "RestoreInProgress": true
        })
    );

    let table =
        ok(&url, "DescribeTable", json!({"TableName": "pitr_restored"})).await["Table"].clone();
    assert_eq!(table["TableStatus"], "ACTIVE");
    assert_eq!(
        table["KeySchema"],
        json!([{"AttributeName": "pk", "KeyType": "HASH"}])
    );
    assert_eq!(
        table["AttributeDefinitions"],
        json!([{"AttributeName": "pk", "AttributeType": "S"}])
    );
    assert_eq!(
        table["BillingModeSummary"]["BillingMode"],
        "PAY_PER_REQUEST"
    );
    assert_eq!(table["RestoreSummary"]["RestoreInProgress"], false);
    assert_eq!(table["RestoreSummary"]["SourceTableArn"], source_arn);
    assert_eq!(
        scan(&url, "pitr_restored").await,
        scan(&url, "pitr_src").await
    );
    assert_eq!(
        scan(&url, "pitr_restored").await.as_array().unwrap().len(),
        3
    );
    assert_eq!(
        pitr(&url, "pitr_restored").await,
        json!({"PointInTimeRecoveryStatus": "DISABLED"})
    );
}

/// The suite's restore to a past time: three rounds of writes, a restore to
/// the earliest restorable time and one to a time between the second and
/// third rounds, each holding the items as they were then. The second is
/// accepted at once, though the time is later than the latest restorable
/// time reported.
#[tokio::test]
async fn a_restore_to_a_past_time_holds_the_items_as_they_were_then() {
    let (url, clock) = start_at(START).await;
    hash_table(&url, "pitr_past_src").await;
    for k in ["a", "b", "c"] {
        put(&url, "pitr_past_src", &format!("item-{k}"), "first").await;
    }
    clock.tick(Duration::from_secs(5));
    let enabled = enable(&url, "pitr_past_src").await;
    let earliest = enabled["ContinuousBackupsDescription"]["PointInTimeRecoveryDescription"]
        ["EarliestRestorableDateTime"]
        .as_f64()
        .unwrap();
    let when_enabled = scan(&url, "pitr_past_src").await;

    clock.tick(Duration::from_secs(5));
    put(&url, "pitr_past_src", "item-d", "second").await;
    put(&url, "pitr_past_src", "item-a", "second").await;
    ok(
        &url,
        "DeleteItem",
        json!({"TableName": "pitr_past_src", "Key": {"pk": {"S": "item-b"}}}),
    )
    .await;
    clock.tick(Duration::from_secs(5));
    let noted = (START + 15) as f64;
    let at_noted = scan(&url, "pitr_past_src").await;
    clock.tick(Duration::from_secs(5));
    put(&url, "pitr_past_src", "item-e", "third").await;
    put(&url, "pitr_past_src", "item-c", "third").await;
    ok(
        &url,
        "DeleteItem",
        json!({"TableName": "pitr_past_src", "Key": {"pk": {"S": "item-d"}}}),
    )
    .await;

    assert!(
        noted
            > pitr(&url, "pitr_past_src").await["LatestRestorableDateTime"]
                .as_f64()
                .unwrap()
    );
    for (target, at, expected) in [
        ("pitr_past_noted", noted, &at_noted),
        ("pitr_past_earliest", earliest, &when_enabled),
    ] {
        let accepted = ok(
            &url,
            "RestoreTableToPointInTime",
            restore_at("pitr_past_src", target, at),
        )
        .await;
        assert_eq!(
            accepted["TableDescription"]["RestoreSummary"]["RestoreDateTime"],
            at
        );
        assert_eq!(&scan(&url, target).await, expected, "{target}");
    }
    assert_eq!(
        at_noted,
        json!([
            {"pk": {"S": "item-a"}, "data": {"S": "second"}},
            {"pk": {"S": "item-c"}, "data": {"S": "first"}},
            {"pk": {"S": "item-d"}, "data": {"S": "second"}}
        ])
    );
}

#[tokio::test]
async fn with_strict_timing_a_restored_table_is_held_as_being_created() {
    let clock = ManualClock::new(START);
    let url = start(
        Database::memory_with_clock(clock.arc())
            .unwrap()
            .with_strict_timing(true),
    )
    .await;
    hash_table(&url, "src").await;
    // A table still being created is not found.
    refused(
        &url,
        "UpdateContinuousBackups",
        json!({
            "TableName": "src",
            "PointInTimeRecoverySpecification": {"PointInTimeRecoveryEnabled": true}
        }),
        "TableNotFoundException",
        "Table not found: src",
    )
    .await;
    ok(&url, "DescribeTable", json!({"TableName": "src"})).await;
    ok(&url, "DescribeTable", json!({"TableName": "src"})).await;
    enable(&url, "src").await;
    let latest = json!({"SourceTableName": "src", "TargetTableName": "copy", "UseLatestRestorableTime": true});
    ok(&url, "RestoreTableToPointInTime", latest.clone()).await;
    refused(
        &url,
        "RestoreTableToPointInTime",
        latest.clone(),
        "TableInUseException",
        "Table is in the process of being created: copy",
    )
    .await;
    let first = ok(&url, "DescribeTable", json!({"TableName": "copy"})).await["Table"].clone();
    assert_eq!(first["TableStatus"], "CREATING");
    assert_eq!(first["RestoreSummary"]["RestoreInProgress"], true);
    // A restore from a backup to its name is refused in that operation's
    // words, naming the backup asked for.
    let backup = ok(
        &url,
        "CreateBackup",
        json!({"TableName": "src", "BackupName": "nightly"}),
    )
    .await["BackupDetails"]["BackupArn"]
        .as_str()
        .unwrap()
        .to_string();
    refused(
        &url,
        "RestoreTableFromBackup",
        json!({"TargetTableName": "copy", "BackupArn": backup}),
        "TableInUseException",
        &format!("Table: copy is already being restored from backup: {backup}"),
    )
    .await;
    let second = ok(&url, "DescribeTable", json!({"TableName": "copy"})).await["Table"].clone();
    assert_eq!(second["TableStatus"], "ACTIVE");
    refused(
        &url,
        "RestoreTableToPointInTime",
        latest,
        "TableAlreadyExistsException",
        "Table already exists: copy",
    )
    .await;

    // A name a table being deleted still holds is refused as CreateTable
    // refuses it.
    hash_table(&url, "gone").await;
    ok(&url, "DescribeTable", json!({"TableName": "gone"})).await;
    ok(&url, "DescribeTable", json!({"TableName": "gone"})).await;
    ok(&url, "DeleteTable", json!({"TableName": "gone"})).await;
    refused(
        &url,
        "RestoreTableToPointInTime",
        json!({"SourceTableName": "src", "TargetTableName": "gone", "UseLatestRestorableTime": true}),
        "TableAlreadyExistsException",
        "Table already exists: gone",
    )
    .await;
}

/// A client that only resends a point-in-time restore refused because the
/// table it names is still being restored gets through in the end, with no
/// DescribeTable: each refusal counts as a request about that table. The
/// seven before the last are refused, and the last finds the table there.
#[tokio::test]
async fn with_strict_timing_a_resent_restore_to_a_name_being_restored_finds_the_table_in_the_end() {
    let clock = ManualClock::new(START);
    let url = start(
        Database::memory_with_clock(clock.arc())
            .unwrap()
            .with_strict_timing(true),
    )
    .await;
    hash_table(&url, "src").await;
    ok(&url, "DescribeTable", json!({"TableName": "src"})).await;
    ok(&url, "DescribeTable", json!({"TableName": "src"})).await;
    enable(&url, "src").await;
    let latest = json!({"SourceTableName": "src", "TargetTableName": "copy", "UseLatestRestorableTime": true});
    ok(&url, "RestoreTableToPointInTime", latest.clone()).await;
    for _ in 1..8 {
        refused(
            &url,
            "RestoreTableToPointInTime",
            latest.clone(),
            "TableInUseException",
            "Table is in the process of being created: copy",
        )
        .await;
    }
    refused(
        &url,
        "RestoreTableToPointInTime",
        latest,
        "TableAlreadyExistsException",
        "Table already exists: copy",
    )
    .await;
    let table = ok(&url, "DescribeTable", json!({"TableName": "copy"})).await["Table"].clone();
    assert_eq!(table["TableStatus"], "ACTIVE");
}

/// Without strict timing the restore has finished when it answers, so a
/// second restore to its name finds the table there.
#[tokio::test]
async fn without_strict_timing_a_second_restore_finds_the_table_there() {
    let (url, _clock) = start_at(START).await;
    hash_table(&url, "src").await;
    enable(&url, "src").await;
    let latest = json!({"SourceTableName": "src", "TargetTableName": "copy", "UseLatestRestorableTime": true});
    ok(&url, "RestoreTableToPointInTime", latest.clone()).await;
    refused(
        &url,
        "RestoreTableToPointInTime",
        latest,
        "TableAlreadyExistsException",
        "Table already exists: copy",
    )
    .await;
}

/// Following DynamoDB's API reference: the period is 1 to 35 days and the
/// specification is required. The wording is the API's usual for each.
#[tokio::test]
async fn an_update_is_checked_as_the_api_reference_describes() {
    let (url, _clock) = start_at(START).await;
    hash_table(&url, "cb_table").await;
    refused(
        &url,
        "UpdateContinuousBackups",
        json!({"TableName": "cb_table"}),
        "ValidationException",
        "The parameter 'PointInTimeRecoverySpecification' is required but was not present in the request",
    )
    .await;
    for (days, bound) in [
        (0, "greater than or equal to 1"),
        (36, "less than or equal to 35"),
    ] {
        refused(
            &url,
            "UpdateContinuousBackups",
            json!({
                "TableName": "cb_table",
                "PointInTimeRecoverySpecification": {
                    "PointInTimeRecoveryEnabled": true, "RecoveryPeriodInDays": days
                }
            }),
            "ValidationException",
            &format!(
                "1 validation error detected: Value '{days}' at \
                 'pointInTimeRecoverySpecification.recoveryPeriodInDays' failed to satisfy \
                 constraint: Member must have value {bound}"
            ),
        )
        .await;
    }
    let seven = ok(
        &url,
        "UpdateContinuousBackups",
        json!({
            "TableName": "cb_table",
            "PointInTimeRecoverySpecification": {
                "PointInTimeRecoveryEnabled": true, "RecoveryPeriodInDays": 7
            }
        }),
    )
    .await;
    assert_eq!(
        seven["ContinuousBackupsDescription"]["PointInTimeRecoveryDescription"]["RecoveryPeriodInDays"],
        7
    );
    // A table named by its ARN.
    let arn =
        ok(&url, "DescribeTable", json!({"TableName": "cb_table"})).await["Table"]["TableArn"]
            .clone();
    assert_eq!(
        ok(&url, "DescribeContinuousBackups", json!({"TableName": arn})).await["ContinuousBackupsDescription"]
            ["PointInTimeRecoveryDescription"]["RecoveryPeriodInDays"],
        7
    );
    ok(
        &url,
        "RestoreTableToPointInTime",
        json!({"SourceTableArn": arn, "TargetTableName": "by_arn", "UseLatestRestorableTime": true}),
    )
    .await;
}

/// How many partitions the indexed source's items are spread over.
const PARTITIONS: usize = 17;

/// A provisioned source with a global and a local index, whose rows share
/// index keys and fill several Scan segments, written in `round`.
async fn write_indexed(url: &str, round: usize) {
    for n in (0..40).rev() {
        let pk = format!("p{}", n % PARTITIONS);
        let sk = format!("s{:02}", (n * 13) % 40);
        let mut item = json!({
            "pk": {"S": pk},
            "sk": {"S": sk},
            "l": {"S": "tie"},
            "round": {"N": round.to_string()}
        });
        if !(n + round).is_multiple_of(5) {
            item["g"] = json!({"S": if (n + round).is_multiple_of(2) { "even" } else { "odd" }});
        }
        if (n + round).is_multiple_of(7) {
            ok(
                url,
                "DeleteItem",
                json!({"TableName": "indexed", "Key": {"pk": item["pk"], "sk": item["sk"]}}),
            )
            .await;
        } else {
            ok(
                url,
                "PutItem",
                json!({"TableName": "indexed", "Item": item}),
            )
            .await;
        }
    }
}

/// Every read whose order a restore has to keep, each as the items it
/// returns, in order.
async fn reads(url: &str, table: &str) -> Vec<(String, Value)> {
    let mut reads = vec![(
        "scan".to_string(),
        ok(url, "Scan", json!({"TableName": table})).await["Items"].clone(),
    )];
    for segment in 0..3 {
        reads.push((
            format!("segment {segment}"),
            ok(
                url,
                "Scan",
                json!({"TableName": table, "Segment": segment, "TotalSegments": 3}),
            )
            .await["Items"]
                .clone(),
        ));
    }
    for g in ["even", "odd"] {
        for forward in [true, false] {
            reads.push((
                format!("by_g {g} {forward}"),
                ok(
                    url,
                    "Query",
                    json!({
                        "TableName": table,
                        "IndexName": "by_g",
                        "KeyConditionExpression": "g = :g",
                        "ExpressionAttributeValues": {":g": {"S": g}},
                        "ScanIndexForward": forward
                    }),
                )
                .await["Items"]
                    .clone(),
            ));
        }
    }
    reads.push((
        "by_g scan".to_string(),
        ok(
            url,
            "Scan",
            json!({"TableName": table, "IndexName": "by_g"}),
        )
        .await["Items"]
            .clone(),
    ));
    for p in 0..PARTITIONS {
        for forward in [true, false] {
            reads.push((
                format!("by_l p{p} {forward}"),
                ok(
                    url,
                    "Query",
                    json!({
                        "TableName": table,
                        "IndexName": "by_l",
                        "KeyConditionExpression": "pk = :p AND l = :l",
                        "ExpressionAttributeValues": {":p": {"S": format!("p{p}")}, ":l": {"S": "tie"}},
                        "ScanIndexForward": forward
                    }),
                )
                .await["Items"]
                    .clone(),
            ));
        }
    }
    reads
}

/// A table restored to a past time reads as its source read at that time:
/// every Scan, parallel Scan segment and index Query returns the same items
/// in the same order.
#[tokio::test]
async fn a_table_restored_to_a_past_time_reads_in_the_order_its_source_did_then() {
    let (url, clock) = start_at(START).await;
    ok(
        &url,
        "CreateTable",
        json!({
            "TableName": "indexed",
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"},
                {"AttributeName": "g", "AttributeType": "S"},
                {"AttributeName": "l", "AttributeType": "S"}
            ],
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"}
            ],
            "GlobalSecondaryIndexes": [{
                "IndexName": "by_g",
                "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"},
                "ProvisionedThroughput": {"ReadCapacityUnits": 3, "WriteCapacityUnits": 4}
            }],
            "LocalSecondaryIndexes": [{
                "IndexName": "by_l",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "l", "KeyType": "RANGE"}
                ],
                "Projection": {"ProjectionType": "KEYS_ONLY"}
            }],
            "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 6}
        }),
    )
    .await;
    write_indexed(&url, 0).await;
    enable(&url, "indexed").await;
    let mut noted = Vec::new();
    for round in 1..4 {
        clock.tick(Duration::from_secs(1));
        write_indexed(&url, round).await;
        noted.push(((START + round as u64) as f64, reads(&url, "indexed").await));
    }
    clock.tick(Duration::from_secs(1));
    write_indexed(&url, 4).await;

    for (n, (at, then)) in noted.iter().enumerate() {
        let target = format!("copy_{n}");
        ok(
            &url,
            "RestoreTableToPointInTime",
            restore_at("indexed", &target, *at),
        )
        .await;
        let copy = reads(&url, &target).await;
        assert_eq!(then.len(), copy.len());
        let mut segments = 0;
        for ((read, source), (_, restored)) in then.iter().zip(&copy) {
            assert!(
                !source.as_array().unwrap().is_empty(),
                "{read} returned nothing"
            );
            assert_eq!(source, restored, "restore {n}, {read}");
            if read.starts_with("segment") {
                segments += 1;
            }
        }
        assert_eq!(segments, 3);
        let table = ok(&url, "DescribeTable", json!({"TableName": target})).await["Table"].clone();
        assert_eq!(table["ProvisionedThroughput"]["ReadCapacityUnits"], 5);
        assert_eq!(table["GlobalSecondaryIndexes"][0]["IndexStatus"], "ACTIVE");
    }
}

/// A point-in-time restore reads its index overrides as a restore from a
/// backup does: a global secondary index named as in the source with another
/// key schema is built on that key schema, and one with another projection
/// is refused. The rule was captured for RestoreTableFromBackup on DynamoDB
/// in eu-west-2 and us-west-2 on 3 December 2026; that a point-in-time
/// restore follows it is inference.
#[tokio::test]
async fn a_point_in_time_restore_takes_an_index_override_key_schema_and_not_another_projection() {
    let (url, _clock) = start_at(START).await;
    ok(
        &url,
        "CreateTable",
        json!({
            "TableName": "source",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "data", "AttributeType": "S"}
            ],
            "BillingMode": "PAY_PER_REQUEST",
            "GlobalSecondaryIndexes": [{
                "IndexName": "by_data",
                "KeySchema": [{"AttributeName": "data", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            }]
        }),
    )
    .await;
    enable(&url, "source").await;
    put(&url, "source", "b", "x").await;
    put(&url, "source", "a", "x").await;
    let restore = |target: &str, projection: &str| {
        json!({
            "SourceTableName": "source",
            "TargetTableName": target,
            "RestoreDateTime": START as f64,
            "GlobalSecondaryIndexOverride": [{
                "IndexName": "by_data",
                "KeySchema": [
                    {"AttributeName": "data", "KeyType": "HASH"},
                    {"AttributeName": "pk", "KeyType": "RANGE"}
                ],
                "Projection": {"ProjectionType": projection}
            }]
        })
    };

    refused(
        &url,
        "RestoreTableToPointInTime",
        restore("projected", "KEYS_ONLY"),
        "ValidationException",
        "Invalid Request: Index by_data does not match a secondary index that existed in the \
         source table and cannot be created during the restore operation",
    )
    .await;

    ok(&url, "RestoreTableToPointInTime", restore("rekeyed", "ALL")).await;
    let table = ok(&url, "DescribeTable", json!({"TableName": "rekeyed"})).await;
    assert_eq!(
        table["Table"]["GlobalSecondaryIndexes"][0]["KeySchema"],
        json!([
            {"AttributeName": "data", "KeyType": "HASH"},
            {"AttributeName": "pk", "KeyType": "RANGE"}
        ])
    );
    let found = ok(
        &url,
        "Query",
        json!({
            "TableName": "rekeyed",
            "IndexName": "by_data",
            "KeyConditionExpression": "#d = :x AND pk > :a",
            "ExpressionAttributeNames": {"#d": "data"},
            "ExpressionAttributeValues": {":x": {"S": "x"}, ":a": {"S": "a"}}
        }),
    )
    .await;
    assert_eq!(
        found["Items"],
        json!([{"pk": {"S": "b"}, "data": {"S": "x"}}])
    );
}
