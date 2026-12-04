//! CreateBackup, DescribeBackup, ListBackups, DeleteBackup and
//! RestoreTableFromBackup.
//!
//! The statuses, errors and messages, and what a restored table keeps of its
//! source, follow the conformance suite's on-demand backup file, which was run
//! on DynamoDB. A second restore from a backup in use, and what a global
//! secondary index override may change, were captured on DynamoDB in
//! eu-west-2 and us-west-2 on 3 December 2026. The ListBackups filters, the
//! other restore overrides and the way a restored table stores its rows
//! follow DynamoDB's API reference and Dynoxide's own write path, and say so
//! where they are tested.

#![cfg(feature = "http-server")]

use dynoxide::Database;
use serde_json::{Value, json};

async fn start(db: Database) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(dynoxide::server::serve_on(listener, db));
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    url
}

async fn start_server() -> String {
    start(Database::memory().unwrap()).await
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

async fn put(url: &str, table: &str, item: Value) {
    ok(url, "PutItem", json!({"TableName": table, "Item": item})).await;
}

async fn backup(url: &str, table: &str, name: &str) -> String {
    let created = ok(
        url,
        "CreateBackup",
        json!({"TableName": table, "BackupName": name}),
    )
    .await;
    created["BackupDetails"]["BackupArn"]
        .as_str()
        .unwrap()
        .to_string()
}

async fn describe_table(url: &str, table: &str) -> Value {
    ok(url, "DescribeTable", json!({"TableName": table})).await["Table"].clone()
}

#[tokio::test]
async fn a_backup_is_created_described_listed_and_deleted() {
    let url = start_server().await;
    hash_table(&url, "source").await;
    put(&url, "source", json!({"pk": {"S": "a"}, "n": {"N": "1"}})).await;

    let created = ok(
        &url,
        "CreateBackup",
        json!({"TableName": "source", "BackupName": "nightly"}),
    )
    .await;
    let details = &created["BackupDetails"];
    let arn = details["BackupArn"].as_str().unwrap().to_string();
    let table_arn = describe_table(&url, "source").await["TableArn"].clone();
    let (prefix, id) = arn.rsplit_once("/backup/").unwrap();
    assert_eq!(prefix, table_arn);
    assert!(
        id.len() == 23
            && id[..14].bytes().all(|b| b.is_ascii_digit())
            && &id[14..15] == "-"
            && id[15..].bytes().all(|b| b.is_ascii_hexdigit()),
        "{arn}"
    );
    assert_eq!(details["BackupName"], "nightly");
    assert_eq!(details["BackupStatus"], "CREATING");
    assert_eq!(details["BackupType"], "USER");
    assert!(details["BackupCreationDateTime"].is_number());

    let described = ok(&url, "DescribeBackup", json!({"BackupArn": arn})).await;
    let description = &described["BackupDescription"];
    assert_eq!(description["BackupDetails"]["BackupStatus"], "AVAILABLE");
    let from = &description["SourceTableDetails"];
    assert_eq!(from["TableName"], "source");
    assert_eq!(from["TableArn"], table_arn);
    assert_eq!(
        from["KeySchema"],
        json!([{"AttributeName": "pk", "KeyType": "HASH"}])
    );
    assert_eq!(from["BillingMode"], "PAY_PER_REQUEST");
    assert_eq!(from["ItemCount"], 1);
    assert_eq!(
        from["ProvisionedThroughput"],
        json!({"ReadCapacityUnits": 0, "WriteCapacityUnits": 0})
    );

    let listed = ok(&url, "ListBackups", json!({"TableName": "source"})).await;
    assert_eq!(listed["BackupSummaries"][0]["BackupArn"], arn);
    assert_eq!(listed["BackupSummaries"][0]["BackupStatus"], "AVAILABLE");

    let deleted = ok(&url, "DeleteBackup", json!({"BackupArn": arn})).await;
    assert_eq!(
        deleted["BackupDescription"]["BackupDetails"]["BackupArn"],
        arn
    );
    assert_eq!(
        deleted["BackupDescription"]["BackupDetails"]["BackupStatus"],
        "DELETED"
    );
    let listed = ok(&url, "ListBackups", json!({"TableName": "source"})).await;
    assert_eq!(listed["BackupSummaries"], json!([]));

    let gone = format!("Backup not found: {arn}");
    refused(
        &url,
        "DescribeBackup",
        json!({"BackupArn": arn}),
        "BackupNotFoundException",
        &gone,
    )
    .await;
    refused(
        &url,
        "DeleteBackup",
        json!({"BackupArn": arn}),
        "BackupNotFoundException",
        &gone,
    )
    .await;
    refused(
        &url,
        "RestoreTableFromBackup",
        json!({"TargetTableName": "from_gone", "BackupArn": arn}),
        "BackupNotFoundException",
        &gone,
    )
    .await;
    refused(
        &url,
        "DescribeTable",
        json!({"TableName": "from_gone"}),
        "ResourceNotFoundException",
        "Requested resource not found: Table: from_gone not found",
    )
    .await;
}

#[tokio::test]
async fn a_backup_that_was_never_issued_is_not_found() {
    let url = start_server().await;
    hash_table(&url, "source").await;
    let table_arn = describe_table(&url, "source").await["TableArn"]
        .as_str()
        .unwrap()
        .to_string();
    // Well formed and never issued; then not shaped as a backup ARN at all
    // (following the API reference, not a capture).
    for arn in [
        format!("{table_arn}/backup/01700000000000-0a1b2c3d"),
        format!("{table_arn}/backup/not-a-backup-id"),
    ] {
        let message = format!("Backup not found: {arn}");
        for operation in ["DescribeBackup", "DeleteBackup"] {
            refused(
                &url,
                operation,
                json!({"BackupArn": arn}),
                "BackupNotFoundException",
                &message,
            )
            .await;
        }
        refused(
            &url,
            "RestoreTableFromBackup",
            json!({"TargetTableName": "from_nothing", "BackupArn": arn}),
            "BackupNotFoundException",
            &message,
        )
        .await;
    }
}

#[tokio::test]
async fn a_table_that_does_not_exist_has_no_backups() {
    let url = start_server().await;
    refused(
        &url,
        "CreateBackup",
        json!({"TableName": "absent", "BackupName": "nightly"}),
        "TableNotFoundException",
        "Table not found: absent",
    )
    .await;
    let listed = ok(&url, "ListBackups", json!({"TableName": "absent"})).await;
    assert_eq!(listed["BackupSummaries"], json!([]));
}

#[tokio::test]
async fn backups_outlive_their_table() {
    let url = start_server().await;
    hash_table(&url, "source").await;
    put(&url, "source", json!({"pk": {"S": "kept"}})).await;
    let arn = backup(&url, "source", "kept").await;
    ok(&url, "DeleteTable", json!({"TableName": "source"})).await;
    let listed = ok(&url, "ListBackups", json!({"TableName": "source"})).await;
    assert_eq!(listed["BackupSummaries"][0]["BackupArn"], arn);
    ok(
        &url,
        "RestoreTableFromBackup",
        json!({"TargetTableName": "source", "BackupArn": arn}),
    )
    .await;
    let scan = ok(&url, "Scan", json!({"TableName": "source"})).await;
    assert_eq!(scan["Items"], json!([{"pk": {"S": "kept"}}]));
}

/// The filters follow DynamoDB's API reference: creation order, `Limit` with
/// `LastEvaluatedBackupArn`, a lower time bound that includes and an upper
/// one that excludes, and `BackupType`.
#[tokio::test]
async fn list_backups_pages_and_filters_by_the_api_reference() {
    let url = start_server().await;
    hash_table(&url, "first").await;
    hash_table(&url, "second").await;
    let mut arns = Vec::new();
    for (table, name) in [("first", "one"), ("second", "two"), ("first", "three")] {
        arns.push(backup(&url, table, name).await);
        // Ids are made from the millisecond, so space the backups out.
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    let arns_of = |answer: &Value| -> Vec<String> {
        answer["BackupSummaries"]
            .as_array()
            .unwrap()
            .iter()
            .map(|b| b["BackupArn"].as_str().unwrap().to_string())
            .collect()
    };

    let all = ok(&url, "ListBackups", json!({})).await;
    assert_eq!(arns_of(&all), arns);
    assert_eq!(all.get("LastEvaluatedBackupArn"), None);

    let page = ok(&url, "ListBackups", json!({"Limit": 2})).await;
    assert_eq!(arns_of(&page), arns[..2]);
    assert_eq!(page["LastEvaluatedBackupArn"], arns[1]);
    let rest = ok(
        &url,
        "ListBackups",
        json!({"Limit": 2, "ExclusiveStartBackupArn": arns[1]}),
    )
    .await;
    assert_eq!(arns_of(&rest), arns[2..]);
    assert_eq!(rest.get("LastEvaluatedBackupArn"), None);

    let first = ok(&url, "ListBackups", json!({"TableName": "first"})).await;
    assert_eq!(arns_of(&first), [arns[0].clone(), arns[2].clone()]);

    let created: Vec<f64> = all["BackupSummaries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|b| b["BackupCreationDateTime"].as_f64().unwrap())
        .collect();
    let between = ok(
        &url,
        "ListBackups",
        json!({"TimeRangeLowerBound": created[1], "TimeRangeUpperBound": created[2]}),
    )
    .await;
    assert_eq!(arns_of(&between), arns[1..2]);

    for (kind, expected) in [
        ("USER", arns.len()),
        ("ALL", arns.len()),
        ("SYSTEM", 0),
        ("AWS_BACKUP", 0),
    ] {
        let listed = ok(&url, "ListBackups", json!({"BackupType": kind})).await;
        assert_eq!(arns_of(&listed).len(), expected, "{kind}");
    }
    refused(
        &url,
        "ListBackups",
        json!({"Limit": 101}),
        "ValidationException",
        "1 validation error detected: Value '101' at 'limit' failed to satisfy constraint: \
         Member must have value less than or equal to 100",
    )
    .await;
}

/// A source with a sort key, tags, a stream, TTL and deletion protection, and
/// a backup of three of its items.
async fn rich_source(url: &str) -> String {
    ok(
        url,
        "CreateTable",
        json!({
            "TableName": "rich",
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "N"}
            ],
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"}
            ],
            "BillingMode": "PAY_PER_REQUEST",
            "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_AND_OLD_IMAGES"},
            "Tags": [{"Key": "purpose", "Value": "restore-source"}],
            "DeletionProtectionEnabled": true
        }),
    )
    .await;
    ok(
        url,
        "UpdateTimeToLive",
        json!({
            "TableName": "rich",
            "TimeToLiveSpecification": {"Enabled": true, "AttributeName": "expires"}
        }),
    )
    .await;
    for n in 1..=3 {
        put(
            url,
            "rich",
            json!({"pk": {"S": "kept"}, "sk": {"N": n.to_string()}, "data": {"S": format!("value-{n}")}}),
        )
        .await;
    }
    let arn = backup(url, "rich", "rich").await;
    put(
        url,
        "rich",
        json!({"pk": {"S": "late"}, "sk": {"N": "1"}, "data": {"S": "after the backup"}}),
    )
    .await;
    arn
}

#[tokio::test]
async fn a_restored_table_keeps_the_schema_and_items_and_not_the_settings() {
    let url = start_server().await;
    let arn = rich_source(&url).await;

    let answer = ok(
        &url,
        "RestoreTableFromBackup",
        json!({"TargetTableName": "restored", "BackupArn": arn}),
    )
    .await;
    let table = &answer["TableDescription"];
    assert_eq!(table["TableName"], "restored");
    assert_eq!(table["TableStatus"], "CREATING");
    assert_eq!(table["RestoreSummary"]["SourceBackupArn"], arn);
    assert_eq!(table["RestoreSummary"]["RestoreInProgress"], true);

    // With strict timing off the restore is finished when it answers.
    let table = describe_table(&url, "restored").await;
    assert_eq!(table["TableStatus"], "ACTIVE");
    assert_eq!(table["RestoreSummary"]["SourceBackupArn"], arn);
    assert_eq!(table["RestoreSummary"]["RestoreInProgress"], false);
    assert_eq!(
        table["KeySchema"],
        json!([
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"}
        ])
    );
    assert_eq!(table["AttributeDefinitions"].as_array().unwrap().len(), 2);
    assert_eq!(
        table["BillingModeSummary"]["BillingMode"],
        "PAY_PER_REQUEST"
    );
    assert_eq!(table["DeletionProtectionEnabled"], false);
    assert_eq!(table.get("StreamSpecification"), None);
    assert_eq!(table.get("LatestStreamArn"), None);
    assert_eq!(table["ItemCount"], 3);

    let scan = ok(
        &url,
        "Scan",
        json!({"TableName": "restored", "ConsistentRead": true}),
    )
    .await;
    let data: Vec<&str> = scan["Items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["data"]["S"].as_str().unwrap())
        .collect();
    assert_eq!(data, ["value-1", "value-2", "value-3"]);

    let tags = ok(
        &url,
        "ListTagsOfResource",
        json!({"ResourceArn": table["TableArn"]}),
    )
    .await;
    assert_eq!(tags.get("Tags").cloned().unwrap_or(json!([])), json!([]));
    let ttl = ok(&url, "DescribeTimeToLive", json!({"TableName": "restored"})).await;
    assert_eq!(ttl["TimeToLiveDescription"]["TimeToLiveStatus"], "DISABLED");

    refused(
        &url,
        "RestoreTableFromBackup",
        json!({"TargetTableName": "rich", "BackupArn": arn}),
        "TableAlreadyExistsException",
        "Table already exists: rich",
    )
    .await;

    // The backup describes what the source had, including what a restore
    // leaves behind.
    let described = ok(&url, "DescribeBackup", json!({"BackupArn": arn})).await;
    let features = &described["BackupDescription"]["SourceTableFeatureDetails"];
    assert_eq!(
        features["StreamDescription"],
        json!({"StreamEnabled": true, "StreamViewType": "NEW_AND_OLD_IMAGES"})
    );
    assert_eq!(
        features["TimeToLiveDescription"],
        json!({"TimeToLiveStatus": "ENABLED", "AttributeName": "expires"})
    );
}

#[tokio::test]
async fn with_strict_timing_a_restore_holds_its_table_and_backup_until_active() {
    let url = start(Database::memory().unwrap().with_strict_timing(true)).await;
    hash_table(&url, "source").await;
    describe_table(&url, "source").await;
    describe_table(&url, "source").await;
    let arn = backup(&url, "source", "held").await;
    ok(
        &url,
        "RestoreTableFromBackup",
        json!({"TargetTableName": "restored", "BackupArn": arn}),
    )
    .await;

    refused(
        &url,
        "RestoreTableFromBackup",
        json!({"TargetTableName": "restored", "BackupArn": arn}),
        "TableInUseException",
        &format!("Table: restored is already being restored from backup: {arn}"),
    )
    .await;
    refused(
        &url,
        "DeleteBackup",
        json!({"BackupArn": arn}),
        "BackupInUseException",
        &format!("Backup is being used to restore table: {arn}"),
    )
    .await;
    refused(
        &url,
        "CreateBackup",
        json!({"TableName": "restored", "BackupName": "too_soon"}),
        "TableNotFoundException",
        "Table not found: restored",
    )
    .await;

    let first = describe_table(&url, "restored").await;
    assert_eq!(first["TableStatus"], "CREATING");
    assert_eq!(first["RestoreSummary"]["RestoreInProgress"], true);
    let second = describe_table(&url, "restored").await;
    assert_eq!(second["TableStatus"], "ACTIVE");
    assert_eq!(second["RestoreSummary"]["RestoreInProgress"], false);

    refused(
        &url,
        "RestoreTableFromBackup",
        json!({"TargetTableName": "restored", "BackupArn": arn}),
        "TableAlreadyExistsException",
        "Table already exists: restored",
    )
    .await;
    ok(&url, "DeleteBackup", json!({"BackupArn": arn})).await;
}

/// A second restore from a backup while a restore from it is still running
/// is refused with `BackupInUseException`, as captured on DynamoDB in
/// eu-west-2 and us-west-2 on 3 December 2026. Only strict timing holds a
/// restore running. A restore to the name being restored, or to a table that
/// exists, is refused as before, ahead of the backup being in use: the
/// conformance suite's on-demand backup file pins both while a restore from
/// the backup runs.
#[tokio::test]
async fn with_strict_timing_a_second_restore_from_a_backup_in_use_is_refused() {
    let url = start(Database::memory().unwrap().with_strict_timing(true)).await;
    hash_table(&url, "source").await;
    describe_table(&url, "source").await;
    describe_table(&url, "source").await;
    let arn = backup(&url, "source", "held").await;
    ok(
        &url,
        "RestoreTableFromBackup",
        json!({"TargetTableName": "first", "BackupArn": arn}),
    )
    .await;

    refused(
        &url,
        "RestoreTableFromBackup",
        json!({"TargetTableName": "second", "BackupArn": arn}),
        "BackupInUseException",
        &format!("Backup is being used to restore another table: {arn}"),
    )
    .await;
    refused(
        &url,
        "RestoreTableFromBackup",
        json!({"TargetTableName": "first", "BackupArn": arn}),
        "TableInUseException",
        &format!("Table: first is already being restored from backup: {arn}"),
    )
    .await;
    refused(
        &url,
        "RestoreTableFromBackup",
        json!({"TargetTableName": "source", "BackupArn": arn}),
        "TableAlreadyExistsException",
        "Table already exists: source",
    )
    .await;
    // Another backup isn't in use.
    let other = backup(&url, "source", "free").await;
    ok(
        &url,
        "RestoreTableFromBackup",
        json!({"TargetTableName": "from_other", "BackupArn": other}),
    )
    .await;
    let (status, _) = call(&url, "DescribeTable", json!({"TableName": "second"})).await;
    assert_eq!(status, 400, "a refused restore left a table");

    // Once the first restore is over, the backup can be restored again.
    describe_table(&url, "first").await;
    assert_eq!(describe_table(&url, "first").await["TableStatus"], "ACTIVE");
    ok(
        &url,
        "RestoreTableFromBackup",
        json!({"TargetTableName": "second", "BackupArn": arn}),
    )
    .await;
}

/// How many requests about a table still being created, other than
/// describes, end its creation: the seven before the last are refused and
/// the last finds the table active (see the strict timing table in
/// `docs/differences-from-dynamodb.md`).
const OTHER_REQUESTS: usize = 8;

/// A client that only resends a request refused because a restore is still
/// running gets through in the end, with no DescribeTable of the restored
/// table: each refusal counts as a request about that table, as any other
/// request about a table still being created does. That holds for a
/// DeleteBackup of the backup, a second restore from it to another name and
/// a second restore to the name being restored.
#[tokio::test]
async fn with_strict_timing_a_request_refused_for_a_running_restore_gets_through_when_resent() {
    for (operation, target, error) in [
        ("DeleteBackup", "", "BackupInUseException"),
        ("RestoreTableFromBackup", "second", "BackupInUseException"),
        ("RestoreTableFromBackup", "first", "TableInUseException"),
    ] {
        let url = start(Database::memory().unwrap().with_strict_timing(true)).await;
        hash_table(&url, "source").await;
        describe_table(&url, "source").await;
        describe_table(&url, "source").await;
        let arn = backup(&url, "source", "held").await;
        ok(
            &url,
            "RestoreTableFromBackup",
            json!({"TargetTableName": "first", "BackupArn": arn}),
        )
        .await;
        let body = if operation == "DeleteBackup" {
            json!({"BackupArn": arn})
        } else {
            json!({"TargetTableName": target, "BackupArn": arn})
        };
        for attempt in 1..OTHER_REQUESTS {
            let (status, answer) = call(&url, operation, body.clone()).await;
            assert_eq!(
                status, 400,
                "{operation} {target} attempt {attempt}: {answer}"
            );
            assert!(
                answer["__type"].as_str().unwrap().ends_with(error),
                "{operation} {target} attempt {attempt}: {answer}"
            );
        }
        // The last of the count finds the restore over.
        let (status, answer) = call(&url, operation, body).await;
        if target == "first" {
            assert_eq!(status, 400, "{answer}");
            assert_eq!(answer["message"], "Table already exists: first");
        } else {
            assert_eq!(status, 200, "{operation} {target}: {answer}");
        }
        let restored = describe_table(&url, "first").await;
        assert_eq!(restored["TableStatus"], "ACTIVE", "{operation} {target}");
    }
}

/// With strict timing off a restore is over when it answers, so a second
/// restore from the same backup goes ahead at once.
#[tokio::test]
async fn without_strict_timing_two_restores_from_one_backup_go_ahead() {
    let url = start_server().await;
    hash_table(&url, "source").await;
    let arn = backup(&url, "source", "free").await;
    for target in ["first", "second"] {
        ok(
            &url,
            "RestoreTableFromBackup",
            json!({"TargetTableName": target, "BackupArn": arn}),
        )
        .await;
    }
}

/// The same refusal through the Rust API.
#[test]
fn through_the_rust_api_a_second_restore_from_a_backup_in_use_is_refused() {
    let db = Database::memory().unwrap().with_strict_timing(true);
    db.create_table(
        serde_json::from_value(json!({
            "TableName": "source",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST"
        }))
        .unwrap(),
    )
    .unwrap();
    for _ in 0..2 {
        db.describe_table(serde_json::from_value(json!({"TableName": "source"})).unwrap())
            .unwrap();
    }
    let arn = db
        .create_backup(
            serde_json::from_value(json!({"TableName": "source", "BackupName": "held"})).unwrap(),
        )
        .unwrap()
        .backup_details
        .backup_arn;
    let restore = |target: &str| {
        db.restore_table_from_backup(
            serde_json::from_value(json!({"TargetTableName": target, "BackupArn": arn})).unwrap(),
        )
    };
    restore("first").unwrap();
    let refused = restore("second").unwrap_err();
    assert!(
        matches!(&refused, dynoxide::DynoxideError::BackupInUseException(msg)
            if *msg == format!("Backup is being used to restore another table: {arn}")),
        "{refused:?}"
    );
}

/// What CreateTable answers `table` with, to compare a restore's refusal
/// with.
async fn create_refusal(url: &str, table: Value) -> (Value, Value) {
    let (status, answer) = call(url, "CreateTable", table).await;
    assert_eq!(status, 400, "{answer}");
    (answer["__type"].clone(), answer["message"].clone())
}

/// The overrides follow DynamoDB's API reference, not a capture: each
/// replaces the backup's setting, and the table they make is checked as
/// CreateTable checks one.
#[tokio::test]
async fn restore_overrides_change_the_table_as_documented() {
    let url = start_server().await;
    indexed_source(&url).await;
    let arn = backup(&url, "indexed", "indexed").await;

    // On demand: the throughputs go, the indexes and items stay.
    ok(
        &url,
        "RestoreTableFromBackup",
        json!({
            "TargetTableName": "on_demand",
            "BackupArn": arn,
            "BillingModeOverride": "PAY_PER_REQUEST",
            "OnDemandThroughputOverride": {"MaxReadRequestUnits": 50},
            "SSESpecificationOverride": {"Enabled": true, "SSEType": "KMS"}
        }),
    )
    .await;
    let table = describe_table(&url, "on_demand").await;
    assert_eq!(
        table["BillingModeSummary"]["BillingMode"],
        "PAY_PER_REQUEST"
    );
    assert_eq!(table["OnDemandThroughput"]["MaxReadRequestUnits"], 50);
    assert_eq!(table["SSEDescription"], Value::Null, "{table}");
    assert_eq!(table["GlobalSecondaryIndexes"][0]["IndexName"], "by_g");
    assert_eq!(table["LocalSecondaryIndexes"][0]["IndexName"], "by_l");
    assert_eq!(reads(&url, "on_demand").await, reads(&url, "indexed").await);

    // Provisioned at other units, keeping the local index and no global one:
    // the definition only the global index used goes with it.
    ok(
        &url,
        "RestoreTableFromBackup",
        json!({
            "TargetTableName": "narrowed",
            "BackupArn": arn,
            "ProvisionedThroughputOverride": {"ReadCapacityUnits": 7, "WriteCapacityUnits": 8},
            "GlobalSecondaryIndexOverride": [],
            "LocalSecondaryIndexOverride": [{
                "IndexName": "by_l",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "l", "KeyType": "RANGE"}
                ],
                "Projection": {"ProjectionType": "KEYS_ONLY"}
            }]
        }),
    )
    .await;
    let table = describe_table(&url, "narrowed").await;
    assert_eq!(table["ProvisionedThroughput"]["ReadCapacityUnits"], 7);
    assert_eq!(table["ProvisionedThroughput"]["WriteCapacityUnits"], 8);
    assert_eq!(table["GlobalSecondaryIndexes"], Value::Null, "{table}");
    let defined: Vec<&str> = table["AttributeDefinitions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["AttributeName"].as_str().unwrap())
        .collect();
    assert!(!defined.contains(&"g"), "{defined:?}");
    let by_l = |table: &str| {
        json!({
            "TableName": table,
            "IndexName": "by_l",
            "KeyConditionExpression": "pk = :p",
            "ExpressionAttributeValues": {":p": {"S": "p3"}}
        })
    };
    assert_eq!(
        ok(&url, "Query", by_l("narrowed")).await["Items"],
        ok(&url, "Query", by_l("indexed")).await["Items"]
    );

    // A global index with its own units, as a provisioned table needs. That
    // an override changing only the throughput is applied was captured on
    // DynamoDB in eu-west-2 and us-west-2 on 3 December 2026.
    ok(
        &url,
        "RestoreTableFromBackup",
        json!({
            "TargetTableName": "regeared",
            "BackupArn": arn,
            "GlobalSecondaryIndexOverride": [{
                "IndexName": "by_g",
                "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"},
                "ProvisionedThroughput": {"ReadCapacityUnits": 9, "WriteCapacityUnits": 10}
            }]
        }),
    )
    .await;
    let gsi = &describe_table(&url, "regeared").await["GlobalSecondaryIndexes"][0];
    assert_eq!(gsi["ProvisionedThroughput"]["ReadCapacityUnits"], 9);
    assert_eq!(gsi["Projection"]["ProjectionType"], "ALL");
}

/// An index override that gives one of the source's indexes another
/// projection is refused. For a global secondary index this and its wording
/// were captured on DynamoDB in eu-west-2 and us-west-2 on 3 December 2026;
/// a local secondary index is refused alike by inference. A vector index
/// given other dimensions is refused in Dynoxide's own words, following
/// DynamoDB's API reference, which says the indexes given must match the
/// source's.
#[tokio::test]
async fn an_index_override_that_changes_a_projection_or_a_vector_index_is_refused() {
    let url = start_server().await;
    indexed_source(&url).await;
    let arn = backup(&url, "indexed", "indexed").await;
    let restore = |overrides: Value| {
        let mut body = json!({"TargetTableName": "restored", "BackupArn": arn});
        body.as_object_mut()
            .unwrap()
            .extend(overrides.as_object().unwrap().clone());
        body
    };
    let gsi = |key: Value, projection: Value| {
        json!({"GlobalSecondaryIndexOverride": [{
            "IndexName": "by_g",
            "KeySchema": key,
            "Projection": projection,
            "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}
        }]})
    };
    refused(
        &url,
        "RestoreTableFromBackup",
        restore(gsi(
            json!([{"AttributeName": "g", "KeyType": "HASH"}]),
            json!({"ProjectionType": "KEYS_ONLY"}),
        )),
        "ValidationException",
        "Invalid Request: Index by_g does not match a secondary index that existed in the \
         source table and cannot be created during the restore operation",
    )
    .await;
    // Another key schema as well doesn't change the answer.
    refused(
        &url,
        "RestoreTableFromBackup",
        restore(gsi(
            json!([
                {"AttributeName": "g", "KeyType": "HASH"},
                {"AttributeName": "pk", "KeyType": "RANGE"}
            ]),
            json!({"ProjectionType": "KEYS_ONLY"}),
        )),
        "ValidationException",
        "Invalid Request: Index by_g does not match a secondary index that existed in the \
         source table and cannot be created during the restore operation",
    )
    .await;
    refused(
        &url,
        "RestoreTableFromBackup",
        restore(json!({"LocalSecondaryIndexOverride": [{
            "IndexName": "by_l",
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "l", "KeyType": "RANGE"}
            ],
            "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": ["round"]}
        }]})),
        "ValidationException",
        "Invalid Request: Index by_l does not match a secondary index that existed in the \
         source table and cannot be created during the restore operation",
    )
    .await;
    let (status, _) = call(&url, "DescribeTable", json!({"TableName": "restored"})).await;
    assert_eq!(status, 400, "a refused restore left a table");

    // A vector index given other dimensions would come up with none of the
    // source's vectors in it.
    ok(
        &url,
        "CreateTable",
        json!({
            "TableName": "vectors",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST",
            "VectorIndexes": [vector_index(3)]
        }),
    )
    .await;
    let vectors = backup(&url, "vectors", "vectors").await;
    refused(
        &url,
        "RestoreTableFromBackup",
        json!({
            "TargetTableName": "restored",
            "BackupArn": vectors,
            "VectorIndexOverride": [vector_index(4)]
        }),
        "ValidationException",
        "One or more parameter values were invalid: VectorIndexOverride gives index cosine \
         another dimensions than the source's",
    )
    .await;
    // The same index is kept.
    ok(
        &url,
        "RestoreTableFromBackup",
        json!({
            "TargetTableName": "restored",
            "BackupArn": vectors,
            "VectorIndexOverride": [vector_index(3)]
        }),
    )
    .await;
}

/// Captured on DynamoDB in eu-west-2 and us-west-2 on 3 December 2026: a
/// global secondary index override naming one of the source's indexes with
/// another key schema is accepted, and the restored index is built on the
/// override's key schema. Every Scan and index read of the restored table
/// returns what it returns from a table made with that index and given the
/// same writes. A local secondary index override with another key schema is
/// accepted alike by inference.
#[tokio::test]
async fn an_index_override_with_another_key_schema_builds_the_index_on_it() {
    let url = start_server().await;
    indexed_source(&url).await;
    let arn = backup(&url, "indexed", "indexed").await;
    let source_lsi_key = json!([
        {"AttributeName": "pk", "KeyType": "HASH"},
        {"AttributeName": "l", "KeyType": "RANGE"}
    ]);
    let cases = [
        // The same hash key, with a range key added.
        (
            json!([
                {"AttributeName": "g", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"}
            ]),
            "g",
            source_lsi_key.clone(),
        ),
        // Another hash key, and the local index on another range key.
        (
            json!([
                {"AttributeName": "l", "KeyType": "HASH"},
                {"AttributeName": "g", "KeyType": "RANGE"}
            ]),
            "l",
            json!([
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "g", "KeyType": "RANGE"}
            ]),
        ),
    ];
    for (n, (gsi_key, gsi_hash, lsi_key)) in cases.into_iter().enumerate() {
        let restored = format!("rekeyed_{n}");
        let fresh = format!("fresh_{n}");
        ok(
            &url,
            "RestoreTableFromBackup",
            json!({
                "TargetTableName": restored,
                "BackupArn": arn,
                "GlobalSecondaryIndexOverride": [{
                    "IndexName": "by_g",
                    "KeySchema": gsi_key,
                    "Projection": {"ProjectionType": "ALL"},
                    "ProvisionedThroughput": {"ReadCapacityUnits": 3, "WriteCapacityUnits": 4}
                }],
                "LocalSecondaryIndexOverride": [{
                    "IndexName": "by_l",
                    "KeySchema": lsi_key,
                    "Projection": {"ProjectionType": "KEYS_ONLY"}
                }]
            }),
        )
        .await;
        let table = describe_table(&url, &restored).await;
        assert_eq!(table["GlobalSecondaryIndexes"][0]["KeySchema"], gsi_key);
        assert_eq!(table["LocalSecondaryIndexes"][0]["KeySchema"], lsi_key);

        indexed_table(&url, &fresh, gsi_key.clone(), lsi_key.clone()).await;
        let made = index_reads(&url, &fresh, gsi_hash).await;
        assert!(
            made.iter()
                .any(|(read, items)| read.starts_with("by_g") && items != &json!([])),
            "the reads compared must find something"
        );
        assert_eq!(index_reads(&url, &restored, gsi_hash).await, made);
    }
}

/// Each Scan, index Scan and index Query of a table shaped as the indexed
/// source, with `by_g` hashed on `gsi_hash`, as the items it returns in
/// order.
async fn index_reads(url: &str, table: &str, gsi_hash: &str) -> Vec<(String, Value)> {
    let mut reads = Vec::new();
    for index in [None, Some("by_g"), Some("by_l")] {
        let mut body = json!({"TableName": table});
        if let Some(index) = index {
            body["IndexName"] = json!(index);
        }
        reads.push((
            format!("scan {index:?}"),
            ok(url, "Scan", body).await["Items"].clone(),
        ));
    }
    let partitions: Vec<String> = (0..PARTITIONS).map(|p| format!("p{p}")).collect();
    let hashes: Vec<String> = ["even", "odd", "tie"].map(String::from).to_vec();
    for (index, hash, values) in [("by_g", gsi_hash, &hashes), ("by_l", "pk", &partitions)] {
        for value in values {
            for forward in [true, false] {
                reads.push((
                    format!("{index} {value} {forward}"),
                    ok(
                        url,
                        "Query",
                        json!({
                            "TableName": table,
                            "IndexName": index,
                            "KeyConditionExpression": "#h = :v",
                            "ExpressionAttributeNames": {"#h": hash},
                            "ExpressionAttributeValues": {":v": {"S": value}},
                            "ScanIndexForward": forward
                        }),
                    )
                    .await["Items"]
                        .clone(),
                ));
            }
        }
    }
    reads
}

/// A key schema an index override gives is checked as CreateTable checks
/// one, and refused in CreateTable's words. That DynamoDB refuses such an
/// override, and how, is inference: only an override keyed on attributes the
/// source defines was captured.
#[tokio::test]
async fn an_index_override_keyed_on_an_undefined_attribute_is_refused_as_createtable_refuses_it() {
    let url = start_server().await;
    indexed_source(&url).await;
    let arn = backup(&url, "indexed", "indexed").await;
    let undefined_key = json!([{"AttributeName": "nope", "KeyType": "HASH"}]);
    let (error, message) = create_refusal(
        &url,
        json!({
            "TableName": "restored",
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"},
                {"AttributeName": "l", "AttributeType": "S"}
            ],
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"}
            ],
            "GlobalSecondaryIndexes": [{
                "IndexName": "by_g",
                "KeySchema": undefined_key,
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
    let (status, answer) = call(
        &url,
        "RestoreTableFromBackup",
        json!({
            "TargetTableName": "restored",
            "BackupArn": arn,
            "GlobalSecondaryIndexOverride": [{
                "IndexName": "by_g",
                "KeySchema": undefined_key,
                "Projection": {"ProjectionType": "ALL"},
                "ProvisionedThroughput": {"ReadCapacityUnits": 3, "WriteCapacityUnits": 4}
            }]
        }),
    )
    .await;
    assert_eq!(status, 400, "{answer}");
    assert_eq!(
        (answer["__type"].clone(), answer["message"].clone()),
        (error, message)
    );
    let (status, _) = call(&url, "DescribeTable", json!({"TableName": "restored"})).await;
    assert_eq!(status, 400, "a refused restore left a table");
}

/// The same rule through the Rust API: an override's key schema is taken,
/// and another projection is refused in the words captured on DynamoDB in
/// eu-west-2 and us-west-2 on 3 December 2026.
#[test]
fn through_the_rust_api_an_index_override_takes_its_key_schema_and_not_another_projection() {
    use dynoxide::actions::backups::{RestoreOverrides, RestoreTableFromBackupRequest};
    use dynoxide::types::GlobalSecondaryIndex;

    let db = Database::memory().unwrap();
    db.create_table(
        serde_json::from_value(json!({
            "TableName": "source",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "g", "AttributeType": "S"}
            ],
            "BillingMode": "PAY_PER_REQUEST",
            "GlobalSecondaryIndexes": [{
                "IndexName": "by_g",
                "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "KEYS_ONLY"}
            }]
        }))
        .unwrap(),
    )
    .unwrap();
    for pk in ["b", "a"] {
        db.put_item(
            serde_json::from_value(json!({
                "TableName": "source",
                "Item": {"pk": {"S": pk}, "g": {"S": "x"}}
            }))
            .unwrap(),
        )
        .unwrap();
    }
    let arn = db
        .create_backup(
            serde_json::from_value(json!({"TableName": "source", "BackupName": "typed"})).unwrap(),
        )
        .unwrap()
        .backup_details
        .backup_arn;
    let gsi = |key: Value, projection: &str| -> GlobalSecondaryIndex {
        serde_json::from_value(json!({
            "IndexName": "by_g",
            "KeySchema": key,
            "Projection": {"ProjectionType": projection}
        }))
        .unwrap()
    };
    let restore = |target: &str, index: GlobalSecondaryIndex| {
        db.restore_table_from_backup(RestoreTableFromBackupRequest {
            target_table_name: target.to_string(),
            backup_arn: arn.clone(),
            overrides: RestoreOverrides {
                global_secondary_indexes: Some(vec![index]),
                ..Default::default()
            },
        })
    };

    let refused = restore(
        "projected",
        gsi(json!([{"AttributeName": "g", "KeyType": "HASH"}]), "ALL"),
    )
    .unwrap_err();
    assert!(
        matches!(&refused, dynoxide::DynoxideError::ValidationException(msg)
            if msg == "Invalid Request: Index by_g does not match a secondary index that \
                       existed in the source table and cannot be created during the restore \
                       operation"),
        "{refused:?}"
    );

    let key = json!([
        {"AttributeName": "g", "KeyType": "HASH"},
        {"AttributeName": "pk", "KeyType": "RANGE"}
    ]);
    restore("rekeyed", gsi(key.clone(), "KEYS_ONLY")).unwrap();
    let table = db
        .describe_table(serde_json::from_value(json!({"TableName": "rekeyed"})).unwrap())
        .unwrap()
        .table;
    let described = serde_json::to_value(&table).unwrap();
    assert_eq!(described["GlobalSecondaryIndexes"][0]["KeySchema"], key);
    let found = db
        .query(
            serde_json::from_value(json!({
                "TableName": "rekeyed",
                "IndexName": "by_g",
                "KeyConditionExpression": "g = :g AND pk > :a",
                "ExpressionAttributeValues": {":g": {"S": "x"}, ":a": {"S": "a"}}
            }))
            .unwrap(),
        )
        .unwrap();
    let found = serde_json::to_value(&found).unwrap();
    assert_eq!(
        found["Items"],
        json!([{"pk": {"S": "b"}, "g": {"S": "x"}}]),
        "the index is keyed on the override's range key"
    );
}

fn vector_index(dimensions: u32) -> Value {
    json!({
        "IndexName": "cosine",
        "VectorAttribute": {"AttributeName": "embedding"},
        "Dimensions": dimensions,
        "DistanceFunction": "COSINE",
        "Projection": {"ProjectionType": "ALL"}
    })
}

/// A table an override makes is refused where CreateTable would refuse it,
/// in CreateTable's words. The refusals particular to a restore are
/// Dynoxide's wording: DynamoDB's were not captured.
#[tokio::test]
async fn a_restore_override_is_refused_as_createtable_or_the_reference_refuses_it() {
    let url = start_server().await;
    hash_table(&url, "source").await;
    let arn = backup(&url, "source", "plain").await;
    let restore = |overrides: Value| {
        let mut body = json!({"TargetTableName": "restored", "BackupArn": arn});
        body.as_object_mut()
            .unwrap()
            .extend(overrides.as_object().unwrap().clone());
        body
    };

    // Provisioned with no throughput, as CreateTable refuses it.
    let (error, message) = create_refusal(
        &url,
        json!({
            "TableName": "restored",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PROVISIONED"
        }),
    )
    .await;
    let (status, answer) = call(
        &url,
        "RestoreTableFromBackup",
        restore(json!({"BillingModeOverride": "PROVISIONED"})),
    )
    .await;
    assert_eq!(status, 400, "{answer}");
    assert_eq!(
        (answer["__type"].clone(), answer["message"].clone()),
        (error, message)
    );

    // A throughput on an on-demand table, as CreateTable refuses it.
    let (error, message) = create_refusal(
        &url,
        json!({
            "TableName": "restored",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST",
            "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}
        }),
    )
    .await;
    let (_, answer) = call(
        &url,
        "RestoreTableFromBackup",
        restore(json!({
            "ProvisionedThroughputOverride": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}
        })),
    )
    .await;
    assert_eq!(
        (answer["__type"].clone(), answer["message"].clone()),
        (error, message)
    );

    refused(
        &url,
        "RestoreTableFromBackup",
        restore(json!({"BillingModeOverride": "FREE"})),
        "ValidationException",
        "1 validation error detected: Value 'FREE' at 'billingModeOverride' failed to satisfy \
         constraint: Member must satisfy enum value set: [PROVISIONED, PAY_PER_REQUEST]",
    )
    .await;
    refused(
        &url,
        "RestoreTableFromBackup",
        restore(json!({"LocalSecondaryIndexOverride": [{
            "IndexName": "invented",
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "pk", "KeyType": "RANGE"}
            ],
            "Projection": {"ProjectionType": "ALL"}
        }]})),
        "ValidationException",
        "One or more parameter values were invalid: LocalSecondaryIndexOverride names an \
         index the source doesn't have: invented",
    )
    .await;
    refused(
        &url,
        "RestoreTableFromBackup",
        restore(json!({"GlobalSecondaryIndexOverride": [{
            "IndexName": "warm",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"},
            "WarmThroughput": {"ReadUnitsPerSecond": 12000}
        }]})),
        "ValidationException",
        "One or more parameter values were invalid: GlobalSecondaryIndexOverride can't set \
         WarmThroughput: warm",
    )
    .await;
    // Nothing refused left a table behind.
    let (status, _) = call(&url, "DescribeTable", json!({"TableName": "restored"})).await;
    assert_eq!(status, 400);
}

/// How many partitions the indexed source's items are spread over.
const PARTITIONS: usize = 17;

/// A provisioned source with a global and a local index, whose rows share
/// index keys and fill several Scan segments.
async fn indexed_source(url: &str) {
    indexed_table(
        url,
        "indexed",
        json!([{"AttributeName": "g", "KeyType": "HASH"}]),
        json!([
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "l", "KeyType": "RANGE"}
        ]),
    )
    .await;
}

/// The indexed source's table and write history under `name`, with `by_g`
/// keyed on `gsi_key` and `by_l` on `lsi_key`.
async fn indexed_table(url: &str, name: &str, gsi_key: Value, lsi_key: Value) {
    ok(
        url,
        "CreateTable",
        json!({
            "TableName": name,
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
                "KeySchema": gsi_key,
                "Projection": {"ProjectionType": "ALL"},
                "ProvisionedThroughput": {"ReadCapacityUnits": 3, "WriteCapacityUnits": 4}
            }],
            "LocalSecondaryIndexes": [{
                "IndexName": "by_l",
                "KeySchema": lsi_key,
                "Projection": {"ProjectionType": "KEYS_ONLY"}
            }],
            "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 6}
        }),
    )
    .await;
    // Written out of key order, and some overwritten, so storage order is
    // not key order.
    for round in 0..2 {
        for n in (0..40).rev() {
            let pk = format!("p{}", n % PARTITIONS);
            let sk = format!("s{:02}", (n * 13) % 40);
            let mut item = json!({
                "pk": {"S": pk},
                "sk": {"S": sk},
                "l": {"S": "tie"},
                "round": {"N": round.to_string()}
            });
            if n % 5 != 0 {
                item["g"] = json!({"S": if n % 2 == 0 { "even" } else { "odd" }});
            }
            put(url, name, item).await;
        }
    }
}

/// Every read whose order a restore has to keep, each as the items it
/// returns, in order.
async fn reads(url: &str, table: &str) -> Vec<(String, Value)> {
    let mut reads = Vec::new();
    reads.push((
        "scan".to_string(),
        ok(url, "Scan", json!({"TableName": table})).await["Items"].clone(),
    ));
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

/// The restore writes the items through the bulk write path and builds each
/// index from them, and every read returns what it returns from the source,
/// in the same order.
#[tokio::test]
async fn a_restored_table_reads_in_the_order_its_source_does() {
    let url = start_server().await;
    indexed_source(&url).await;
    let arn = backup(&url, "indexed", "ordered").await;
    let restored = ok(
        &url,
        "RestoreTableFromBackup",
        json!({"TargetTableName": "copy", "BackupArn": arn}),
    )
    .await;
    assert_eq!(
        restored["TableDescription"]["GlobalSecondaryIndexes"][0]["IndexStatus"],
        "CREATING"
    );

    let from = reads(&url, "indexed").await;
    let copy = reads(&url, "copy").await;
    assert_eq!(from.len(), copy.len());
    let mut segments = 0;
    for ((read, source), (_, restored)) in from.iter().zip(&copy) {
        let rows = source.as_array().unwrap().len();
        assert!(rows > 0, "{read} returned nothing");
        assert_eq!(source, restored, "{read}");
        if read.starts_with("segment") {
            segments += 1;
        }
    }
    assert_eq!(segments, 3);

    let table = describe_table(&url, "copy").await;
    assert_eq!(table["BillingModeSummary"], Value::Null);
    assert_eq!(table["ProvisionedThroughput"]["ReadCapacityUnits"], 5);
    assert_eq!(table["ProvisionedThroughput"]["WriteCapacityUnits"], 6);
    let gsi = &table["GlobalSecondaryIndexes"][0];
    assert_eq!(gsi["IndexStatus"], "ACTIVE");
    assert_eq!(gsi["ProvisionedThroughput"]["ReadCapacityUnits"], 3);
    assert_eq!(gsi["ItemCount"], 32);
    assert_eq!(table["LocalSecondaryIndexes"][0]["IndexName"], "by_l");
    assert_eq!(table["ItemCount"], 40);
}

/// A backup is kept in the database file, and a database reopened with one
/// opens as before and restores it.
#[tokio::test]
async fn a_backup_survives_reopening_the_file() {
    let dir = std::env::temp_dir().join(format!(
        "dynoxide-backups-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("backups.db");
    let path = path.to_str().unwrap();

    let first = Database::new(path).unwrap();
    let url = start(first.clone()).await;
    hash_table(&url, "source").await;
    put(&url, "source", json!({"pk": {"S": "kept"}})).await;
    let arn = backup(&url, "source", "on_disk").await;
    ok(&url, "DeleteTable", json!({"TableName": "source"})).await;

    // A second open of the file, as a restarted server makes.
    let url = start(Database::new(path).unwrap()).await;
    let listed = ok(&url, "ListBackups", json!({})).await;
    assert_eq!(listed["BackupSummaries"][0]["BackupArn"], arn);
    ok(
        &url,
        "RestoreTableFromBackup",
        json!({"TargetTableName": "source", "BackupArn": arn}),
    )
    .await;
    let scan = ok(&url, "Scan", json!({"TableName": "source"})).await;
    assert_eq!(scan["Items"], json!([{"pk": {"S": "kept"}}]));
    ok(&url, "DeleteBackup", json!({"BackupArn": arn})).await;
    let listed = ok(&url, "ListBackups", json!({})).await;
    assert_eq!(listed["BackupSummaries"], json!([]));
    drop(first);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A vector index is rebuilt from the restored items, and a search of it
/// answers as a search of the source's does.
#[tokio::test]
async fn a_restored_vector_index_searches_as_the_source_does() {
    let url = start_server().await;
    ok(
        &url,
        "CreateTable",
        json!({
            "TableName": "vectors",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST",
            "VectorIndexes": [{
                "IndexName": "cosine",
                "VectorAttribute": {"AttributeName": "embedding"},
                "Dimensions": 3,
                "DistanceFunction": "COSINE",
                "Projection": {"ProjectionType": "ALL"}
            }]
        }),
    )
    .await;
    for (pk, v) in [
        ("a", ["1", "0", "0"]),
        ("b", ["0", "1", "0"]),
        ("c", ["1", "1", "0"]),
    ] {
        put(
            &url,
            "vectors",
            json!({"pk": {"S": pk}, "embedding": {"L": v.map(|n| json!({"N": n})).to_vec()}}),
        )
        .await;
    }
    let arn = backup(&url, "vectors", "vectors").await;
    ok(
        &url,
        "RestoreTableFromBackup",
        json!({"TargetTableName": "vectors_copy", "BackupArn": arn}),
    )
    .await;
    let search = |table: &str| {
        json!({
            "TableName": table,
            "IndexName": "cosine",
            "SearchVector": [{"N": "1"}, {"N": "0.5"}, {"N": "0"}],
            "TopK": 10
        })
    };
    let from = ok(&url, "SearchVectors", search("vectors")).await;
    let copy = ok(&url, "SearchVectors", search("vectors_copy")).await;
    assert_eq!(from["SearchResults"].as_array().unwrap().len(), 3, "{from}");
    assert_eq!(from["SearchResults"], copy["SearchResults"]);
}

/// The table keys of every entry an index holds, in order.
async fn index_keys(url: &str, table: &str, index: &str) -> Vec<Value> {
    let scanned = ok(url, "Scan", json!({"TableName": table, "IndexName": index})).await;
    let mut keys: Vec<Value> = scanned["Items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| json!([item["pk"], item["sk"]]))
        .collect();
    keys.sort_by_key(Value::to_string);
    keys
}

/// The item count a table's description gives one of its indexes.
async fn described_count(url: &str, table: &str, index: &str) -> Value {
    let table = describe_table(url, table).await;
    ["GlobalSecondaryIndexes", "LocalSecondaryIndexes"]
        .into_iter()
        .flat_map(|kind| table[kind].as_array().cloned().unwrap_or_default())
        .find(|described| described["IndexName"] == index)
        .map(|described| described["ItemCount"].clone())
        .unwrap_or_else(|| panic!("{index} not described: {table}"))
}

/// An item whose key attribute for an index added by UpdateTable has the
/// wrong type is left out of that index, and out of the same index on a
/// table restored from a backup or to a point in time. That a restore builds
/// its indexes as an added index's backfill builds them is inference.
#[tokio::test]
async fn a_restore_leaves_out_of_an_index_an_item_whose_key_has_the_wrong_type() {
    let url = start_server().await;
    hash_table(&url, "typed").await;
    put(&url, "typed", json!({"pk": {"S": "a"}, "gk": {"N": "1"}})).await;
    put(&url, "typed", json!({"pk": {"S": "b"}, "gk": {"S": "x"}})).await;
    ok(
        &url,
        "UpdateTable",
        json!({
            "TableName": "typed",
            "AttributeDefinitions": [{"AttributeName": "gk", "AttributeType": "S"}],
            "GlobalSecondaryIndexUpdates": [{"Create": {
                "IndexName": "by_gk",
                "KeySchema": [{"AttributeName": "gk", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            }}]
        }),
    )
    .await;
    let only_b = vec![json!([{"S": "b"}, null])];
    assert_eq!(index_keys(&url, "typed", "by_gk").await, only_b);

    let arn = backup(&url, "typed", "typed").await;
    ok(
        &url,
        "RestoreTableFromBackup",
        json!({"TargetTableName": "typed_backup", "BackupArn": arn}),
    )
    .await;
    ok(
        &url,
        "UpdateContinuousBackups",
        json!({
            "TableName": "typed",
            "PointInTimeRecoverySpecification": {"PointInTimeRecoveryEnabled": true}
        }),
    )
    .await;
    ok(
        &url,
        "RestoreTableToPointInTime",
        json!({
            "SourceTableName": "typed",
            "TargetTableName": "typed_pitr",
            "UseLatestRestorableTime": true
        }),
    )
    .await;
    for restored in ["typed_backup", "typed_pitr"] {
        assert_eq!(
            index_keys(&url, restored, "by_gk").await,
            only_b,
            "{restored}"
        );
        assert_eq!(
            described_count(&url, restored, "by_gk").await,
            1,
            "{restored}"
        );
    }
}

/// An index override keyed on an attribute some items hold with another type
/// leaves those items out of the restored index, global and local alike.
/// Inferred, as above.
#[tokio::test]
async fn an_index_override_leaves_out_items_whose_new_key_has_the_wrong_type() {
    let url = start_server().await;
    ok(
        &url,
        "CreateTable",
        json!({
            "TableName": "rekey",
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"}
            ],
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"},
                {"AttributeName": "a", "AttributeType": "S"},
                {"AttributeName": "c", "AttributeType": "S"}
            ],
            "GlobalSecondaryIndexes": [{
                "IndexName": "by_a",
                "KeySchema": [{"AttributeName": "a", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            }],
            "LocalSecondaryIndexes": [{
                "IndexName": "by_c",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "c", "KeyType": "RANGE"}
                ],
                "Projection": {"ProjectionType": "ALL"}
            }],
            "BillingMode": "PAY_PER_REQUEST"
        }),
    )
    .await;
    for (sk, b) in [("1", json!({"S": "text"})), ("2", json!({"N": "5"}))] {
        put(
            &url,
            "rekey",
            json!({"pk": {"S": "p"}, "sk": {"S": sk}, "a": {"S": "x"}, "c": {"S": "y"}, "b": b}),
        )
        .await;
    }
    // An index on `b` added now defines it as a number, and leaves out the
    // item that holds it as a string.
    ok(
        &url,
        "UpdateTable",
        json!({
            "TableName": "rekey",
            "AttributeDefinitions": [{"AttributeName": "b", "AttributeType": "N"}],
            "GlobalSecondaryIndexUpdates": [{"Create": {
                "IndexName": "by_b",
                "KeySchema": [{"AttributeName": "b", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            }}]
        }),
    )
    .await;
    let only_2 = vec![json!([{"S": "p"}, {"S": "2"}])];
    assert_eq!(index_keys(&url, "rekey", "by_b").await, only_2);

    let arn = backup(&url, "rekey", "rekey").await;
    ok(
        &url,
        "RestoreTableFromBackup",
        json!({
            "TargetTableName": "rekeyed",
            "BackupArn": arn,
            "GlobalSecondaryIndexOverride": [{
                "IndexName": "by_a",
                "KeySchema": [{"AttributeName": "b", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            }],
            "LocalSecondaryIndexOverride": [{
                "IndexName": "by_c",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "b", "KeyType": "RANGE"}
                ],
                "Projection": {"ProjectionType": "ALL"}
            }]
        }),
    )
    .await;
    for index in ["by_a", "by_c"] {
        assert_eq!(index_keys(&url, "rekeyed", index).await, only_2, "{index}");
        assert_eq!(described_count(&url, "rekeyed", index).await, 1, "{index}");
    }
    let queried = ok(
        &url,
        "Query",
        json!({
            "TableName": "rekeyed",
            "IndexName": "by_c",
            "KeyConditionExpression": "pk = :p AND b > :z",
            "ExpressionAttributeValues": {":p": {"S": "p"}, ":z": {"N": "0"}}
        }),
    )
    .await;
    assert_eq!(queried["Count"], 1, "{queried}");
}

/// A restore's `TargetTableName` is the name of a table to create, which a
/// table's ARN can't be: it is refused at `targetTableName` before the
/// backup or the source is looked up, as a name outside the pattern is, and
/// no table is made. Both restores take the ARN of the table they restore
/// from, so only the target's member is held to the name's pattern. Inferred
/// from CreateTable, which refuses an ARN as its `TableName`.
#[tokio::test]
async fn a_restore_refuses_a_table_arn_as_its_target_before_looking_anything_up() {
    let db = Database::memory().unwrap();
    let url = start(db.clone()).await;
    let arn = "arn:aws:dynamodb:us-east-1:000000000000:table/via_arn";
    let refusal = format!(
        "1 validation error detected: Value '{arn}' at 'targetTableName' failed to satisfy \
         constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"
    );
    let absent_backup =
        "arn:aws:dynamodb:us-east-1:000000000000:table/nothing/backup/01700000000000-abcdefgh";
    refused(
        &url,
        "RestoreTableFromBackup",
        json!({"TargetTableName": arn, "BackupArn": absent_backup}),
        "ValidationException",
        &refusal,
    )
    .await;
    refused(
        &url,
        "RestoreTableToPointInTime",
        json!({
            "SourceTableName": "nothing",
            "TargetTableName": arn,
            "UseLatestRestorableTime": true
        }),
        "ValidationException",
        &refusal,
    )
    .await;

    use dynoxide::actions::backups::RestoreTableFromBackupRequest;
    use dynoxide::actions::continuous_backups::RestoreTableToPointInTimeRequest;
    let from_backup = db
        .restore_table_from_backup(RestoreTableFromBackupRequest {
            target_table_name: arn.to_string(),
            backup_arn: absent_backup.to_string(),
            ..Default::default()
        })
        .unwrap_err();
    assert_eq!(from_backup.to_string(), refusal);
    let to_time = db
        .restore_table_to_point_in_time(RestoreTableToPointInTimeRequest {
            source_table_name: Some("nothing".to_string()),
            target_table_name: arn.to_string(),
            use_latest_restorable_time: Some(true),
            ..Default::default()
        })
        .unwrap_err();
    assert_eq!(to_time.to_string(), refusal);
    assert_eq!(
        ok(&url, "ListTables", json!({})).await["TableNames"],
        json!([])
    );
}
