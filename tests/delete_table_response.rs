//! What DeleteTable says about the table it has just dropped.
//!
//! DynamoDB describes the table as DELETING and with far less than
//! DescribeTable gives. Three answers were captured, all for on-demand
//! tables keyed on `pk` and `sk` that had been described as ACTIVE first:
//!
//! - one with a global and a local secondary index, in eu-west-2 and in
//!   us-east-1 on 9 October 2026, read off the wire;
//! - one with a vector index as well, in eu-west-2, filed on 10 October 2026
//!   and read through a client that drops `TableThroughputModeSummary`.
//!
//! None carried `AttributeDefinitions`, `KeySchema`, `CreationDateTime`,
//! `GlobalSecondaryIndexes`, `LocalSecondaryIndexes` or `VectorIndexes`. A
//! fourth observation, in eu-west-2 on 29 November 2026 on an on-demand table
//! keyed on `pk` with one active global secondary index, was of the status
//! and of the missing index list alone.
//!
//! The tests that go further than those tables say so.

use dynoxide::Database;
use serde_json::{Value, json};

fn create(db: &Database, request: Value) {
    db.create_table(serde_json::from_value(request).unwrap())
        .unwrap();
}

/// The table of the 29 November observation.
fn table_with_an_index(name: &str) -> Value {
    json!({
        "TableName": name,
        "BillingMode": "PAY_PER_REQUEST",
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "gsi_pk", "AttributeType": "S"}
        ],
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "GlobalSecondaryIndexes": [{
            "IndexName": "gsi1",
            "KeySchema": [{"AttributeName": "gsi_pk", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"}
        }]
    })
}

/// The table of the 9 October captures.
fn table_with_a_global_and_a_local_index(name: &str) -> Value {
    json!({
        "TableName": name,
        "BillingMode": "PAY_PER_REQUEST",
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
            "IndexName": "gIdx",
            "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"}
        }],
        "LocalSecondaryIndexes": [{
            "IndexName": "lIdx",
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "l", "KeyType": "RANGE"}
            ],
            "Projection": {"ProjectionType": "ALL"}
        }]
    })
}

fn put_three_items(db: &Database, name: &str) {
    for i in 0..3 {
        db.put_item(
            serde_json::from_value(json!({
                "TableName": name,
                "Item": {
                    "pk": {"S": "a"},
                    "sk": {"S": i.to_string()},
                    "g": {"S": "g"},
                    "l": {"S": format!("l{i}")}
                }
            }))
            .unwrap(),
        )
        .unwrap();
    }
}

fn describe(db: &Database, name: &str) -> Value {
    let response = db
        .describe_table(serde_json::from_value(json!({"TableName": name})).unwrap())
        .unwrap();
    serde_json::to_value(response).unwrap()["Table"].clone()
}

fn delete(db: &Database, name: &str) -> Value {
    let response = db
        .delete_table(serde_json::from_value(json!({"TableName": name})).unwrap())
        .unwrap();
    serde_json::to_value(response).unwrap()["TableDescription"].clone()
}

/// The whole description DynamoDB gave for the 9 October table, with the
/// values that differ from table to table taken from `before`, the table's
/// description while it was ACTIVE. The counts are zero in the captures,
/// where the table held three items that DynamoDB had not yet counted.
fn as_captured(name: &str, before: &Value) -> Value {
    let created = before["CreationDateTime"].clone();
    assert!(created.is_f64(), "{before}");
    json!({
        "BillingModeSummary": {
            "BillingMode": "PAY_PER_REQUEST",
            "LastUpdateToPayPerRequestDateTime": created
        },
        "DeletionProtectionEnabled": false,
        "ItemCount": 0,
        "ProvisionedThroughput": {
            "NumberOfDecreasesToday": 0,
            "ReadCapacityUnits": 0,
            "WriteCapacityUnits": 0
        },
        "TableArn": before["TableArn"],
        "TableId": before["TableId"],
        "TableName": name,
        "TableSizeBytes": 0,
        "TableStatus": "DELETING",
        "TableThroughputModeSummary": {
            "LastUpdateToPayPerRequestDateTime": created,
            "TableThroughputMode": "PAY_PER_REQUEST"
        }
    })
}

#[test]
fn the_deleted_table_is_described_without_its_global_secondary_indexes() {
    let db = Database::memory().unwrap();
    create(&db, table_with_an_index("Indexed"));

    // The index is there to be left out: the table lists it until it is gone.
    let before = describe(&db, "Indexed");
    assert_eq!(before["GlobalSecondaryIndexes"][0]["IndexName"], "gsi1");
    assert_eq!(before["GlobalSecondaryIndexes"][0]["IndexStatus"], "ACTIVE");

    let deleted = delete(&db, "Indexed");
    assert_eq!(deleted["TableStatus"], "DELETING");
    assert_eq!(deleted["TableName"], "Indexed");
    assert!(deleted.get("GlobalSecondaryIndexes").is_none(), "{deleted}");
}

#[test]
fn a_table_with_a_global_and_a_local_index_is_described_as_dynamodb_described_it() {
    let db = Database::memory().unwrap();
    create(&db, table_with_a_global_and_a_local_index("Going"));
    put_three_items(&db, "Going");

    // Each member that is left out is in the description until the delete.
    let before = describe(&db, "Going");
    for member in [
        "AttributeDefinitions",
        "KeySchema",
        "CreationDateTime",
        "GlobalSecondaryIndexes",
        "LocalSecondaryIndexes",
    ] {
        assert!(before.get(member).is_some(), "{member} in {before}");
    }

    assert_eq!(delete(&db, "Going"), as_captured("Going", &before));
}

#[test]
fn a_table_with_a_vector_index_is_described_without_it() {
    let db = Database::memory().unwrap();
    let mut request = table_with_a_global_and_a_local_index("Vectored");
    request["VectorIndexes"] = json!([{
        "IndexName": "vAll",
        "VectorAttribute": {"AttributeName": "embedding"},
        "Dimensions": 3,
        "DistanceFunction": "COSINE",
        "Projection": {"ProjectionType": "ALL"}
    }]);
    create(&db, request);
    let before = describe(&db, "Vectored");
    assert_eq!(before["VectorIndexes"][0]["IndexName"], "vAll");

    assert_eq!(delete(&db, "Vectored"), as_captured("Vectored", &before));
}

/// A provisioned table with a stream and the infrequent access class: the
/// six members are left out, and its throughput, stream and class are
/// answered as DescribeTable gives them (eu-west-2 and us-west-2, 30 November
/// 2026, for a provisioned table and for an on-demand one with a stream and
/// the class). Keeping the encryption member is by extension.
#[test]
fn a_provisioned_table_with_a_stream_keeps_its_throughput_stream_and_class() {
    let db = Database::memory().unwrap();
    create(
        &db,
        json!({
            "TableName": "Streamed",
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5},
            "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"},
            "SSESpecification": {"Enabled": true},
            "TableClass": "STANDARD_INFREQUENT_ACCESS"
        }),
    );
    let before = describe(&db, "Streamed");

    let deleted = delete(&db, "Streamed");
    for member in ["AttributeDefinitions", "KeySchema", "CreationDateTime"] {
        assert!(deleted.get(member).is_none(), "{member} in {deleted}");
    }
    assert_eq!(deleted["TableStatus"], "DELETING");
    for member in [
        "TableName",
        "TableId",
        "TableArn",
        "ProvisionedThroughput",
        "StreamSpecification",
        "LatestStreamArn",
        "LatestStreamLabel",
        "SSEDescription",
        "TableClassSummary",
        "DeletionProtectionEnabled",
    ] {
        assert!(before.get(member).is_some(), "{member} in {before}");
        assert_eq!(deleted[member], before[member], "{member}");
    }
    assert_eq!(
        deleted["ProvisionedThroughput"]["ReadCapacityUnits"], 5,
        "{deleted}"
    );
    // A table that has always been provisioned has no billing summary.
    assert!(deleted.get("BillingModeSummary").is_none(), "{deleted}");
}

/// The typed response has the same fields emptied, for a caller that reads
/// it without serialising it.
#[test]
fn the_typed_response_has_the_same_fields_emptied() {
    let db = Database::memory().unwrap();
    create(&db, table_with_a_global_and_a_local_index("Typed"));

    let response = db
        .delete_table(serde_json::from_value(json!({"TableName": "Typed"})).unwrap())
        .unwrap();
    let description = response.table_description;
    assert_eq!(description.table_name, "Typed");
    assert_eq!(description.table_status, "DELETING");
    assert!(description.key_schema.is_empty());
    assert!(description.attribute_definitions.is_empty());
    assert_eq!(description.creation_date_time, None);
    assert!(description.global_secondary_indexes.is_none());
    assert!(description.local_secondary_indexes.is_none());
    assert!(description.vector_indexes.is_none());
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
    async fn the_answer_on_the_wire_has_the_captured_members_and_no_others() {
        let url = start_server().await;
        let (status, created) = send(
            &url,
            "CreateTable",
            table_with_a_global_and_a_local_index("Going"),
        )
        .await;
        assert_eq!(status, 200, "{created}");
        let (_, described) = send(&url, "DescribeTable", json!({"TableName": "Going"})).await;

        let (status, deleted) = send(&url, "DeleteTable", json!({"TableName": "Going"})).await;
        assert_eq!(status, 200, "{deleted}");
        assert_eq!(
            deleted,
            json!({"TableDescription": as_captured("Going", &described["Table"])})
        );
    }
}
