use dynoxide::Database;
use dynoxide::actions::create_table::{CreateTableRequest, StreamSpecification};
use dynoxide::actions::describe_stream::DescribeStreamRequest;
use dynoxide::actions::describe_time_to_live::DescribeTimeToLiveRequest;
use dynoxide::actions::get_records::GetRecordsRequest;
use dynoxide::actions::get_shard_iterator::GetShardIteratorRequest;
use dynoxide::actions::list_streams::ListStreamsRequest;
use dynoxide::actions::put_item::PutItemRequest;
use dynoxide::actions::update_time_to_live::{TimeToLiveSpecification, UpdateTimeToLiveRequest};
use dynoxide::types::{
    AttributeDefinition, AttributeValue, KeySchemaElement, KeyType, ScalarAttributeType,
};
use std::collections::HashMap;

fn create_test_table(db: &Database, table_name: &str) {
    let request = CreateTableRequest {
        table_name: table_name.to_string(),
        billing_mode: Some("PAY_PER_REQUEST".to_string()),
        key_schema: vec![KeySchemaElement {
            attribute_name: "pk".to_string(),
            key_type: KeyType::HASH,
        }],
        attribute_definitions: vec![AttributeDefinition {
            attribute_name: "pk".to_string(),
            attribute_type: ScalarAttributeType::S,
        }],
        ..Default::default()
    };
    db.create_table(request).unwrap();
}

fn create_test_table_with_streams(db: &Database, table_name: &str) {
    let request = CreateTableRequest {
        table_name: table_name.to_string(),
        key_schema: vec![KeySchemaElement {
            attribute_name: "pk".to_string(),
            key_type: KeyType::HASH,
        }],
        attribute_definitions: vec![AttributeDefinition {
            attribute_name: "pk".to_string(),
            attribute_type: ScalarAttributeType::S,
        }],
        global_secondary_indexes: None,
        provisioned_throughput: None,
        billing_mode: Some("PAY_PER_REQUEST".to_string()),
        stream_specification: Some(StreamSpecification {
            stream_enabled: true,
            stream_view_type: Some("NEW_AND_OLD_IMAGES".to_string()),
        }),
        ..Default::default()
    };
    db.create_table(request).unwrap();
}

fn put_item_with_ttl(db: &Database, table_name: &str, pk: &str, ttl_value: i64) {
    let mut item = HashMap::new();
    item.insert("pk".to_string(), AttributeValue::S(pk.to_string()));
    item.insert("ttl".to_string(), AttributeValue::N(ttl_value.to_string()));

    db.put_item(PutItemRequest {
        table_name: table_name.to_string(),
        item,
        condition_expression: None,
        expression_attribute_names: None,
        expression_attribute_values: None,
        return_values: None,
        ..Default::default()
    })
    .unwrap();
}

fn enable_ttl(db: &Database, table_name: &str, attribute_name: &str) {
    db.update_time_to_live(UpdateTimeToLiveRequest {
        table_name: table_name.to_string(),
        time_to_live_specification: TimeToLiveSpecification {
            attribute_name: attribute_name.to_string(),
            enabled: true,
        },
    })
    .unwrap();
}

fn disable_ttl(db: &Database, table_name: &str, attribute_name: &str) {
    db.update_time_to_live(UpdateTimeToLiveRequest {
        table_name: table_name.to_string(),
        time_to_live_specification: TimeToLiveSpecification {
            attribute_name: attribute_name.to_string(),
            enabled: false,
        },
    })
    .unwrap();
}

fn item_count(db: &Database, table_name: &str) -> usize {
    let req = dynoxide::actions::scan::ScanRequest {
        table_name: table_name.to_string(),
        ..Default::default()
    };
    let resp = db.scan(req).unwrap();
    resp.count
}

// -----------------------------------------------------------------------
// UpdateTimeToLive / DescribeTimeToLive
// -----------------------------------------------------------------------

#[test]
fn test_enable_ttl_on_table() {
    let db = Database::memory().unwrap();
    create_test_table(&db, "TestTable");

    let resp = db
        .update_time_to_live(UpdateTimeToLiveRequest {
            table_name: "TestTable".to_string(),
            time_to_live_specification: TimeToLiveSpecification {
                attribute_name: "ttl".to_string(),
                enabled: true,
            },
        })
        .unwrap();

    assert!(resp.time_to_live_specification.enabled);
    assert_eq!(resp.time_to_live_specification.attribute_name, "ttl");
}

#[test]
fn test_describe_time_to_live_enabled() {
    let db = Database::memory().unwrap();
    create_test_table(&db, "TestTable");
    enable_ttl(&db, "TestTable", "expiry");

    let resp = db
        .describe_time_to_live(DescribeTimeToLiveRequest {
            table_name: "TestTable".to_string(),
        })
        .unwrap();

    assert_eq!(resp.time_to_live_description.time_to_live_status, "ENABLED");
    assert_eq!(
        resp.time_to_live_description.attribute_name.as_deref(),
        Some("expiry")
    );
}

#[test]
fn test_describe_time_to_live_disabled() {
    let db = Database::memory().unwrap();
    create_test_table(&db, "TestTable");

    let resp = db
        .describe_time_to_live(DescribeTimeToLiveRequest {
            table_name: "TestTable".to_string(),
        })
        .unwrap();

    assert_eq!(
        resp.time_to_live_description.time_to_live_status,
        "DISABLED"
    );
    assert!(resp.time_to_live_description.attribute_name.is_none());
}

#[test]
fn test_update_ttl_nonexistent_table() {
    let db = Database::memory().unwrap();

    let result = db.update_time_to_live(UpdateTimeToLiveRequest {
        table_name: "NonExistent".to_string(),
        time_to_live_specification: TimeToLiveSpecification {
            attribute_name: "ttl".to_string(),
            enabled: true,
        },
    });

    assert!(result.is_err());
}

// -----------------------------------------------------------------------
// TTL Sweep: expired items deleted
// -----------------------------------------------------------------------

#[test]
fn test_expired_item_deleted_after_sweep() {
    let db = Database::memory().unwrap();
    create_test_table(&db, "TestTable");
    enable_ttl(&db, "TestTable", "ttl");

    // Put item with TTL in the past (epoch 1000)
    put_item_with_ttl(&db, "TestTable", "item1", 1000);

    assert_eq!(item_count(&db, "TestTable"), 1);

    let deleted = db.sweep_ttl().unwrap();
    assert_eq!(deleted, 1);
    assert_eq!(item_count(&db, "TestTable"), 0);
}

#[test]
fn test_future_ttl_item_not_deleted() {
    let db = Database::memory().unwrap();
    create_test_table(&db, "TestTable");
    enable_ttl(&db, "TestTable", "ttl");

    // Put item with TTL far in the future
    put_item_with_ttl(&db, "TestTable", "item1", 9999999999);

    let deleted = db.sweep_ttl().unwrap();
    assert_eq!(deleted, 0);
    assert_eq!(item_count(&db, "TestTable"), 1);
}

#[test]
fn test_item_without_ttl_attribute_not_deleted() {
    let db = Database::memory().unwrap();
    create_test_table(&db, "TestTable");
    enable_ttl(&db, "TestTable", "ttl");

    // Put item WITHOUT the ttl attribute
    let mut item = HashMap::new();
    item.insert("pk".to_string(), AttributeValue::S("item1".to_string()));
    item.insert("data".to_string(), AttributeValue::S("hello".to_string()));
    db.put_item(PutItemRequest {
        table_name: "TestTable".to_string(),
        item,
        condition_expression: None,
        expression_attribute_names: None,
        expression_attribute_values: None,
        return_values: None,
        ..Default::default()
    })
    .unwrap();

    let deleted = db.sweep_ttl().unwrap();
    assert_eq!(deleted, 0);
    assert_eq!(item_count(&db, "TestTable"), 1);
}

#[test]
fn test_non_numeric_ttl_not_deleted() {
    let db = Database::memory().unwrap();
    create_test_table(&db, "TestTable");
    enable_ttl(&db, "TestTable", "ttl");

    // Put item with string TTL attribute (wrong type)
    let mut item = HashMap::new();
    item.insert("pk".to_string(), AttributeValue::S("item1".to_string()));
    item.insert(
        "ttl".to_string(),
        AttributeValue::S("not-a-number".to_string()),
    );
    db.put_item(PutItemRequest {
        table_name: "TestTable".to_string(),
        item,
        condition_expression: None,
        expression_attribute_names: None,
        expression_attribute_values: None,
        return_values: None,
        ..Default::default()
    })
    .unwrap();

    let deleted = db.sweep_ttl().unwrap();
    assert_eq!(deleted, 0);
    assert_eq!(item_count(&db, "TestTable"), 1);
}

// -----------------------------------------------------------------------
// TTL Sweep: stream record generation
// -----------------------------------------------------------------------

#[test]
fn test_ttl_deletion_generates_stream_remove_record() {
    let db = Database::memory().unwrap();
    create_test_table_with_streams(&db, "TestTable");
    enable_ttl(&db, "TestTable", "ttl");

    // Put item (generates INSERT stream record)
    put_item_with_ttl(&db, "TestTable", "item1", 1000);

    // Sweep (should generate REMOVE stream record with user identity)
    let deleted = db.sweep_ttl().unwrap();
    assert_eq!(deleted, 1);

    // Get stream records
    let streams_resp = db
        .list_streams(ListStreamsRequest {
            table_name: Some("TestTable".to_string()),
            exclusive_start_stream_arn: None,
            limit: None,
        })
        .unwrap();
    assert_eq!(streams_resp.streams.len(), 1);
    let stream_arn = &streams_resp.streams[0].stream_arn;

    let iter_resp = db
        .get_shard_iterator(GetShardIteratorRequest {
            stream_arn: stream_arn.clone(),
            shard_id: shard_id(&db, stream_arn.clone()),
            shard_iterator_type: "TRIM_HORIZON".to_string(),
            sequence_number: None,
            timestamp: None,
        })
        .unwrap();

    let records_resp = db
        .get_records(GetRecordsRequest {
            shard_iterator: iter_resp.shard_iterator.unwrap(),
            limit: None,
        })
        .unwrap();

    // Should have 2 records: INSERT from put, REMOVE from TTL sweep
    assert_eq!(records_resp.records.len(), 2);

    let insert_record = &records_resp.records[0];
    assert_eq!(insert_record.event_name, "INSERT");
    assert!(insert_record.user_identity.is_none());

    let remove_record = &records_resp.records[1];
    assert_eq!(remove_record.event_name, "REMOVE");
    assert!(remove_record.user_identity.is_some());
    let identity = remove_record.user_identity.as_ref().unwrap();
    assert_eq!(identity.identity_type, "Service");
    assert_eq!(identity.principal_id, "dynamodb.amazonaws.com");

    // The TTL delete's record carries its own eventID, shaped as DynamoDB's.
    let id = &remove_record.event_id;
    assert_eq!(id.len(), 32, "eventID {id}");
    assert!(
        id.chars().all(|c| matches!(c, '0'..='9' | 'a'..='f')),
        "{id}"
    );
    assert_ne!(id, &insert_record.event_id);
}

/// The records a stream returns from TRIM_HORIZON, as (event name, view
/// type, whether it has a user identity).
fn stream_events(db: &Database, stream_arn: &str) -> Vec<(String, String, bool)> {
    let iterator = db
        .get_shard_iterator(GetShardIteratorRequest {
            stream_arn: stream_arn.to_string(),
            shard_id: shard_id(db, stream_arn.to_string()),
            shard_iterator_type: "TRIM_HORIZON".to_string(),
            sequence_number: None,
            timestamp: None,
        })
        .unwrap()
        .shard_iterator
        .unwrap();
    db.get_records(GetRecordsRequest {
        shard_iterator: iterator,
        limit: None,
    })
    .unwrap()
    .records
    .into_iter()
    .map(|record| {
        (
            record.event_name,
            record.dynamodb.stream_view_type,
            record.user_identity.is_some(),
        )
    })
    .collect()
}

#[test]
fn a_ttl_deletion_lands_in_the_stream_enabled_when_it_runs() {
    let db = Database::memory().unwrap();
    create_test_table_with_streams(&db, "TestTable");
    enable_ttl(&db, "TestTable", "ttl");
    put_item_with_ttl(&db, "TestTable", "item1", 1000);
    for specification in [
        serde_json::json!({"StreamEnabled": false}),
        serde_json::json!({"StreamEnabled": true, "StreamViewType": "KEYS_ONLY"}),
    ] {
        let request = serde_json::json!({
            "TableName": "TestTable",
            "StreamSpecification": specification
        });
        db.update_table(serde_json::from_value(request).unwrap())
            .unwrap();
    }
    assert_eq!(db.sweep_ttl().unwrap(), 1);

    let streams = db
        .list_streams(ListStreamsRequest {
            table_name: Some("TestTable".to_string()),
            exclusive_start_stream_arn: None,
            limit: None,
        })
        .unwrap()
        .streams;
    assert_eq!(streams.len(), 2);
    // Newest first: the stream enabled when the sweep ran holds the REMOVE,
    // with the sweep's identity and that stream's view type, and the earlier
    // one holds only the INSERT.
    assert_eq!(
        stream_events(&db, &streams[0].stream_arn),
        [("REMOVE".to_string(), "KEYS_ONLY".to_string(), true)]
    );
    assert_eq!(
        stream_events(&db, &streams[1].stream_arn),
        [(
            "INSERT".to_string(),
            "NEW_AND_OLD_IMAGES".to_string(),
            false
        )]
    );
}

#[test]
fn test_ttl_deletion_no_stream_when_disabled() {
    let db = Database::memory().unwrap();
    create_test_table(&db, "TestTable"); // No streams
    enable_ttl(&db, "TestTable", "ttl");

    put_item_with_ttl(&db, "TestTable", "item1", 1000);

    let deleted = db.sweep_ttl().unwrap();
    assert_eq!(deleted, 1);

    // Should be no streams for this table
    let streams_resp = db
        .list_streams(ListStreamsRequest {
            table_name: Some("TestTable".to_string()),
            exclusive_start_stream_arn: None,
            limit: None,
        })
        .unwrap();
    assert!(streams_resp.streams.is_empty());
}

// -----------------------------------------------------------------------
// TTL disable stops expiry
// -----------------------------------------------------------------------

#[test]
fn test_disable_ttl_stops_expiry() {
    // On a clock the test can move: a disable is refused for an hour after
    // the enable, as DynamoDB refuses it.
    let clock = dynoxide::storage_backend::ManualClock::new(1_800_000_000);
    let db = Database::memory_with_clock(clock.arc()).unwrap();
    create_test_table(&db, "TestTable");
    enable_ttl(&db, "TestTable", "ttl");

    put_item_with_ttl(&db, "TestTable", "item1", 1000);

    // Disable TTL before sweep
    clock.tick(std::time::Duration::from_secs(60 * 60));
    disable_ttl(&db, "TestTable", "ttl");

    let deleted = db.sweep_ttl().unwrap();
    assert_eq!(deleted, 0);
    assert_eq!(item_count(&db, "TestTable"), 1);
}

// -----------------------------------------------------------------------
// TTL with GSI maintenance
// -----------------------------------------------------------------------

#[test]
fn test_ttl_deletion_removes_from_gsi() {
    let db = Database::memory().unwrap();

    // Create table with GSI
    let request = CreateTableRequest {
        table_name: "TestTable".to_string(),
        key_schema: vec![KeySchemaElement {
            attribute_name: "pk".to_string(),
            key_type: KeyType::HASH,
        }],
        attribute_definitions: vec![
            AttributeDefinition {
                attribute_name: "pk".to_string(),
                attribute_type: ScalarAttributeType::S,
            },
            AttributeDefinition {
                attribute_name: "gsi_pk".to_string(),
                attribute_type: ScalarAttributeType::S,
            },
        ],
        global_secondary_indexes: Some(vec![dynoxide::types::GlobalSecondaryIndex {
            index_name: "ByGsiPk".to_string(),
            key_schema: vec![KeySchemaElement {
                attribute_name: "gsi_pk".to_string(),
                key_type: KeyType::HASH,
            }],
            projection: dynoxide::types::Projection {
                projection_type: Some(dynoxide::types::ProjectionType::ALL),
                non_key_attributes: None,
            },
            provisioned_throughput: None,
        }]),
        provisioned_throughput: None,
        billing_mode: Some("PAY_PER_REQUEST".to_string()),
        stream_specification: None,
        ..Default::default()
    };
    db.create_table(request).unwrap();
    enable_ttl(&db, "TestTable", "ttl");

    // Put item with GSI attribute and expired TTL
    let mut item = HashMap::new();
    item.insert("pk".to_string(), AttributeValue::S("item1".to_string()));
    item.insert(
        "gsi_pk".to_string(),
        AttributeValue::S("gsi_value".to_string()),
    );
    item.insert("ttl".to_string(), AttributeValue::N("1000".to_string()));

    db.put_item(PutItemRequest {
        table_name: "TestTable".to_string(),
        item,
        condition_expression: None,
        expression_attribute_names: None,
        expression_attribute_values: None,
        return_values: None,
        ..Default::default()
    })
    .unwrap();

    // Verify item exists in GSI
    let gsi_req = dynoxide::actions::scan::ScanRequest {
        table_name: "TestTable".to_string(),
        index_name: Some("ByGsiPk".to_string()),
        ..Default::default()
    };
    let gsi_scan = db.scan(gsi_req).unwrap();
    assert_eq!(gsi_scan.count, 1);

    // Sweep
    let deleted = db.sweep_ttl().unwrap();
    assert_eq!(deleted, 1);

    // Verify item removed from base table
    assert_eq!(item_count(&db, "TestTable"), 0);

    // Verify item removed from GSI
    let gsi_req2 = dynoxide::actions::scan::ScanRequest {
        table_name: "TestTable".to_string(),
        index_name: Some("ByGsiPk".to_string()),
        ..Default::default()
    };
    let gsi_scan = db.scan(gsi_req2).unwrap();
    assert_eq!(gsi_scan.count, 0);
}

// -----------------------------------------------------------------------
// Multiple items, mixed expiry
// -----------------------------------------------------------------------

#[test]
fn test_mixed_expiry_only_expired_items_deleted() {
    let db = Database::memory().unwrap();
    create_test_table(&db, "TestTable");
    enable_ttl(&db, "TestTable", "ttl");

    // Expired
    put_item_with_ttl(&db, "TestTable", "expired1", 100);
    put_item_with_ttl(&db, "TestTable", "expired2", 200);
    // Not expired
    put_item_with_ttl(&db, "TestTable", "alive1", 9999999999);
    put_item_with_ttl(&db, "TestTable", "alive2", 9999999998);

    assert_eq!(item_count(&db, "TestTable"), 4);

    let deleted = db.sweep_ttl().unwrap();
    assert_eq!(deleted, 2);
    assert_eq!(item_count(&db, "TestTable"), 2);
}

#[test]
fn test_no_items_expired_returns_zero() {
    let db = Database::memory().unwrap();
    create_test_table(&db, "TestTable");
    enable_ttl(&db, "TestTable", "ttl");

    // All items have future TTL
    put_item_with_ttl(&db, "TestTable", "item1", 9999999999);
    put_item_with_ttl(&db, "TestTable", "item2", 9999999998);

    let deleted = db.sweep_ttl().unwrap();
    assert_eq!(deleted, 0);
}

#[test]
fn test_sweep_with_no_ttl_enabled_tables() {
    let db = Database::memory().unwrap();
    create_test_table(&db, "TestTable");

    put_item_with_ttl(&db, "TestTable", "item1", 1000);

    // No TTL enabled, sweep should do nothing
    let deleted = db.sweep_ttl().unwrap();
    assert_eq!(deleted, 0);
    assert_eq!(item_count(&db, "TestTable"), 1);
}

// -----------------------------------------------------------------------
// Sweeps spanning several pages
// -----------------------------------------------------------------------

/// A table whose items carry `gsi_pk`, indexed by a GSI projecting everything.
fn create_gsi_table(db: &Database, table_name: &str) {
    db.create_table(CreateTableRequest {
        table_name: table_name.to_string(),
        billing_mode: Some("PAY_PER_REQUEST".to_string()),
        key_schema: vec![KeySchemaElement {
            attribute_name: "pk".to_string(),
            key_type: KeyType::HASH,
        }],
        attribute_definitions: vec![
            AttributeDefinition {
                attribute_name: "pk".to_string(),
                attribute_type: ScalarAttributeType::S,
            },
            AttributeDefinition {
                attribute_name: "gsi_pk".to_string(),
                attribute_type: ScalarAttributeType::S,
            },
        ],
        global_secondary_indexes: Some(vec![dynoxide::types::GlobalSecondaryIndex {
            index_name: "ByGsiPk".to_string(),
            key_schema: vec![KeySchemaElement {
                attribute_name: "gsi_pk".to_string(),
                key_type: KeyType::HASH,
            }],
            projection: dynoxide::types::Projection {
                projection_type: Some(dynoxide::types::ProjectionType::ALL),
                non_key_attributes: None,
            },
            provisioned_throughput: None,
        }]),
        ..Default::default()
    })
    .unwrap();
}

fn gsi_item_count(db: &Database, table_name: &str) -> usize {
    db.scan(dynoxide::actions::scan::ScanRequest {
        table_name: table_name.to_string(),
        index_name: Some("ByGsiPk".to_string()),
        ..Default::default()
    })
    .unwrap()
    .count
}

#[test]
fn test_sweep_across_pages_deletes_only_expired_items() {
    // More items than one page holds, with expired and live items interleaved
    // by key so every page carries both.
    let db = Database::memory().unwrap();
    create_test_table(&db, "TestTable");
    enable_ttl(&db, "TestTable", "ttl");

    for i in 0..170 {
        let ttl = if i % 17 < 13 { 1000 } else { 9999999999 };
        put_item_with_ttl(&db, "TestTable", &format!("item{i:04}"), ttl);
    }

    let deleted = db.sweep_ttl().unwrap();
    assert_eq!(deleted, 130);
    assert_eq!(item_count(&db, "TestTable"), 40);

    // Nothing is left for a second sweep to take.
    assert_eq!(db.sweep_ttl().unwrap(), 0);
}

#[test]
fn test_sweep_across_pages_covers_every_ttl_table() {
    let db = Database::memory().unwrap();
    create_test_table(&db, "TableA");
    create_test_table(&db, "TableB");
    enable_ttl(&db, "TableA", "ttl");
    enable_ttl(&db, "TableB", "ttl");

    for i in 0..120 {
        put_item_with_ttl(&db, "TableA", &format!("a{i:04}"), 1000);
    }
    for i in 0..5 {
        put_item_with_ttl(&db, "TableB", &format!("b{i:04}"), 1000);
    }

    assert_eq!(db.sweep_ttl().unwrap(), 125);
    assert_eq!(item_count(&db, "TableA"), 0);
    assert_eq!(item_count(&db, "TableB"), 0);
}

#[test]
fn test_sweep_across_pages_removes_every_gsi_entry() {
    let db = Database::memory().unwrap();
    create_gsi_table(&db, "TestTable");
    enable_ttl(&db, "TestTable", "ttl");

    for i in 0..110 {
        let mut item = HashMap::new();
        item.insert("pk".to_string(), AttributeValue::S(format!("item{i:04}")));
        item.insert("gsi_pk".to_string(), AttributeValue::S(format!("g{i}")));
        item.insert("ttl".to_string(), AttributeValue::N("1000".to_string()));
        db.put_item(PutItemRequest {
            table_name: "TestTable".to_string(),
            item,
            ..Default::default()
        })
        .unwrap();
    }
    assert_eq!(gsi_item_count(&db, "TestTable"), 110);

    assert_eq!(db.sweep_ttl().unwrap(), 110);
    assert_eq!(item_count(&db, "TestTable"), 0);
    assert_eq!(gsi_item_count(&db, "TestTable"), 0);
}

#[test]
fn test_sweep_across_pages_records_one_stream_remove_per_item() {
    let db = Database::memory().unwrap();
    create_test_table_with_streams(&db, "TestTable");
    enable_ttl(&db, "TestTable", "ttl");

    for i in 0..60 {
        put_item_with_ttl(&db, "TestTable", &format!("item{i:04}"), 1000);
    }
    assert_eq!(db.sweep_ttl().unwrap(), 60);

    let stream_arn = db
        .list_streams(ListStreamsRequest {
            table_name: Some("TestTable".to_string()),
            exclusive_start_stream_arn: None,
            limit: None,
        })
        .unwrap()
        .streams[0]
        .stream_arn
        .clone();
    let iterator = db
        .get_shard_iterator(GetShardIteratorRequest {
            shard_id: shard_id(&db, stream_arn.clone()),
            stream_arn,
            shard_iterator_type: "TRIM_HORIZON".to_string(),
            sequence_number: None,
            timestamp: None,
        })
        .unwrap()
        .shard_iterator
        .unwrap();
    let records = db
        .get_records(GetRecordsRequest {
            shard_iterator: iterator,
            limit: None,
        })
        .unwrap()
        .records;

    let removes: Vec<_> = records
        .iter()
        .filter(|r| r.event_name == "REMOVE")
        .collect();
    assert_eq!(removes.len(), 60);
    for remove in removes {
        let identity = remove.user_identity.as_ref().unwrap();
        assert_eq!(identity.identity_type, "Service");
        assert_eq!(identity.principal_id, "dynamodb.amazonaws.com");
    }
}

#[test]
fn test_update_ttl_empty_attribute_name_rejected() {
    let db = Database::memory().unwrap();

    // Should fail even without creating a table (validation fires before table lookup)
    let result = db.update_time_to_live(UpdateTimeToLiveRequest {
        table_name: "TestTable".to_string(),
        time_to_live_specification: TimeToLiveSpecification {
            attribute_name: "".to_string(),
            enabled: true,
        },
    });

    let err = result.unwrap_err();
    let err_str = err.to_string();
    assert!(
        err_str.contains("timeToLiveSpecification.attributeName"),
        "Expected attributeName validation error, got: {}",
        err_str
    );
}

/// The shard ID DescribeStream returns for a stream.
fn shard_id(db: &Database, stream_arn: String) -> String {
    let req: DescribeStreamRequest =
        serde_json::from_value(serde_json::json!({"StreamArn": stream_arn})).unwrap();
    db.describe_stream(req).unwrap().stream_description.shards[0]
        .shard_id
        .clone()
}
