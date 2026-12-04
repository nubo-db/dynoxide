//! DynamoDB Streams integration tests.

use dynoxide::Database;
use dynoxide::types::AttributeValue;
use serde_json::json;

fn create_stream_table(db: &Database, name: &str, view_type: &str) {
    let req: serde_json::Value = json!({
        "TableName": name,
        "BillingMode": "PAY_PER_REQUEST",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "StreamSpecification": {
            "StreamEnabled": true,
            "StreamViewType": view_type
        }
    });
    let create_req = serde_json::from_value(req).unwrap();
    db.create_table(create_req).unwrap();
}

fn create_table_no_stream(db: &Database, name: &str) {
    let req: serde_json::Value = json!({
        "TableName": name,
        "BillingMode": "PAY_PER_REQUEST",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}]
    });
    let create_req = serde_json::from_value(req).unwrap();
    db.create_table(create_req).unwrap();
}

fn put_item(db: &Database, table: &str, pk: &str, val: &str) {
    let req: serde_json::Value = json!({
        "TableName": table,
        "Item": {"pk": {"S": pk}, "val": {"S": val}}
    });
    let put_req = serde_json::from_value(req).unwrap();
    db.put_item(put_req).unwrap();
}

/// The ARN of a table's latest stream. ListStreams lists a table's streams
/// newest first.
fn get_stream_arn(db: &Database, table: &str) -> String {
    let req: serde_json::Value = json!({"TableName": table});
    let list_req = serde_json::from_value(req).unwrap();
    let resp = db.list_streams(list_req).unwrap();
    resp.streams.first().unwrap().stream_arn.clone()
}

/// Make the file at `path` look as a release before Dynoxide 1.9.0 left it,
/// once `changes` have been made to it: with no record of a table's streams
/// but what `_tables` holds, at schema version 13. The next open records each
/// table's stream from `_tables`.
fn as_a_file_from_before_stream_history(path: &str, changes: &str) {
    rusqlite::Connection::open(path)
        .unwrap()
        .execute_batch(&format!(
            "{changes}
             DROP TABLE \"_dynoxide::streams\";
             UPDATE _config SET value = '13' WHERE key = 'schema_version';"
        ))
        .unwrap();
}

fn get_trim_horizon_iterator(db: &Database, stream_arn: &str, shard_id: &str) -> String {
    let req: serde_json::Value = json!({
        "StreamArn": stream_arn,
        "ShardId": shard_id,
        "ShardIteratorType": "TRIM_HORIZON"
    });
    let iter_req = serde_json::from_value(req).unwrap();
    let resp = db.get_shard_iterator(iter_req).unwrap();
    resp.shard_iterator.unwrap()
}

fn get_records(
    db: &Database,
    iterator: &str,
) -> dynoxide::actions::get_records::GetRecordsResponse {
    let req: serde_json::Value = json!({"ShardIterator": iterator});
    let rec_req = serde_json::from_value(req).unwrap();
    db.get_records(rec_req).unwrap()
}

// ------------------------------------------------------------------
// Tests
// ------------------------------------------------------------------

#[test]
fn test_stream_enabled_on_create() {
    let db = Database::memory().unwrap();
    create_stream_table(&db, "StreamTable", "NEW_AND_OLD_IMAGES");

    let req: serde_json::Value = json!({});
    let list_req = serde_json::from_value(req).unwrap();
    let resp = db.list_streams(list_req).unwrap();

    assert_eq!(resp.streams.len(), 1);
    assert_eq!(resp.streams[0].table_name, "StreamTable");
    assert!(resp.streams[0].stream_arn.contains("StreamTable"));
}

#[test]
fn test_put_item_generates_insert_record() {
    let db = Database::memory().unwrap();
    create_stream_table(&db, "Table1", "NEW_AND_OLD_IMAGES");
    put_item(&db, "Table1", "key1", "value1");

    let arn = get_stream_arn(&db, "Table1");

    // Describe stream to get shard
    let req: serde_json::Value = json!({"StreamArn": &arn});
    let desc_req = serde_json::from_value(req).unwrap();
    let desc = db.describe_stream(desc_req).unwrap();
    let shard_id = &desc.stream_description.shards[0].shard_id;

    let iterator = get_trim_horizon_iterator(&db, &arn, shard_id);
    let resp = get_records(&db, &iterator);

    assert_eq!(resp.records.len(), 1);
    assert_eq!(resp.records[0].event_name, "INSERT");
    assert!(resp.records[0].dynamodb.new_image.is_some());
    assert!(resp.records[0].dynamodb.old_image.is_none());

    let new_image = resp.records[0].dynamodb.new_image.as_ref().unwrap();
    assert!(matches!(new_image.get("val"), Some(AttributeValue::S(s)) if s == "value1"));
}

#[test]
fn test_put_item_replace_generates_modify_record() {
    let db = Database::memory().unwrap();
    create_stream_table(&db, "Table1", "NEW_AND_OLD_IMAGES");
    put_item(&db, "Table1", "key1", "old_value");
    put_item(&db, "Table1", "key1", "new_value");

    let arn = get_stream_arn(&db, "Table1");
    let req: serde_json::Value = json!({"StreamArn": &arn});
    let desc_req = serde_json::from_value(req).unwrap();
    let desc = db.describe_stream(desc_req).unwrap();
    let shard_id = &desc.stream_description.shards[0].shard_id;

    let iterator = get_trim_horizon_iterator(&db, &arn, shard_id);
    let resp = get_records(&db, &iterator);

    assert_eq!(resp.records.len(), 2);
    assert_eq!(resp.records[0].event_name, "INSERT");
    assert_eq!(resp.records[1].event_name, "MODIFY");

    let old_image = resp.records[1].dynamodb.old_image.as_ref().unwrap();
    assert!(matches!(old_image.get("val"), Some(AttributeValue::S(s)) if s == "old_value"));
    let new_image = resp.records[1].dynamodb.new_image.as_ref().unwrap();
    assert!(matches!(new_image.get("val"), Some(AttributeValue::S(s)) if s == "new_value"));
}

#[test]
fn test_update_item_generates_modify_record() {
    let db = Database::memory().unwrap();
    create_stream_table(&db, "Table1", "NEW_AND_OLD_IMAGES");
    put_item(&db, "Table1", "key1", "before");

    // Update the item
    let req: serde_json::Value = json!({
        "TableName": "Table1",
        "Key": {"pk": {"S": "key1"}},
        "UpdateExpression": "SET val = :v",
        "ExpressionAttributeValues": {":v": {"S": "after"}}
    });
    let update_req = serde_json::from_value(req).unwrap();
    db.update_item(update_req).unwrap();

    let arn = get_stream_arn(&db, "Table1");
    let req: serde_json::Value = json!({"StreamArn": &arn});
    let desc_req = serde_json::from_value(req).unwrap();
    let desc = db.describe_stream(desc_req).unwrap();
    let shard_id = &desc.stream_description.shards[0].shard_id;

    let iterator = get_trim_horizon_iterator(&db, &arn, shard_id);
    let resp = get_records(&db, &iterator);

    // INSERT from put_item + MODIFY from update_item
    assert_eq!(resp.records.len(), 2);
    assert_eq!(resp.records[1].event_name, "MODIFY");
}

#[test]
fn test_delete_item_generates_remove_record() {
    let db = Database::memory().unwrap();
    create_stream_table(&db, "Table1", "NEW_AND_OLD_IMAGES");
    put_item(&db, "Table1", "key1", "doomed");

    let req: serde_json::Value = json!({
        "TableName": "Table1",
        "Key": {"pk": {"S": "key1"}}
    });
    let del_req = serde_json::from_value(req).unwrap();
    db.delete_item(del_req).unwrap();

    let arn = get_stream_arn(&db, "Table1");
    let req: serde_json::Value = json!({"StreamArn": &arn});
    let desc_req = serde_json::from_value(req).unwrap();
    let desc = db.describe_stream(desc_req).unwrap();
    let shard_id = &desc.stream_description.shards[0].shard_id;

    let iterator = get_trim_horizon_iterator(&db, &arn, shard_id);
    let resp = get_records(&db, &iterator);

    assert_eq!(resp.records.len(), 2);
    assert_eq!(resp.records[1].event_name, "REMOVE");
    assert!(resp.records[1].dynamodb.old_image.is_some());
    assert!(resp.records[1].dynamodb.new_image.is_none());
}

#[test]
fn test_keys_only_view_type() {
    let db = Database::memory().unwrap();
    create_stream_table(&db, "Table1", "KEYS_ONLY");
    put_item(&db, "Table1", "key1", "value1");

    let arn = get_stream_arn(&db, "Table1");
    let req: serde_json::Value = json!({"StreamArn": &arn});
    let desc_req = serde_json::from_value(req).unwrap();
    let desc = db.describe_stream(desc_req).unwrap();
    let shard_id = &desc.stream_description.shards[0].shard_id;

    let iterator = get_trim_horizon_iterator(&db, &arn, shard_id);
    let resp = get_records(&db, &iterator);

    assert_eq!(resp.records.len(), 1);
    // KEYS_ONLY: no new_image or old_image
    assert!(resp.records[0].dynamodb.new_image.is_none());
    assert!(resp.records[0].dynamodb.old_image.is_none());
    // But keys are always present
    assert!(resp.records[0].dynamodb.keys.contains_key("pk"));
}

#[test]
fn test_new_image_view_type() {
    let db = Database::memory().unwrap();
    create_stream_table(&db, "Table1", "NEW_IMAGE");
    put_item(&db, "Table1", "key1", "value1");

    let arn = get_stream_arn(&db, "Table1");
    let req: serde_json::Value = json!({"StreamArn": &arn});
    let desc_req = serde_json::from_value(req).unwrap();
    let desc = db.describe_stream(desc_req).unwrap();
    let shard_id = &desc.stream_description.shards[0].shard_id;

    let iterator = get_trim_horizon_iterator(&db, &arn, shard_id);
    let resp = get_records(&db, &iterator);

    assert_eq!(resp.records.len(), 1);
    assert!(resp.records[0].dynamodb.new_image.is_some());
    assert!(resp.records[0].dynamodb.old_image.is_none());
}

#[test]
fn test_old_image_view_type() {
    let db = Database::memory().unwrap();
    create_stream_table(&db, "Table1", "OLD_IMAGE");
    put_item(&db, "Table1", "key1", "old_val");
    put_item(&db, "Table1", "key1", "new_val");

    let arn = get_stream_arn(&db, "Table1");
    let req: serde_json::Value = json!({"StreamArn": &arn});
    let desc_req = serde_json::from_value(req).unwrap();
    let desc = db.describe_stream(desc_req).unwrap();
    let shard_id = &desc.stream_description.shards[0].shard_id;

    let iterator = get_trim_horizon_iterator(&db, &arn, shard_id);
    let resp = get_records(&db, &iterator);

    // INSERT has no old image, MODIFY has old image
    assert_eq!(resp.records.len(), 2);
    assert!(resp.records[0].dynamodb.old_image.is_none()); // INSERT has no old
    assert!(resp.records[0].dynamodb.new_image.is_none()); // OLD_IMAGE doesn't include new
    assert!(resp.records[1].dynamodb.old_image.is_some()); // MODIFY has old
    assert!(resp.records[1].dynamodb.new_image.is_none()); // OLD_IMAGE doesn't include new
}

#[test]
fn test_list_streams_returns_only_stream_enabled() {
    let db = Database::memory().unwrap();
    create_stream_table(&db, "StreamTable", "NEW_IMAGE");
    create_table_no_stream(&db, "NoStreamTable");

    let req: serde_json::Value = json!({});
    let list_req = serde_json::from_value(req).unwrap();
    let resp = db.list_streams(list_req).unwrap();

    assert_eq!(resp.streams.len(), 1);
    assert_eq!(resp.streams[0].table_name, "StreamTable");
}

#[test]
fn test_list_streams_filter_by_table() {
    let db = Database::memory().unwrap();
    create_stream_table(&db, "Table1", "NEW_IMAGE");
    create_stream_table(&db, "Table2", "NEW_IMAGE");

    let req: serde_json::Value = json!({"TableName": "Table1"});
    let list_req = serde_json::from_value(req).unwrap();
    let resp = db.list_streams(list_req).unwrap();

    assert_eq!(resp.streams.len(), 1);
    assert_eq!(resp.streams[0].table_name, "Table1");
}

#[test]
fn test_describe_stream_returns_correct_metadata() {
    let db = Database::memory().unwrap();
    create_stream_table(&db, "Table1", "NEW_AND_OLD_IMAGES");

    let arn = get_stream_arn(&db, "Table1");
    let req: serde_json::Value = json!({"StreamArn": &arn});
    let desc_req = serde_json::from_value(req).unwrap();
    let desc = db.describe_stream(desc_req).unwrap();

    assert_eq!(desc.stream_description.table_name, "Table1");
    assert_eq!(desc.stream_description.stream_status, "ENABLED");
    assert_eq!(
        desc.stream_description.stream_view_type,
        "NEW_AND_OLD_IMAGES"
    );
    assert_eq!(desc.stream_description.shards.len(), 1);
}

#[test]
fn test_get_shard_iterator_trim_horizon() {
    let db = Database::memory().unwrap();
    create_stream_table(&db, "Table1", "NEW_IMAGE");
    put_item(&db, "Table1", "a", "1");
    put_item(&db, "Table1", "b", "2");

    let arn = get_stream_arn(&db, "Table1");
    let req: serde_json::Value = json!({"StreamArn": &arn});
    let desc_req = serde_json::from_value(req).unwrap();
    let desc = db.describe_stream(desc_req).unwrap();
    let shard_id = &desc.stream_description.shards[0].shard_id;

    let iterator = get_trim_horizon_iterator(&db, &arn, shard_id);
    let resp = get_records(&db, &iterator);

    // TRIM_HORIZON reads from beginning
    assert_eq!(resp.records.len(), 2);
}

#[test]
fn test_get_shard_iterator_latest() {
    let db = Database::memory().unwrap();
    create_stream_table(&db, "Table1", "NEW_IMAGE");
    put_item(&db, "Table1", "a", "1");

    let arn = get_stream_arn(&db, "Table1");
    let req: serde_json::Value = json!({"StreamArn": &arn});
    let desc_req = serde_json::from_value(req).unwrap();
    let desc = db.describe_stream(desc_req).unwrap();
    let shard_id = &desc.stream_description.shards[0].shard_id;

    // Get LATEST iterator (after existing records)
    let req: serde_json::Value = json!({
        "StreamArn": &arn,
        "ShardId": shard_id,
        "ShardIteratorType": "LATEST"
    });
    let iter_req = serde_json::from_value(req).unwrap();
    let iter = db
        .get_shard_iterator(iter_req)
        .unwrap()
        .shard_iterator
        .unwrap();

    // No new records since LATEST
    let resp = get_records(&db, &iter);
    assert_eq!(resp.records.len(), 0);

    // Now add a new item
    put_item(&db, "Table1", "b", "2");

    // Use the next iterator to read new records
    let resp2 = get_records(&db, resp.next_shard_iterator.as_ref().unwrap());
    assert_eq!(resp2.records.len(), 1);
    assert_eq!(resp2.records[0].event_name, "INSERT");
}

#[test]
fn test_get_records_pagination() {
    let db = Database::memory().unwrap();
    create_stream_table(&db, "Table1", "NEW_IMAGE");

    for i in 0..5 {
        put_item(&db, "Table1", &format!("key{i}"), &format!("val{i}"));
    }

    let arn = get_stream_arn(&db, "Table1");
    let req: serde_json::Value = json!({"StreamArn": &arn});
    let desc_req = serde_json::from_value(req).unwrap();
    let desc = db.describe_stream(desc_req).unwrap();
    let shard_id = &desc.stream_description.shards[0].shard_id;

    let iterator = get_trim_horizon_iterator(&db, &arn, shard_id);

    // Read with limit of 2
    let req: serde_json::Value = json!({"ShardIterator": &iterator, "Limit": 2});
    let rec_req = serde_json::from_value(req).unwrap();
    let resp = db.get_records(rec_req).unwrap();
    assert_eq!(resp.records.len(), 2);

    // Use NextShardIterator to get more
    let next = resp.next_shard_iterator.unwrap();
    let req: serde_json::Value = json!({"ShardIterator": &next, "Limit": 2});
    let rec_req = serde_json::from_value(req).unwrap();
    let resp2 = db.get_records(rec_req).unwrap();
    assert_eq!(resp2.records.len(), 2);

    // Get remaining
    let next2 = resp2.next_shard_iterator.unwrap();
    let resp3 = get_records(&db, &next2);
    assert_eq!(resp3.records.len(), 1);
}

#[test]
fn test_batch_write_generates_stream_records() {
    let db = Database::memory().unwrap();
    create_stream_table(&db, "Table1", "NEW_IMAGE");

    let req: serde_json::Value = json!({
        "RequestItems": {
            "Table1": [
                {"PutRequest": {"Item": {"pk": {"S": "a"}, "val": {"S": "1"}}}},
                {"PutRequest": {"Item": {"pk": {"S": "b"}, "val": {"S": "2"}}}}
            ]
        }
    });
    let batch_req = serde_json::from_value(req).unwrap();
    db.batch_write_item(batch_req).unwrap();

    let arn = get_stream_arn(&db, "Table1");
    let req: serde_json::Value = json!({"StreamArn": &arn});
    let desc_req = serde_json::from_value(req).unwrap();
    let desc = db.describe_stream(desc_req).unwrap();
    let shard_id = &desc.stream_description.shards[0].shard_id;

    let iterator = get_trim_horizon_iterator(&db, &arn, shard_id);
    let resp = get_records(&db, &iterator);

    assert_eq!(resp.records.len(), 2);
    assert!(resp.records.iter().all(|r| r.event_name == "INSERT"));
}

#[test]
fn test_transact_write_generates_stream_records() {
    let db = Database::memory().unwrap();
    create_stream_table(&db, "Table1", "NEW_AND_OLD_IMAGES");
    put_item(&db, "Table1", "existing", "old_val");

    let req: serde_json::Value = json!({
        "TransactItems": [
            {"Put": {"TableName": "Table1", "Item": {"pk": {"S": "new_item"}, "val": {"S": "created"}}}},
            {"Delete": {"TableName": "Table1", "Key": {"pk": {"S": "existing"}}}}
        ]
    });
    let transact_req = serde_json::from_value(req).unwrap();
    db.transact_write_items(transact_req).unwrap();

    let arn = get_stream_arn(&db, "Table1");
    let req: serde_json::Value = json!({"StreamArn": &arn});
    let desc_req = serde_json::from_value(req).unwrap();
    let desc = db.describe_stream(desc_req).unwrap();
    let shard_id = &desc.stream_description.shards[0].shard_id;

    let iterator = get_trim_horizon_iterator(&db, &arn, shard_id);
    let resp = get_records(&db, &iterator);

    // 1 INSERT (initial put_item) + 1 INSERT (transact put) + 1 REMOVE (transact delete)
    assert_eq!(resp.records.len(), 3);
    assert_eq!(resp.records[0].event_name, "INSERT"); // initial put
    assert_eq!(resp.records[1].event_name, "INSERT"); // transact put
    assert_eq!(resp.records[2].event_name, "REMOVE"); // transact delete

    // Each transact record carries its own eventID, shaped as DynamoDB's.
    for record in &resp.records[1..] {
        assert_aws_event_id(&record.event_id);
    }
    assert_ne!(resp.records[1].event_id, resp.records[2].event_id);
}

fn assert_aws_event_id(id: &str) {
    assert_eq!(id.len(), 32, "eventID {id} should be 32 hex digits");
    assert!(
        id.chars().all(|c| matches!(c, '0'..='9' | 'a'..='f')),
        "eventID {id} should be lowercase hex"
    );
}

#[test]
fn test_no_stream_records_when_disabled() {
    let db = Database::memory().unwrap();
    create_table_no_stream(&db, "Table1");
    put_item(&db, "Table1", "a", "1");

    // No streams should be listed
    let req: serde_json::Value = json!({});
    let list_req = serde_json::from_value(req).unwrap();
    let resp = db.list_streams(list_req).unwrap();
    assert_eq!(resp.streams.len(), 0);
}

#[test]
fn test_records_ordered_by_sequence_number() {
    let db = Database::memory().unwrap();
    create_stream_table(&db, "Table1", "NEW_IMAGE");

    for i in 0..10 {
        put_item(&db, "Table1", &format!("key{i}"), &format!("val{i}"));
    }

    let arn = get_stream_arn(&db, "Table1");
    let req: serde_json::Value = json!({"StreamArn": &arn});
    let desc_req = serde_json::from_value(req).unwrap();
    let desc = db.describe_stream(desc_req).unwrap();
    let shard_id = &desc.stream_description.shards[0].shard_id;

    let iterator = get_trim_horizon_iterator(&db, &arn, shard_id);
    let resp = get_records(&db, &iterator);

    assert_eq!(resp.records.len(), 10);

    // Verify monotonically increasing sequence numbers
    let mut prev_seq: u128 = 0;
    for record in &resp.records {
        let seq: u128 = record.dynamodb.sequence_number.parse().unwrap();
        assert!(
            seq > prev_seq,
            "sequence numbers should be monotonically increasing"
        );
        prev_seq = seq;
    }
}

#[test]
fn describe_table_includes_stream_specification() {
    let db = Database::memory().unwrap();
    create_stream_table(&db, "StreamTable", "NEW_AND_OLD_IMAGES");

    let req: serde_json::Value = json!({"TableName": "StreamTable"});
    let describe_req = serde_json::from_value(req).unwrap();
    let resp = db.describe_table(describe_req).unwrap();

    // Serialise the response to JSON so we can inspect the StreamSpecification field
    let resp_json = serde_json::to_value(&resp).unwrap();
    let table = &resp_json["Table"];

    let stream_spec = &table["StreamSpecification"];
    assert!(
        !stream_spec.is_null(),
        "StreamSpecification should be present for a stream-enabled table"
    );
    assert_eq!(stream_spec["StreamEnabled"], true);
    assert_eq!(stream_spec["StreamViewType"], "NEW_AND_OLD_IMAGES");
}

#[test]
fn describe_table_omits_stream_specification_when_disabled() {
    let db = Database::memory().unwrap();
    create_table_no_stream(&db, "NoStreamTable");

    let req: serde_json::Value = json!({"TableName": "NoStreamTable"});
    let describe_req = serde_json::from_value(req).unwrap();
    let resp = db.describe_table(describe_req).unwrap();

    let resp_json = serde_json::to_value(&resp).unwrap();
    let table = &resp_json["Table"];

    assert!(
        table.get("StreamSpecification").is_none() || table["StreamSpecification"].is_null(),
        "StreamSpecification should be absent for a non-stream table"
    );
}

// ------------------------------------------------------------------
// eventID and SequenceNumber identity
// ------------------------------------------------------------------

fn shard_iterator(db: &Database, table: &str, kind: &str, seq: Option<&str>) -> String {
    let arn = get_stream_arn(db, table);
    let mut req = json!({
        "StreamArn": &arn,
        "ShardId": described_shard_id(db, table),
        "ShardIteratorType": kind
    });
    if let Some(seq) = seq {
        req["SequenceNumber"] = json!(seq);
    }
    let iter_req = serde_json::from_value(req).unwrap();
    db.get_shard_iterator(iter_req)
        .unwrap()
        .shard_iterator
        .unwrap()
}

fn all_records(db: &Database, table: &str) -> Vec<dynoxide::actions::get_records::Record> {
    get_records(db, &shard_iterator(db, table, "TRIM_HORIZON", None)).records
}

fn event_ids(db: &Database, table: &str) -> Vec<String> {
    all_records(db, table)
        .into_iter()
        .map(|r| r.event_id)
        .collect()
}

fn sequence_numbers(db: &Database, table: &str) -> Vec<String> {
    all_records(db, table)
        .into_iter()
        .map(|r| r.dynamodb.sequence_number)
        .collect()
}

fn delete_item(db: &Database, table: &str, pk: &str) {
    let req = json!({"TableName": table, "Key": {"pk": {"S": pk}}});
    db.delete_item(serde_json::from_value(req).unwrap())
        .unwrap();
}

#[test]
fn event_ids_are_unique_and_aws_shaped() {
    let db = Database::memory().unwrap();
    create_stream_table(&db, "Evt", "NEW_AND_OLD_IMAGES");
    for i in 0..10 {
        put_item(&db, "Evt", &format!("k{i}"), "a");
        put_item(&db, "Evt", &format!("k{i}"), "b");
        delete_item(&db, "Evt", &format!("k{i}"));
    }

    let ids = event_ids(&db, "Evt");
    assert_eq!(ids.len(), 30);
    for id in &ids {
        assert_eq!(id.len(), 32, "eventID {id} should be 32 hex digits");
        assert!(
            id.chars().all(|c| matches!(c, '0'..='9' | 'a'..='f')),
            "eventID {id} should be lowercase hex"
        );
    }
    let distinct: std::collections::HashSet<_> = ids.iter().collect();
    assert_eq!(distinct.len(), ids.len(), "eventIDs should be unique");
}

#[test]
fn rereading_a_record_returns_the_same_event_id() {
    let db = Database::memory().unwrap();
    create_stream_table(&db, "Evt", "NEW_IMAGE");
    for i in 0..3 {
        put_item(&db, "Evt", &format!("k{i}"), "v");
    }
    let first = event_ids(&db, "Evt");
    assert_eq!(first.len(), 3);
    assert_eq!(event_ids(&db, "Evt"), first);

    // A record read at its own sequence number carries the same id.
    let seq = sequence_numbers(&db, "Evt")[1].clone();
    let at = get_records(
        &db,
        &shard_iterator(&db, "Evt", "AT_SEQUENCE_NUMBER", Some(&seq)),
    );
    assert_eq!(at.records[0].event_id, first[1]);
}

#[test]
fn a_reopened_database_returns_the_same_event_ids() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("streams.db");
    let path = path.to_str().unwrap();
    let (ids, seqs) = {
        let db = Database::new(path).unwrap();
        create_stream_table(&db, "Evt", "NEW_IMAGE");
        put_item(&db, "Evt", "a", "1");
        put_item(&db, "Evt", "b", "2");
        (event_ids(&db, "Evt"), sequence_numbers(&db, "Evt"))
    };
    let db = Database::new(path).unwrap();
    assert_eq!(event_ids(&db, "Evt"), ids);
    assert_eq!(sequence_numbers(&db, "Evt"), seqs);
}

#[test]
fn a_fresh_database_reuses_no_event_id_or_sequence_number() {
    let session = || {
        let db = Database::memory().unwrap();
        create_stream_table(&db, "Evt", "NEW_IMAGE");
        for i in 0..3 {
            put_item(&db, "Evt", &format!("k{i}"), "v");
        }
        (event_ids(&db, "Evt"), sequence_numbers(&db, "Evt"))
    };
    let (ids1, seqs1) = session();
    let (ids2, seqs2) = session();

    assert!(
        ids2.iter().all(|id| !ids1.contains(id)),
        "a new session reissued an eventID: {ids1:?} then {ids2:?}"
    );
    let last1: u128 = seqs1.last().unwrap().parse().unwrap();
    let first2: u128 = seqs2.first().unwrap().parse().unwrap();
    assert!(
        first2 > last1,
        "a new session's sequence numbers should follow the last one's: {seqs1:?} then {seqs2:?}"
    );
}

#[test]
fn sequence_numbers_are_aws_shaped_and_drive_every_iterator_type() {
    let db = Database::memory().unwrap();
    create_stream_table(&db, "Evt", "NEW_IMAGE");
    for i in 0..5 {
        put_item(&db, "Evt", &format!("k{i}"), "v");
    }

    let seqs = sequence_numbers(&db, "Evt");
    assert_eq!(seqs.len(), 5);
    for seq in &seqs {
        assert!(
            seq.len() >= 21 && seq.len() <= 40 && seq.chars().all(|c| c.is_ascii_digit()),
            "SequenceNumber {seq} should be 21 to 40 digits"
        );
    }
    let mut sorted = seqs.clone();
    sorted.sort();
    assert_eq!(sorted, seqs, "string order should match write order");

    let keys = |resp: dynoxide::actions::get_records::GetRecordsResponse| -> Vec<String> {
        resp.records
            .iter()
            .map(|r| match r.dynamodb.keys.get("pk") {
                Some(AttributeValue::S(s)) => s.clone(),
                other => panic!("unexpected key {other:?}"),
            })
            .collect()
    };
    let at = shard_iterator(&db, "Evt", "AT_SEQUENCE_NUMBER", Some(&seqs[2]));
    assert_eq!(keys(get_records(&db, &at)), ["k2", "k3", "k4"]);
    let after = shard_iterator(&db, "Evt", "AFTER_SEQUENCE_NUMBER", Some(&seqs[2]));
    assert_eq!(keys(get_records(&db, &after)), ["k3", "k4"]);
    let horizon = shard_iterator(&db, "Evt", "TRIM_HORIZON", None);
    assert_eq!(keys(get_records(&db, &horizon)).len(), 5);

    let latest = shard_iterator(&db, "Evt", "LATEST", None);
    let resp = get_records(&db, &latest);
    assert!(resp.records.is_empty());
    put_item(&db, "Evt", "k5", "v");
    let next = resp.next_shard_iterator.unwrap();
    assert_eq!(keys(get_records(&db, &next)), ["k5"]);

    // A NextShardIterator resumes after the page it ends.
    let paged = get_records(&db, &after);
    let resume = paged.next_shard_iterator.clone().unwrap();
    assert_eq!(keys(paged), ["k3", "k4", "k5"]);
    assert!(get_records(&db, &resume).records.is_empty());

    let arn = get_stream_arn(&db, "Evt");
    let desc = db
        .describe_stream(serde_json::from_value(json!({"StreamArn": &arn})).unwrap())
        .unwrap();
    // An open shard starts before its first record and has no end
    // (eu-west-2, 29 November 2026).
    let range = &desc.stream_description.shards[0].sequence_number_range;
    let seqs = sequence_numbers(&db, "Evt");
    let start = range.starting_sequence_number.as_ref().unwrap();
    assert!(
        start.len() == 21 && start.chars().all(|c| c.is_ascii_digit()),
        "{start}"
    );
    assert!(start < seqs.first().unwrap(), "{start} against {seqs:?}");
    assert_eq!(range.ending_sequence_number, None);
}

fn record_keys(resp: &dynoxide::actions::get_records::GetRecordsResponse) -> Vec<String> {
    resp.records
        .iter()
        .map(|r| match r.dynamodb.keys.get("pk") {
            Some(AttributeValue::S(s)) => s.clone(),
            other => panic!("unexpected key {other:?}"),
        })
        .collect()
}

/// A database file whose two stream records carry the short sequence numbers
/// 1 and 2 and predate the `event_id` column, as an earlier build wrote them.
/// That build kept no table describing each stream either, so the file has
/// none.
fn write_legacy_stream_file(path: &str) {
    {
        let db = Database::new(path).unwrap();
        create_stream_table(&db, "Evt", "NEW_IMAGE");
        put_item(&db, "Evt", "k0", "v");
        put_item(&db, "Evt", "k1", "v");
    }
    as_a_file_from_before_stream_history(
        path,
        "UPDATE _stream_records SET sequence_number = CASE
             WHEN json_extract(keys_json, '$.pk.S') = 'k0' THEN '1' ELSE '2' END;
         ALTER TABLE _stream_records DROP COLUMN event_id;",
    );
}

#[test]
fn records_from_an_earlier_build_keep_their_ids_and_order_beside_new_ones() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("legacy.db");
    let path = path.to_str().unwrap();
    write_legacy_stream_file(path);

    let db = Database::new(path).unwrap();
    put_item(&db, "Evt", "k2", "v");
    put_item(&db, "Evt", "k3", "v");

    // Old records keep the eventID they always reported; new ones are random.
    let records = all_records(&db, "Evt");
    let ids: Vec<&str> = records.iter().map(|r| r.event_id.as_str()).collect();
    assert_eq!(&ids[..2], ["1", "2"]);
    for id in &ids[2..] {
        assert_aws_event_id(id);
    }

    // Write order holds across both kinds, as numbers and as strings.
    let horizon = get_records(&db, &shard_iterator(&db, "Evt", "TRIM_HORIZON", None));
    assert_eq!(record_keys(&horizon), ["k0", "k1", "k2", "k3"]);
    let seqs = sequence_numbers(&db, "Evt");
    assert_eq!(
        &seqs[..2],
        ["100000000000000000001", "100000000000000000002"]
    );
    let mut sorted = seqs.clone();
    sorted.sort();
    assert_eq!(sorted, seqs);

    let arn = get_stream_arn(&db, "Evt");
    let desc = db
        .describe_stream(serde_json::from_value(json!({"StreamArn": &arn})).unwrap())
        .unwrap();
    // The shard starts just before the oldest record the earlier build wrote
    // to it, so it still holds them all, and being open it has no end.
    let range = &desc.stream_description.shards[0].sequence_number_range;
    assert_eq!(
        range.starting_sequence_number.as_deref(),
        Some("100000000000000000000")
    );
    assert_eq!(range.ending_sequence_number, None);

    let at = shard_iterator(&db, "Evt", "AT_SEQUENCE_NUMBER", Some(&seqs[1]));
    assert_eq!(record_keys(&get_records(&db, &at)), ["k1", "k2", "k3"]);
    let after = shard_iterator(&db, "Evt", "AFTER_SEQUENCE_NUMBER", Some(&seqs[0]));
    assert_eq!(record_keys(&get_records(&db, &after)), ["k1", "k2", "k3"]);
    // A short number a client kept from the earlier build is refused on length.
    assert!(shard_iterator_error(&db, "AT_SEQUENCE_NUMBER", Some("2")).contains("length"));
    let after = shard_iterator(&db, "Evt", "AFTER_SEQUENCE_NUMBER", Some(&seqs[1]));
    assert_eq!(record_keys(&get_records(&db, &after)), ["k2", "k3"]);

    let latest = get_records(&db, &shard_iterator(&db, "Evt", "LATEST", None));
    assert!(latest.records.is_empty());
    put_item(&db, "Evt", "k4", "v");
    let next = latest.next_shard_iterator.unwrap();
    assert_eq!(record_keys(&get_records(&db, &next)), ["k4"]);

    // Reopening leaves every eventID as it was.
    drop(db);
    let db = Database::new(path).unwrap();
    let reread: Vec<String> = all_records(&db, "Evt")
        .into_iter()
        .map(|r| r.event_id)
        .collect();
    assert_eq!(&reread[..4], ids);

    // A record an earlier build writes to the file later, with no eventID,
    // reports its stored sequence number, as the backfill would have stored.
    drop(db);
    rusqlite::Connection::open(path)
        .unwrap()
        .execute_batch("UPDATE _stream_records SET event_id = NULL WHERE sequence_number = '2'")
        .unwrap();
    let db = Database::new(path).unwrap();
    assert_eq!(all_records(&db, "Evt")[1].event_id, "2");
}

// Uses the shard ID form 1.8.0 returned, which GetShardIterator still accepts.
fn shard_iterator_error(db: &Database, kind: &str, seq: Option<&str>) -> String {
    let mut req = json!({
        "StreamArn": get_stream_arn(db, "Evt"),
        "ShardId": "shardId-00000001-Evt",
        "ShardIteratorType": kind
    });
    if let Some(seq) = seq {
        req["SequenceNumber"] = json!(seq);
    }
    match db.get_shard_iterator(serde_json::from_value(req).unwrap()) {
        Err(dynoxide::DynoxideError::ValidationException(msg)) => msg,
        other => panic!("{kind} with {seq:?}: {other:?}"),
    }
}

#[test]
fn a_missing_or_invalid_sequence_number_is_refused_as_dynamodb_does() {
    let db = Database::memory().unwrap();
    create_stream_table(&db, "Evt", "NEW_IMAGE");
    put_item(&db, "Evt", "k0", "v");

    let too_short = "1 validation error detected: Value at 'sequenceNumber' failed to \
                     satisfy constraint: Member must have length greater than or equal to 21";
    let too_long = "1 validation error detected: Value at 'sequenceNumber' failed to \
                    satisfy constraint: Member must have length less than or equal to 40";
    let unusable = "Invalid SequenceNumber for the shard";
    let forty_nines = "9".repeat(40);
    for kind in ["AT_SEQUENCE_NUMBER", "AFTER_SEQUENCE_NUMBER"] {
        let cases = [
            (
                None,
                "One or more parameter values were invalid: SequenceNumber cannot be null",
            ),
            (Some(""), too_short),
            (Some("5"), too_short),
            (Some("12345678901234567890"), too_short),
            (Some("99999999999999999999999999999999999999999"), too_long),
            (Some("abcdefghijklmnopqrstu"), unusable),
            (Some("-100000000000000000001"), unusable),
            (Some("000000000000000000000"), unusable),
            (Some(forty_nines.as_str()), unusable),
        ];
        for (seq, expected) in cases {
            assert_eq!(
                shard_iterator_error(&db, kind, seq),
                expected,
                "{kind} {seq:?}"
            );
        }
    }

    // A leading `+` on an otherwise valid number is accepted.
    let first = format!("+{}", sequence_numbers(&db, "Evt")[0]);
    let at = shard_iterator(&db, "Evt", "AT_SEQUENCE_NUMBER", Some(&first));
    assert_eq!(record_keys(&get_records(&db, &at)), ["k0"]);
}

#[test]
fn a_sequence_number_on_trim_horizon_or_latest_is_refused() {
    let db = Database::memory().unwrap();
    create_stream_table(&db, "Evt", "NEW_IMAGE");
    put_item(&db, "Evt", "k0", "v");
    let seq = sequence_numbers(&db, "Evt")[0].clone();

    for kind in ["TRIM_HORIZON", "LATEST"] {
        assert_eq!(
            shard_iterator_error(&db, kind, Some(&seq)),
            "One or more parameter values were invalid: \
             SequenceNumber should not be passed for this iterator type"
        );
    }
}

// ------------------------------------------------------------------
// Shard IDs
// ------------------------------------------------------------------

fn described_shard_id(db: &Database, table: &str) -> String {
    let req = json!({"StreamArn": get_stream_arn(db, table)});
    let resp = db
        .describe_stream(serde_json::from_value(req).unwrap())
        .unwrap();
    resp.stream_description.shards[0].shard_id.clone()
}

fn iterator_for(db: &Database, table: &str, shard_id: &str, kind: &str) -> String {
    let req = json!({
        "StreamArn": get_stream_arn(db, table),
        "ShardId": shard_id,
        "ShardIteratorType": kind
    });
    db.get_shard_iterator(serde_json::from_value(req).unwrap())
        .unwrap()
        .shard_iterator
        .unwrap()
}

fn event_names(db: &Database, iterator: &str) -> Vec<String> {
    get_records(db, iterator)
        .records
        .into_iter()
        .map(|r| r.event_name)
        .collect()
}

fn set_stream(db: &Database, table: &str, enabled: bool) {
    let spec = if enabled {
        json!({"StreamEnabled": true, "StreamViewType": "NEW_AND_OLD_IMAGES"})
    } else {
        json!({"StreamEnabled": false})
    };
    let req = json!({"TableName": table, "StreamSpecification": spec});
    db.update_table(serde_json::from_value(req).unwrap())
        .unwrap();
}

/// DynamoDB's shard IDs are `shardId-`, 20 digits, `-` and 8 hex digits, and
/// its API model allows 28 to 65 characters, which SDKs check.
fn assert_aws_shard_id(id: &str) {
    assert_eq!(id.len(), 37, "shard ID {id} should be 37 characters");
    let rest = id
        .strip_prefix("shardId-")
        .unwrap_or_else(|| panic!("{id}"));
    let (digits, hex) = rest.split_at(20);
    assert!(digits.chars().all(|c| c.is_ascii_digit()), "{id}");
    let hex = hex.strip_prefix('-').unwrap_or_else(|| panic!("{id}"));
    assert!(
        hex.len() == 8 && hex.chars().all(|c| matches!(c, '0'..='9' | 'a'..='f')),
        "{id}"
    );
}

#[test]
fn shard_ids_are_aws_shaped_whatever_the_table_name() {
    let db = Database::memory().unwrap();
    let mut ids = std::collections::HashSet::new();
    for len in [3, 10, 11, 48, 49, 255] {
        let name = "t".repeat(len);
        create_stream_table(&db, &name, "NEW_IMAGE");
        let id = described_shard_id(&db, &name);
        assert_aws_shard_id(&id);
        ids.insert(id);
    }
    assert_eq!(ids.len(), 6, "each table's stream should have its own ID");
}

#[test]
fn a_shard_id_carries_the_stream_creation_time() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("streams.db");
    let path = path.to_str().unwrap();
    {
        let db = Database::new(path).unwrap();
        create_stream_table(&db, "Evt", "NEW_IMAGE");
    }
    as_a_file_from_before_stream_history(
        path,
        "UPDATE _tables SET stream_label = '1700000000.123456789' WHERE table_name = 'Evt';",
    );
    let db = Database::new(path).unwrap();
    let id = described_shard_id(&db, "Evt");
    assert_aws_shard_id(&id);
    // The digits are the label's milliseconds. The ID must not change across
    // an upgrade, so the whole value is pinned, hash included.
    assert_eq!(id, "shardId-00000001700000000123-19f27ce2");
}

#[test]
fn the_described_shard_id_reads_the_stream() {
    let db = Database::memory().unwrap();
    create_stream_table(&db, "Evt", "NEW_AND_OLD_IMAGES");
    put_item(&db, "Evt", "a", "1");
    put_item(&db, "Evt", "a", "2");
    delete_item(&db, "Evt", "a");

    let id = described_shard_id(&db, "Evt");
    let names = event_names(&db, &iterator_for(&db, "Evt", &id, "TRIM_HORIZON"));
    assert_eq!(names, ["INSERT", "MODIFY", "REMOVE"]);
}

#[test]
fn the_shard_id_form_from_earlier_releases_still_reads_the_stream() {
    let db = Database::memory().unwrap();
    create_stream_table(&db, "Evt", "NEW_IMAGE");
    put_item(&db, "Evt", "a", "1");
    put_item(&db, "Evt", "b", "2");

    let new_form = iterator_for(&db, "Evt", &described_shard_id(&db, "Evt"), "TRIM_HORIZON");
    let old_form = iterator_for(&db, "Evt", "shardId-00000001-Evt", "TRIM_HORIZON");
    assert_eq!(record_keys(&get_records(&db, &old_form)), ["a", "b"]);
    assert_eq!(
        record_keys(&get_records(&db, &old_form)),
        record_keys(&get_records(&db, &new_form))
    );
}

#[test]
fn latest_with_the_described_shard_id_starts_after_the_last_record() {
    let db = Database::memory().unwrap();
    create_stream_table(&db, "Evt", "NEW_IMAGE");
    put_item(&db, "Evt", "before", "1");

    let id = described_shard_id(&db, "Evt");
    let latest = iterator_for(&db, "Evt", &id, "LATEST");
    put_item(&db, "Evt", "after", "2");
    assert_eq!(record_keys(&get_records(&db, &latest)), ["after"]);
}

#[test]
fn a_shard_id_stays_the_same_for_the_same_stream() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("streams.db");
    let path = path.to_str().unwrap();
    let id = {
        let db = Database::new(path).unwrap();
        create_stream_table(&db, "Evt", "NEW_IMAGE");
        let id = described_shard_id(&db, "Evt");
        assert_eq!(described_shard_id(&db, "Evt"), id);
        id
    };
    let db = Database::new(path).unwrap();
    assert_eq!(described_shard_id(&db, "Evt"), id);
}

#[test]
fn a_new_stream_on_the_same_table_has_a_new_shard_id() {
    let db = Database::memory().unwrap();
    create_stream_table(&db, "Evt", "NEW_IMAGE");
    let first = described_shard_id(&db, "Evt");

    set_stream(&db, "Evt", false);
    set_stream(&db, "Evt", true);
    let reenabled = described_shard_id(&db, "Evt");
    assert_aws_shard_id(&reenabled);
    assert_ne!(reenabled, first);

    let req = json!({"TableName": "Evt"});
    db.delete_table(serde_json::from_value(req).unwrap())
        .unwrap();
    create_stream_table(&db, "Evt", "NEW_IMAGE");
    let recreated = described_shard_id(&db, "Evt");
    assert_ne!(recreated, first);
    assert_ne!(recreated, reenabled);
}

fn shard_not_found(db: &Database, table: &str, shard_id: &str) -> String {
    let req = json!({
        "StreamArn": get_stream_arn(db, table),
        "ShardId": shard_id,
        "ShardIteratorType": "TRIM_HORIZON"
    });
    match db.get_shard_iterator(serde_json::from_value(req).unwrap()) {
        Err(dynoxide::DynoxideError::ResourceNotFoundException(msg)) => msg,
        other => panic!("{shard_id}: {other:?}"),
    }
}

// DynamoDB answers a ShardId the stream doesn't have with this (eu-west-2,
// 26 November 2026), for an ID it never had and for the previous stream's
// shard asked for through the new stream's ARN.
const SHARD_NOT_FOUND: &str = "Requested resource not found: Shard does not exist";

#[test]
fn a_shard_id_the_stream_never_had_is_refused() {
    let db = Database::memory().unwrap();
    create_stream_table(&db, "Evt", "NEW_IMAGE");
    put_item(&db, "Evt", "a", "1");
    create_stream_table(&db, "Other", "NEW_IMAGE");
    put_item(&db, "Other", "b", "1");

    for id in [
        "shardId-00000000000000000000-00000000".to_string(),
        described_shard_id(&db, "Other"),
        "shardId-00000001-Other".to_string(),
    ] {
        assert_eq!(shard_not_found(&db, "Evt", &id), SHARD_NOT_FOUND, "{id}");
    }
}

#[test]
fn an_invalid_request_is_refused_before_its_shard_id_is_looked_up() {
    let db = Database::memory().unwrap();
    create_stream_table(&db, "Evt", "NEW_IMAGE");
    let known = described_shard_id(&db, "Evt");
    let error = |shard_id: &str, kind: &str| {
        let req = json!({
            "StreamArn": get_stream_arn(&db, "Evt"),
            "ShardId": shard_id,
            "ShardIteratorType": kind
        });
        format!(
            "{:?}",
            db.get_shard_iterator(serde_json::from_value(req).unwrap())
                .unwrap_err()
        )
    };
    // The answer for a bad request doesn't depend on whether the shard exists.
    for kind in ["BOGUS", "AT_SEQUENCE_NUMBER", "AFTER_SEQUENCE_NUMBER"] {
        let with_known = error(&known, kind);
        assert!(with_known.contains("ValidationException"), "{with_known}");
        assert_eq!(
            error("shardId-00000000000000000000-00000000", kind),
            with_known,
            "{kind}"
        );
    }
}

#[test]
fn a_shard_id_from_an_earlier_stream_is_refused() {
    let db = Database::memory().unwrap();
    create_stream_table(&db, "Evt", "NEW_IMAGE");
    let old_arn = get_stream_arn(&db, "Evt");
    let old = described_shard_id(&db, "Evt");
    put_item(&db, "Evt", "old", "1");
    set_stream(&db, "Evt", false);
    set_stream(&db, "Evt", true);
    put_item(&db, "Evt", "a", "1");

    // The earlier stream's shard is refused through the new stream's ARN,
    // and reads that stream's own records through its own.
    assert_eq!(shard_not_found(&db, "Evt", &old), SHARD_NOT_FOUND);
    let through_old = |shard_id: &str| {
        let request = json!({
            "StreamArn": old_arn,
            "ShardId": shard_id,
            "ShardIteratorType": "TRIM_HORIZON"
        });
        db.get_shard_iterator(serde_json::from_value(request).unwrap())
    };
    let iterator = through_old(&old).unwrap().shard_iterator.unwrap();
    let page = get_records(&db, &iterator);
    assert_eq!(record_keys(&page), ["old"]);
    assert!(page.next_shard_iterator.is_none());

    let current = iterator_for(&db, "Evt", &described_shard_id(&db, "Evt"), "TRIM_HORIZON");
    assert_eq!(record_keys(&get_records(&db, &current)), ["a"]);

    // The shard ID earlier releases described names no stream in particular,
    // so it reads whichever stream the ARN names, and only that stream's
    // records.
    let stored = iterator_for(&db, "Evt", "shardId-00000001-Evt", "TRIM_HORIZON");
    assert_eq!(record_keys(&get_records(&db, &stored)), ["a"]);
    let iterator = through_old("shardId-00000001-Evt")
        .unwrap()
        .shard_iterator
        .unwrap();
    let page = get_records(&db, &iterator);
    assert_eq!(record_keys(&page), ["old"]);
    assert!(page.next_shard_iterator.is_none());
}

#[test]
fn a_database_file_keeps_its_stored_shard_ids_and_reads_through_the_new_one() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("streams.db");
    let path = path.to_str().unwrap();
    {
        let db = Database::new(path).unwrap();
        create_stream_table(&db, "Evt", "NEW_IMAGE");
        put_item(&db, "Evt", "a", "1");
        put_item(&db, "Evt", "b", "2");
    }

    // Records are stored under the shard ID earlier releases wrote, so a file
    // from one of them needs no upgrade. One record carries the form imports
    // used before 1.5.0.
    let conn = rusqlite::Connection::open(path).unwrap();
    let stored: Vec<String> = conn
        .prepare("SELECT DISTINCT shard_id FROM _stream_records")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(stored, ["shardId-00000001-Evt"]);
    conn.execute_batch(
        "UPDATE _stream_records SET shard_id = 'shardId-Evt-000000' \
         WHERE CAST(sequence_number AS INTEGER) = \
         (SELECT MAX(CAST(sequence_number AS INTEGER)) FROM _stream_records)",
    )
    .unwrap();
    drop(conn);

    let db = Database::new(path).unwrap();
    let id = described_shard_id(&db, "Evt");
    assert_aws_shard_id(&id);
    let current = iterator_for(&db, "Evt", &id, "TRIM_HORIZON");
    assert_eq!(record_keys(&get_records(&db, &current)), ["a"]);
    let legacy = iterator_for(&db, "Evt", "shardId-Evt-000000", "TRIM_HORIZON");
    assert_eq!(record_keys(&get_records(&db, &legacy)), ["b"]);
}

#[test]
fn the_shard_id_form_from_earlier_releases_reads_an_empty_stream() {
    let db = Database::memory().unwrap();
    create_stream_table(&db, "Evt", "NEW_IMAGE");
    let iterator = iterator_for(&db, "Evt", "shardId-00000001-Evt", "LATEST");
    put_item(&db, "Evt", "a", "1");
    assert_eq!(record_keys(&get_records(&db, &iterator)), ["a"]);
}

fn update_stream_error(db: &Database, table: &str, view_type: &str) -> String {
    let req = json!({
        "TableName": table,
        "StreamSpecification": {"StreamEnabled": true, "StreamViewType": view_type}
    });
    match db.update_table(serde_json::from_value(req).unwrap()) {
        Err(dynoxide::DynoxideError::ValidationException(msg)) => msg,
        other => panic!("{view_type}: {other:?}"),
    }
}

#[test]
fn enabling_a_stream_that_is_already_enabled_is_refused() {
    let db = Database::memory().unwrap();
    create_stream_table(&db, "Evt", "NEW_AND_OLD_IMAGES");
    put_item(&db, "Evt", "a", "1");
    let arn = get_stream_arn(&db, "Evt");
    let id = described_shard_id(&db, "Evt");

    // DynamoDB's answer for the same view type and for a different one
    // (eu-west-2, 26 November 2026). The stream is left as it was.
    for view_type in ["NEW_AND_OLD_IMAGES", "KEYS_ONLY"] {
        assert_eq!(
            update_stream_error(&db, "Evt", view_type),
            "Table already has an enabled stream: TableName: Evt"
        );
    }
    assert_eq!(get_stream_arn(&db, "Evt"), arn);
    assert_eq!(described_shard_id(&db, "Evt"), id);
    let req = json!({"StreamArn": arn});
    let described = db
        .describe_stream(serde_json::from_value(req).unwrap())
        .unwrap();
    assert_eq!(
        described.stream_description.stream_view_type,
        "NEW_AND_OLD_IMAGES"
    );
    let iterator = iterator_for(&db, "Evt", &id, "TRIM_HORIZON");
    assert_eq!(record_keys(&get_records(&db, &iterator)), ["a"]);
}

#[test]
fn a_table_without_a_stream_can_still_enable_one() {
    let db = Database::memory().unwrap();
    create_table_no_stream(&db, "Evt");
    set_stream(&db, "Evt", true);
    assert_aws_shard_id(&described_shard_id(&db, "Evt"));
}

#[test]
fn a_shard_iterator_from_an_earlier_release_still_reads() {
    use dynoxide::actions::get_shard_iterator::encode_shard_iterator;

    let db = Database::memory().unwrap();
    create_stream_table(&db, "Evt", "NEW_IMAGE");
    put_item(&db, "Evt", "a", "1");
    let iterator = encode_shard_iterator("Evt", "shardId-00000001-Evt", 0);
    assert_eq!(record_keys(&get_records(&db, &iterator)), ["a"]);
}

/// The label an iterator names, read from the token itself, or `None` for
/// one that names none.
fn iterator_label(iterator: &str) -> Option<String> {
    use base64::Engine as _;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(iterator)
        .unwrap();
    let token: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    token["stream_label"].as_str().map(str::to_string)
}

fn stream_label(db: &Database, table: &str) -> String {
    let arn = get_stream_arn(db, table);
    arn.rsplit_once("/stream/").unwrap().1.to_string()
}

/// An iterator from a release before 1.9.0 names no stream. One positioned
/// part way through a stream that has since been disabled reads the rest of
/// that stream and then ends; one at the start reads the table's current
/// stream. Either way the next iterator names the stream it read.
#[test]
fn an_iterator_that_names_no_stream_reads_the_stream_that_holds_its_position() {
    use dynoxide::actions::get_shard_iterator::encode_shard_iterator;

    let db = Database::memory().unwrap();
    create_stream_table(&db, "Evt", "NEW_IMAGE");
    put_item(&db, "Evt", "a", "1");
    put_item(&db, "Evt", "b", "2");
    let first = stream_label(&db, "Evt");
    let after_a: i64 = sequence_numbers(&db, "Evt")[0]
        .parse::<i128>()
        .map(|public| (public - 100_000_000_000_000_000_000) as i64)
        .unwrap();
    let from_the_start = encode_shard_iterator("Evt", "shardId-00000001-Evt", 0);
    let part_way = encode_shard_iterator("Evt", "shardId-00000001-Evt", after_a);
    assert_eq!(iterator_label(&from_the_start), None);

    // Before any change, both read the one stream, and the next iterator
    // names it.
    let page = get_records(&db, &from_the_start);
    assert_eq!(record_keys(&page), ["a", "b"]);
    assert_eq!(
        iterator_label(page.next_shard_iterator.as_deref().unwrap()),
        Some(first.clone())
    );

    set_stream(&db, "Evt", false);
    set_stream(&db, "Evt", true);
    put_item(&db, "Evt", "c", "3");
    let second = stream_label(&db, "Evt");
    assert_ne!(second, first);

    let page = get_records(&db, &part_way);
    assert_eq!(record_keys(&page), ["b"]);
    assert!(page.next_shard_iterator.is_none());

    let page = get_records(&db, &from_the_start);
    assert_eq!(record_keys(&page), ["c"]);
    let next = page.next_shard_iterator.unwrap();
    assert_eq!(iterator_label(&next), Some(second));
    put_item(&db, "Evt", "d", "4");
    assert_eq!(record_keys(&get_records(&db, &next)), ["d"]);
}

#[test]
fn every_iterator_this_build_hands_out_names_its_stream() {
    let db = Database::memory().unwrap();
    create_stream_table(&db, "Evt", "NEW_IMAGE");
    put_item(&db, "Evt", "a", "1");
    let label = stream_label(&db, "Evt");
    let id = described_shard_id(&db, "Evt");
    for kind in ["TRIM_HORIZON", "LATEST"] {
        let iterator = iterator_for(&db, "Evt", &id, kind);
        assert_eq!(iterator_label(&iterator), Some(label.clone()), "{kind}");
        let next = get_records(&db, &iterator).next_shard_iterator.unwrap();
        assert_eq!(iterator_label(&next), Some(label.clone()), "{kind}");
    }
}

/// A TRIM_HORIZON iterator on a table's later stream starts at that
/// stream's StartingSequenceNumber, not at the table's first record.
#[test]
fn a_trim_horizon_iterator_starts_at_its_streams_start() {
    use base64::Engine as _;

    let db = Database::memory().unwrap();
    create_stream_table(&db, "Evt", "NEW_IMAGE");
    put_item(&db, "Evt", "a", "1");
    put_item(&db, "Evt", "b", "2");
    set_stream(&db, "Evt", false);
    set_stream(&db, "Evt", true);

    let req = json!({"StreamArn": get_stream_arn(&db, "Evt")});
    let described = db
        .describe_stream(serde_json::from_value(req).unwrap())
        .unwrap()
        .stream_description;
    let start: i128 = described.shards[0]
        .sequence_number_range
        .starting_sequence_number
        .as_deref()
        .unwrap()
        .parse()
        .unwrap();
    assert!(start > 100_000_000_000_000_000_000, "{start}");

    let iterator = iterator_for(&db, "Evt", &described.shards[0].shard_id, "TRIM_HORIZON");
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(&iterator)
        .unwrap();
    let token: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        i128::from(token["position"].as_i64().unwrap()),
        start - 100_000_000_000_000_000_000
    );
}

#[test]
fn a_stream_with_no_stored_label_still_gets_a_valid_shard_id() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("streams.db");
    let path = path.to_str().unwrap();
    {
        let db = Database::new(path).unwrap();
        create_stream_table(&db, "Evt", "NEW_IMAGE");
    }
    as_a_file_from_before_stream_history(
        path,
        "UPDATE _tables SET stream_label = NULL WHERE table_name = 'Evt';",
    );

    let id = {
        let db = Database::new(path).unwrap();
        described_shard_id(&db, "Evt")
    };
    assert_aws_shard_id(&id);
    assert!(id.starts_with("shardId-00000000000000000000-"), "{id}");
    let db = Database::new(path).unwrap();
    assert_eq!(described_shard_id(&db, "Evt"), id);
}
