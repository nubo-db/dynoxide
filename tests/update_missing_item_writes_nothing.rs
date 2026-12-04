//! UpdateItem on a key that holds no item creates the item only when the
//! update has something to store. SET and ADD write a value, so they create
//! it. REMOVE and DELETE only take things away, and an update made of nothing
//! else is accepted and leaves the key as empty as it found it: no item, no
//! index entry, no stream record, and no `Attributes` whatever `ReturnValues`
//! asks for. The legacy `AttributeUpdates` DELETE action behaves the same way.
//!
//! With no item there is no document to check a path against either, so a
//! REMOVE or DELETE through a nested path is accepted where the same path is
//! refused on an item that lacks the parent. A SET or ADD through one is still
//! refused.
//!
//! Captured on DynamoDB in eu-west-2 and us-west-2, 2026-11-29, with the same
//! answers in both. Dynoxide used to write an item holding only the key.
//!
//! This file mixes captured rows with extensions of them. Each extension says
//! "Not captured" where it stands. The index and stream counts are extensions
//! too: a capture sees that no item was created, and Dynoxide's own entries
//! and records follow from that.

use dynoxide::Database;
use dynoxide::DynoxideError;
use serde_json::{Value, json};

const RETURN_VALUES: [&str; 5] = ["NONE", "ALL_OLD", "ALL_NEW", "UPDATED_OLD", "UPDATED_NEW"];
const BAD_PATH: &str = "The document path provided in the update expression is invalid for update";

fn request<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

/// A hash-only table with a stream and a global secondary index on `g`.
fn create_table_request() -> Value {
    json!({
        "TableName": "Tbl",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "g", "AttributeType": "S"}
        ],
        "GlobalSecondaryIndexes": [{
            "IndexName": "by-g",
            "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"}
        }],
        "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_AND_OLD_IMAGES"},
        "BillingMode": "PAY_PER_REQUEST"
    })
}

fn db() -> Database {
    let db = Database::memory().unwrap();
    db.create_table(request(create_table_request())).unwrap();
    db
}

/// A composite-key table with a stream, a local secondary index and a global
/// secondary index. Both indexes are keyed on the table's own key attributes,
/// so an item holding only its key has an entry in each.
fn keyed_table_request() -> Value {
    json!({
        "TableName": "Keyed",
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"}
        ],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"}
        ],
        "LocalSecondaryIndexes": [{
            "IndexName": "local",
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"}
            ],
            "Projection": {"ProjectionType": "ALL"}
        }],
        "GlobalSecondaryIndexes": [{
            "IndexName": "global",
            "KeySchema": [
                {"AttributeName": "sk", "KeyType": "HASH"},
                {"AttributeName": "pk", "KeyType": "RANGE"}
            ],
            "Projection": {"ProjectionType": "ALL"}
        }],
        "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_AND_OLD_IMAGES"},
        "BillingMode": "PAY_PER_REQUEST"
    })
}

fn keyed_db() -> Database {
    let db = Database::memory().unwrap();
    db.create_table(request(keyed_table_request())).unwrap();
    db
}

/// UpdateItem on the `Keyed` table's key `k`/`s`, with `extra` merged in: its
/// `Attributes` and its `ConsumedCapacity`.
fn update_keyed(db: &Database, extra: &Value) -> (Option<Value>, Option<Value>) {
    let mut body = json!({"TableName": "Keyed", "Key": {"pk": {"S": "k"}, "sk": {"S": "s"}}});
    for (name, value) in extra.as_object().unwrap() {
        body[name] = value.clone();
    }
    let response = db.update_item(request(body)).unwrap();
    (
        response
            .attributes
            .map(|a| serde_json::to_value(a).unwrap()),
        response
            .consumed_capacity
            .map(|c| serde_json::to_value(c).unwrap()),
    )
}

/// How many items a scan of the table, or of one of its indexes, returns.
fn scan_count(db: &Database, table: &str, index: Option<&str>) -> usize {
    let mut body = json!({"TableName": table});
    match index {
        Some(index) => body["IndexName"] = json!(index),
        None => body["ConsistentRead"] = json!(true),
    }
    db.scan(request(body)).unwrap().count
}

fn key(pk: &str) -> Value {
    json!({"pk": {"S": pk}})
}

fn stored(db: &Database, pk: &str) -> Option<Value> {
    db.get_item(request(
        json!({"TableName": "Tbl", "Key": key(pk), "ConsistentRead": true}),
    ))
    .unwrap()
    .item
    .map(|item| serde_json::to_value(item).unwrap())
}

/// UpdateItem with `extra` merged into the request: its `Attributes`, or the
/// refusal's message.
fn update(db: &Database, pk: &str, extra: Value) -> Result<Option<Value>, String> {
    let mut body = json!({"TableName": "Tbl", "Key": key(pk)});
    for (name, value) in extra.as_object().unwrap() {
        body[name] = value.clone();
    }
    db.update_item(request(body))
        .map(|response| {
            response
                .attributes
                .map(|a| serde_json::to_value(a).unwrap())
        })
        .map_err(|e| e.to_string())
}

fn table_item_count(db: &Database) -> usize {
    scan_count(db, "Tbl", None)
}

fn index_item_count(db: &Database) -> usize {
    scan_count(db, "Tbl", Some("by-g"))
}

fn stream_record_count(db: &Database) -> usize {
    stream_records_of(db, "Tbl")
}

fn stream_records_of(db: &Database, table: &str) -> usize {
    let arn = db
        .list_streams(request(json!({"TableName": table})))
        .unwrap()
        .streams[0]
        .stream_arn
        .clone();
    let described = db
        .describe_stream(request(json!({"StreamArn": arn})))
        .unwrap();
    let shard = &described.stream_description.shards[0].shard_id;
    let iterator = db
        .get_shard_iterator(request(json!({
            "StreamArn": arn, "ShardId": shard, "ShardIteratorType": "TRIM_HORIZON"
        })))
        .unwrap()
        .shard_iterator
        .unwrap();
    db.get_records(request(json!({"ShardIterator": iterator})))
        .unwrap()
        .records
        .len()
}

/// Nothing at all was written: no item, no index entry, no stream record.
fn assert_untouched(db: &Database, context: &str) {
    assert_eq!(table_item_count(db), 0, "{context}: an item was written");
    assert_eq!(index_item_count(db), 0, "{context}: an index entry");
    assert_eq!(stream_record_count(db), 0, "{context}: a stream record");
}

#[test]
fn a_remove_creates_nothing_whatever_return_values_asks_for() {
    for return_values in RETURN_VALUES {
        let db = db();
        let attributes = update(
            &db,
            "k",
            json!({"UpdateExpression": "REMOVE a", "ReturnValues": return_values}),
        )
        .unwrap();
        assert_eq!(attributes, None, "{return_values}");
        assert_eq!(stored(&db, "k"), None, "{return_values}");
        assert_untouched(&db, return_values);
    }
}

#[test]
fn a_delete_from_a_set_creates_nothing_whatever_return_values_asks_for() {
    for return_values in RETURN_VALUES {
        let db = db();
        let attributes = update(
            &db,
            "k",
            json!({
                "UpdateExpression": "DELETE a :members",
                "ExpressionAttributeValues": {":members": {"SS": ["x"]}},
                "ReturnValues": return_values
            }),
        )
        .unwrap();
        assert_eq!(attributes, None, "{return_values}");
        assert_untouched(&db, return_values);
    }
}

#[test]
fn several_remove_and_delete_clauses_create_nothing_nor_does_a_condition_that_holds() {
    let db = db();
    update(
        &db,
        "several",
        json!({
            "UpdateExpression": "REMOVE a, b.c DELETE d :members",
            "ExpressionAttributeValues": {":members": {"NS": ["1"]}}
        }),
    )
    .unwrap();
    // The condition is true of a key with no item, so the update goes ahead,
    // and going ahead still stores nothing.
    update(
        &db,
        "conditional",
        json!({
            "UpdateExpression": "REMOVE a",
            "ConditionExpression": "attribute_not_exists(pk)"
        }),
    )
    .unwrap();
    // The index key is one of the removed attributes here.
    update(&db, "indexed", json!({"UpdateExpression": "REMOVE g"})).unwrap();
    assert_untouched(&db, "several clauses");
}

#[test]
fn nothing_reaches_an_index_on_the_tables_own_key_or_the_stream() {
    // Every index here is keyed on attributes the key alone supplies, so the
    // key-only item Dynoxide used to write had an entry in both, and a stream
    // record beside it.
    let set = json!({":v": {"SS": ["x"]}});
    for extra in [
        json!({"UpdateExpression": "REMOVE a"}),
        json!({"UpdateExpression": "DELETE a :v", "ExpressionAttributeValues": set}),
        json!({"AttributeUpdates": {"a": {"Action": "DELETE"}}}),
        json!({"AttributeUpdates": {"a": {"Action": "DELETE", "Value": {"SS": ["x"]}}}}),
    ] {
        let db = keyed_db();
        let (attributes, _) = update_keyed(&db, &extra);
        assert_eq!(attributes, None, "{extra}");
        assert_eq!(scan_count(&db, "Keyed", None), 0, "{extra}: an item");
        assert_eq!(
            scan_count(&db, "Keyed", Some("local")),
            0,
            "{extra}: a local index entry"
        );
        assert_eq!(
            scan_count(&db, "Keyed", Some("global")),
            0,
            "{extra}: a global index entry"
        );
        assert_eq!(
            stream_records_of(&db, "Keyed"),
            0,
            "{extra}: a stream record"
        );
    }

    // The same table does take an entry in each index, and a record, from an
    // update with something to store.
    let db = keyed_db();
    update_keyed(
        &db,
        &json!({"UpdateExpression": "SET a = :v", "ExpressionAttributeValues": {":v": {"S": "v"}}}),
    );
    assert_eq!(scan_count(&db, "Keyed", None), 1);
    assert_eq!(scan_count(&db, "Keyed", Some("local")), 1);
    assert_eq!(scan_count(&db, "Keyed", Some("global")), 1);
    assert_eq!(stream_records_of(&db, "Keyed"), 1);
}

#[test]
fn a_condition_that_fails_is_still_reported() {
    // Not captured on a missing key: the condition is judged as it always was.
    let db = db();
    let err = db
        .update_item(request(json!({
            "TableName": "Tbl",
            "Key": key("k"),
            "UpdateExpression": "REMOVE a",
            "ConditionExpression": "attribute_exists(pk)"
        })))
        .unwrap_err();
    assert!(
        matches!(err, DynoxideError::ConditionalCheckFailedException(..)),
        "{err:?}"
    );
    assert_untouched(&db, "failed condition");
}

#[test]
fn a_remove_of_a_key_attribute_is_still_refused() {
    // Not captured on a missing key: the refusal an item that exists gets.
    let db = db();
    let message = update(&db, "k", json!({"UpdateExpression": "REMOVE pk"})).unwrap_err();
    assert_eq!(
        message,
        "One or more parameter values were invalid: Cannot update attribute pk. \
         This attribute is part of the key"
    );
    assert_untouched(&db, "REMOVE pk");
}

#[test]
fn a_delete_whose_operand_is_not_a_set_is_refused_and_creates_nothing() {
    for (operand, type_name) in [(json!({"S": "x"}), "STRING"), (json!({"N": "1"}), "NUMBER")] {
        let db = db();
        let message = update(
            &db,
            "k",
            json!({
                "UpdateExpression": "DELETE a :operand",
                "ExpressionAttributeValues": {":operand": operand}
            }),
        )
        .unwrap_err();
        assert_eq!(
            message,
            format!(
                "1 validation error detected: Invalid UpdateExpression: Incorrect operand type \
                 for operator or function; operator: DELETE, operand type: {type_name}, \
                 typeSet: ALLOWED_FOR_DELETE_OPERAND"
            )
        );
        assert_untouched(&db, type_name);
    }
}

#[test]
fn the_same_delete_names_its_own_type_set_whatever_the_key_holds() {
    // The operand is judged from the request alone, so a key holding a string
    // set, a number set, a string or an item without the attribute gets the
    // same words as a key with no item (captured in eu-west-2 and us-west-2,
    // 2026-11-30), and nothing is changed.
    let db = db();
    let items = [
        (
            "string-set",
            json!({"pk": {"S": "string-set"}, "a": {"SS": ["x"]}}),
        ),
        (
            "number-set",
            json!({"pk": {"S": "number-set"}, "a": {"NS": ["1"]}}),
        ),
        ("string", json!({"pk": {"S": "string"}, "a": {"S": "x"}})),
        (
            "absent",
            json!({"pk": {"S": "absent"}, "other": {"S": "o"}}),
        ),
    ];
    for (name, item) in &items {
        db.put_item(request(json!({"TableName": "Tbl", "Item": item})))
            .unwrap();
        let message = update(
            &db,
            name,
            json!({
                "UpdateExpression": "DELETE a :operand",
                "ExpressionAttributeValues": {":operand": {"S": "x"}}
            }),
        )
        .unwrap_err();
        assert_eq!(
            message,
            "1 validation error detected: Invalid UpdateExpression: Incorrect operand type for \
             operator or function; operator: DELETE, operand type: STRING, typeSet: \
             ALLOWED_FOR_DELETE_OPERAND",
            "{name}"
        );
        assert_eq!(stored(&db, name).as_ref(), Some(item), "{name}");
    }
}

#[test]
fn add_creates_the_item_when_it_has_a_value_to_store() {
    let db = db();
    let added = update(
        &db,
        "set",
        json!({
            "UpdateExpression": "ADD a :members",
            "ExpressionAttributeValues": {":members": {"SS": ["x"]}},
            "ReturnValues": "ALL_NEW"
        }),
    )
    .unwrap();
    let want = json!({"pk": {"S": "set"}, "a": {"SS": ["x"]}});
    assert_eq!(added, Some(want.clone()));
    assert_eq!(stored(&db, "set"), Some(want));

    let counted = update(
        &db,
        "number",
        json!({
            "UpdateExpression": "ADD a :n",
            "ExpressionAttributeValues": {":n": {"N": "5"}},
            "ReturnValues": "UPDATED_NEW"
        }),
    )
    .unwrap();
    assert_eq!(counted, Some(json!({"a": {"N": "5"}})));
    assert_eq!(
        stored(&db, "number"),
        Some(json!({"pk": {"S": "number"}, "a": {"N": "5"}}))
    );
    assert_eq!(stream_record_count(&db), 2);
}

#[test]
fn set_creates_the_item_when_a_remove_sits_beside_it() {
    let db = db();
    let attributes = update(
        &db,
        "k",
        json!({
            "UpdateExpression": "SET a = :v REMOVE b",
            "ExpressionAttributeValues": {":v": {"S": "v"}},
            "ReturnValues": "ALL_NEW"
        }),
    )
    .unwrap();
    let want = json!({"pk": {"S": "k"}, "a": {"S": "v"}});
    assert_eq!(attributes, Some(want.clone()));
    assert_eq!(stored(&db, "k"), Some(want));
}

#[test]
fn remove_and_delete_through_a_nested_path_are_accepted_and_create_nothing() {
    let db = db();
    let set = json!({":v": {"SS": ["a"]}});
    update(&db, "k", json!({"UpdateExpression": "REMOVE a.b"})).unwrap();
    update(&db, "k", json!({"UpdateExpression": "REMOVE b[1]"})).unwrap();
    update(
        &db,
        "k",
        json!({"UpdateExpression": "DELETE a.b :v", "ExpressionAttributeValues": set}),
    )
    .unwrap();
    update(
        &db,
        "k",
        json!({"UpdateExpression": "DELETE b[1] :v", "ExpressionAttributeValues": set}),
    )
    .unwrap();
    assert_untouched(&db, "nested REMOVE and DELETE");
}

#[test]
fn the_same_nested_paths_are_refused_on_an_item_without_the_parent() {
    let db = db();
    db.put_item(request(
        json!({"TableName": "Tbl", "Item": {"pk": {"S": "k"}, "keep": {"S": "k"}}}),
    ))
    .unwrap();
    let set = json!({":v": {"SS": ["a"]}});
    for extra in [
        json!({"UpdateExpression": "REMOVE a.b"}),
        json!({"UpdateExpression": "REMOVE b[1]"}),
        json!({"UpdateExpression": "DELETE a.b :v", "ExpressionAttributeValues": set}),
        json!({"UpdateExpression": "DELETE b[1] :v", "ExpressionAttributeValues": set}),
    ] {
        let message = update(&db, "k", extra.clone()).unwrap_err();
        assert_eq!(message, BAD_PATH, "{extra}");
    }
    assert_eq!(
        stored(&db, "k"),
        Some(json!({"pk": {"S": "k"}, "keep": {"S": "k"}}))
    );
}

#[test]
fn set_and_add_through_a_nested_path_are_refused_and_create_nothing() {
    let db = db();
    for path in ["b[1]", "a.b"] {
        let message = update(
            &db,
            "k",
            json!({
                "UpdateExpression": format!("SET {path} = :v"),
                "ExpressionAttributeValues": {":v": {"S": "X"}}
            }),
        )
        .unwrap_err();
        assert_eq!(message, BAD_PATH, "SET {path}");
        let message = update(
            &db,
            "k",
            json!({
                "UpdateExpression": format!("ADD {path} :v"),
                "ExpressionAttributeValues": {":v": {"N": "1"}}
            }),
        )
        .unwrap_err();
        assert_eq!(message, BAD_PATH, "ADD {path}");
    }
    assert_untouched(&db, "nested SET and ADD");
}

#[test]
fn a_legacy_delete_creates_nothing_with_or_without_a_value() {
    for updates in [
        json!({"a": {"Action": "DELETE"}}),
        json!({"a": {"Action": "DELETE", "Value": {"SS": ["x"]}}}),
        json!({"a": {"Action": "DELETE"}, "b": {"Action": "DELETE", "Value": {"NS": ["1"]}}}),
    ] {
        for return_values in RETURN_VALUES {
            let db = db();
            let attributes = update(
                &db,
                "k",
                json!({"AttributeUpdates": updates, "ReturnValues": return_values}),
            )
            .unwrap();
            assert_eq!(attributes, None, "{updates} {return_values}");
            assert_untouched(&db, return_values);
        }
    }
}

#[test]
fn a_legacy_add_or_put_creates_the_item_with_its_key_and_the_value() {
    let db = db();
    let added = update(
        &db,
        "added",
        json!({
            "AttributeUpdates": {"a": {"Action": "ADD", "Value": {"N": "1"}}},
            "ReturnValues": "ALL_NEW"
        }),
    )
    .unwrap();
    let want = json!({"pk": {"S": "added"}, "a": {"N": "1"}});
    assert_eq!(added, Some(want.clone()));
    assert_eq!(stored(&db, "added"), Some(want));

    update(
        &db,
        "put",
        json!({"AttributeUpdates": {"a": {"Action": "PUT", "Value": {"N": "1"}}}}),
    )
    .unwrap();
    assert_eq!(
        stored(&db, "put"),
        Some(json!({"pk": {"S": "put"}, "a": {"N": "1"}}))
    );

    // A PUT beside a DELETE has something to store.
    update(
        &db,
        "mixed",
        json!({"AttributeUpdates": {
            "a": {"Action": "PUT", "Value": {"N": "1"}},
            "b": {"Action": "DELETE"}
        }}),
    )
    .unwrap();
    assert_eq!(
        stored(&db, "mixed"),
        Some(json!({"pk": {"S": "mixed"}, "a": {"N": "1"}}))
    );
}

#[test]
fn a_legacy_delete_of_a_key_attribute_is_still_refused() {
    // Not captured on a missing key: the refusal an item that exists gets.
    let db = db();
    let message = update(
        &db,
        "k",
        json!({"AttributeUpdates": {"pk": {"Action": "DELETE"}}}),
    )
    .unwrap_err();
    assert!(
        message.ends_with("Cannot update attribute pk. This attribute is part of the key"),
        "{message}"
    );
    assert_untouched(&db, "legacy DELETE pk");
}

#[test]
fn an_update_that_stores_nothing_is_still_charged_one_write_unit() {
    // One unit, with no index line, as DynamoDB charged a REMOVE on a key
    // with no item in a table with two local and two global secondary
    // indexes (eu-west-2 and us-west-2, 2026-11-30). The table's indexes are
    // keyed on its own key, so the key-only item Dynoxide used to write was
    // charged to each index as well, three units in all.
    let db = keyed_db();
    let (_, capacity) = update_keyed(
        &db,
        &json!({"UpdateExpression": "REMOVE a", "ReturnConsumedCapacity": "INDEXES"}),
    );
    assert_eq!(
        capacity,
        Some(json!({"TableName": "Keyed", "CapacityUnits": 1.0, "Table": {"CapacityUnits": 1.0}}))
    );
}

#[test]
fn a_remove_on_an_item_that_exists_still_applies_and_is_recorded() {
    let db = db();
    db.put_item(request(json!({
        "TableName": "Tbl",
        "Item": {"pk": {"S": "k"}, "a": {"S": "x"}, "g": {"S": "idx"}}
    })))
    .unwrap();
    let old = update(
        &db,
        "k",
        json!({"UpdateExpression": "REMOVE a", "ReturnValues": "UPDATED_OLD"}),
    )
    .unwrap();
    assert_eq!(old, Some(json!({"a": {"S": "x"}})));
    assert_eq!(
        stored(&db, "k"),
        Some(json!({"pk": {"S": "k"}, "g": {"S": "idx"}}))
    );
    assert_eq!(index_item_count(&db), 1);
    assert_eq!(stream_record_count(&db), 2);
}

#[cfg(feature = "http-server")]
mod over_http {
    use super::*;

    async fn start() -> String {
        let db = Database::memory().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            dynoxide::server::serve_on(listener, db).await;
        });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        format!("http://{addr}")
    }

    async fn send(url: &str, operation: &str, body: Value) -> (u16, Value) {
        let resp = reqwest::Client::new()
            .post(url)
            .header("x-amz-target", format!("DynamoDB_20120810.{operation}"))
            .header("content-type", "application/x-amz-json-1.0")
            .header(
                "authorization",
                "AWS4-HMAC-SHA256 Credential=fakekey/20260101/us-east-1/dynamodb/aws4_request, SignedHeaders=host;x-amz-date;x-amz-target, Signature=fakesig",
            )
            .header("x-amz-date", "20260101T000000Z")
            .body(body.to_string())
            .send()
            .await
            .unwrap();
        let status = resp.status().as_u16();
        let text = resp.text().await.unwrap();
        (status, serde_json::from_str(&text).unwrap_or(Value::Null))
    }

    #[tokio::test]
    async fn an_update_that_only_removes_answers_with_an_empty_body_and_stores_nothing() {
        let url = start().await;
        assert_eq!(
            send(&url, "CreateTable", create_table_request()).await.0,
            200
        );
        let set = json!({":v": {"SS": ["x"]}});
        let bodies = [
            json!({"UpdateExpression": "REMOVE a", "ReturnValues": "ALL_NEW"}),
            json!({"UpdateExpression": "REMOVE a.b, c[1]", "ReturnValues": "UPDATED_NEW"}),
            json!({"UpdateExpression": "DELETE a :v", "ExpressionAttributeValues": set,
                "ReturnValues": "ALL_OLD"}),
            json!({"AttributeUpdates": {"a": {"Action": "DELETE"}}, "ReturnValues": "ALL_NEW"}),
            json!({"AttributeUpdates": {"a": {"Action": "DELETE", "Value": {"SS": ["x"]}}},
                "ReturnValues": "ALL_NEW"}),
        ];
        for extra in bodies {
            let mut body = json!({"TableName": "Tbl", "Key": key("k")});
            for (name, value) in extra.as_object().unwrap() {
                body[name] = value.clone();
            }
            let (status, answer) = send(&url, "UpdateItem", body).await;
            assert_eq!((status, &answer), (200, &json!({})), "{extra}");
            let get = json!({"TableName": "Tbl", "Key": key("k"), "ConsistentRead": true});
            assert_eq!(send(&url, "GetItem", get).await.1, json!({}), "{extra}");
        }
    }
}
