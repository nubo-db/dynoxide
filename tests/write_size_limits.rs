//! Size limits a write is held to besides the item's own 400 KB: the item
//! together with its local secondary index entries, the length of an
//! attribute name, the total size of `ExpressionAttributeValues`, and where
//! PutItem checks the item's size against a table that does not exist.
//!
//! Each answer asserted against a capture was given by DynamoDB in eu-west-2
//! on 2026-11-29; the test that pins it says which request was sent. Anything
//! else here is marked as following from the rule rather than from a capture.

use dynoxide::Database;
use dynoxide::DynoxideError;
use serde_json::{Value, json};

const PUT_REFUSAL: &str = "Item size has exceeded the maximum allowed size";
const UPDATE_REFUSAL: &str = "Item size to update has exceeded the maximum allowed size";
const MAX_ITEM_BYTES: usize = 409_600;

const PLAIN: &str = "Plain";
const WITH_LSI: &str = "WithLsi";
const KEYS_ONLY_LSI: &str = "KeysOnlyLsi";
const HASH_ONLY: &str = "HashOnly";

fn composite_table(name: &str, lsi_projection: Option<&str>) -> Value {
    let mut table = json!({
        "TableName": name,
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"}
        ],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "N"}
        ],
        "BillingMode": "PAY_PER_REQUEST"
    });
    if let Some(projection) = lsi_projection {
        table["AttributeDefinitions"]
            .as_array_mut()
            .unwrap()
            .push(json!({"AttributeName": "li", "AttributeType": "S"}));
        table["LocalSecondaryIndexes"] = json!([{
            "IndexName": "lsi1",
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "li", "KeyType": "RANGE"}
            ],
            "Projection": {"ProjectionType": projection}
        }]);
    }
    table
}

/// The tables the captured requests were sent to: a composite key with and
/// without an ALL-projected local secondary index, plus a KEYS_ONLY one and a
/// hash-only table for the tests that need them.
fn make_db() -> Database {
    let db = Database::memory().unwrap();
    for table in [
        composite_table(PLAIN, None),
        composite_table(WITH_LSI, Some("ALL")),
        composite_table(KEYS_ONLY_LSI, Some("KEYS_ONLY")),
        json!({
            "TableName": HASH_ONLY,
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST"
        }),
    ] {
        db.create_table(serde_json::from_value(table).unwrap())
            .unwrap();
    }
    db
}

fn key(pk: &str) -> Value {
    json!({"pk": {"S": pk}, "sk": {"N": "1"}})
}

/// A `pk`, `sk`, `li`, `data` item padded so `item_size` gives `bytes`.
fn item_of_size(pk: &str, bytes: usize) -> Value {
    let mut item = json!({
        "pk": {"S": pk}, "sk": {"N": "1"}, "li": {"S": "idx"}, "data": {"S": ""}
    });
    let typed: dynoxide::types::Item = serde_json::from_value(item.clone()).unwrap();
    let padding = bytes - dynoxide::types::item_size(&typed);
    item["data"] = json!({"S": "x".repeat(padding)});
    item
}

fn put(db: &Database, table: &str, item: Value) -> Result<(), DynoxideError> {
    db.put_item(serde_json::from_value(json!({"TableName": table, "Item": item})).unwrap())
        .map(|_| ())
}

fn batch_put(db: &Database, table: &str, items: Vec<Value>) -> Result<(), DynoxideError> {
    let requests: Vec<Value> = items
        .into_iter()
        .map(|item| json!({"PutRequest": {"Item": item}}))
        .collect();
    db.batch_write_item(serde_json::from_value(json!({"RequestItems": {table: requests}})).unwrap())
        .map(|_| ())
}

fn grow(db: &Database, table: &str, pk: &str, bytes: usize) -> Result<(), DynoxideError> {
    db.update_item(
        serde_json::from_value(json!({
            "TableName": table,
            "Key": key(pk),
            "UpdateExpression": "SET #d = :v",
            "ExpressionAttributeNames": {"#d": "data"},
            "ExpressionAttributeValues": {":v": {"S": "y".repeat(bytes)}}
        }))
        .unwrap(),
    )
    .map(|_| ())
}

fn stored(db: &Database, table: &str, key: Value) -> Option<Value> {
    db.get_item(
        serde_json::from_value(json!({"TableName": table, "Key": key, "ConsistentRead": true}))
            .unwrap(),
    )
    .unwrap()
    .item
    .map(|item| serde_json::to_value(item).unwrap())
}

fn index_count(db: &Database, table: &str, pk: &str) -> usize {
    db.query(
        serde_json::from_value(json!({
            "TableName": table,
            "IndexName": "lsi1",
            "KeyConditionExpression": "pk = :p",
            "ExpressionAttributeValues": {":p": {"S": pk}}
        }))
        .unwrap(),
    )
    .unwrap()
    .count
}

// --- The item and its local secondary index entries share the 400 KB ---

#[test]
fn put_item_counts_the_all_projected_lsi_entry_towards_the_limit() {
    // Captured: a 390,000-byte item is stored on a table with no local
    // secondary index and refused on one with an ALL-projected index.
    let db = make_db();
    put(&db, PLAIN, item_of_size("put-plain", 390_000)).unwrap();

    let err = put(&db, WITH_LSI, item_of_size("put-lsi", 390_000)).unwrap_err();
    assert_eq!(err.to_string(), PUT_REFUSAL);
    assert_eq!(stored(&db, WITH_LSI, key("put-lsi")), None);
    assert_eq!(index_count(&db, WITH_LSI, "put-lsi"), 0);
}

#[test]
fn batch_write_item_counts_the_lsi_entry_and_stores_none_of_the_batch() {
    // Captured with the oversized item alone. The sound item ahead of it is
    // here to show the refusal comes before anything in the batch is written.
    let db = make_db();
    batch_put(&db, PLAIN, vec![item_of_size("batch-plain", 390_000)]).unwrap();

    let err = batch_put(
        &db,
        WITH_LSI,
        vec![
            item_of_size("batch-small", 100),
            item_of_size("batch-lsi", 390_000),
        ],
    )
    .unwrap_err();
    assert_eq!(err.to_string(), PUT_REFUSAL);
    assert_eq!(stored(&db, WITH_LSI, key("batch-small")), None);
    assert_eq!(stored(&db, WITH_LSI, key("batch-lsi")), None);
    assert_eq!(index_count(&db, WITH_LSI, "batch-small"), 0);
}

#[test]
fn update_item_counts_the_lsi_entry_and_leaves_the_item_as_it_was() {
    // Captured: growing a small item by 389,800 bytes succeeds with no local
    // secondary index and is refused, in the update wording, with one.
    let db = make_db();
    let seed = |table: &str, pk: &str| {
        put(
            &db,
            table,
            json!({"pk": {"S": pk}, "sk": {"N": "1"}, "li": {"S": "idx"}}),
        )
        .unwrap()
    };
    seed(PLAIN, "upd-plain");
    grow(&db, PLAIN, "upd-plain", 389_800).unwrap();

    seed(WITH_LSI, "upd-lsi");
    let before = stored(&db, WITH_LSI, key("upd-lsi"));
    let err = grow(&db, WITH_LSI, "upd-lsi", 389_800).unwrap_err();
    assert_eq!(err.to_string(), UPDATE_REFUSAL);
    assert_eq!(stored(&db, WITH_LSI, key("upd-lsi")), before);
    assert_eq!(index_count(&db, WITH_LSI, "upd-lsi"), 1);

    // The legacy parameter stores the same item, so it is held the same way.
    let err = db
        .update_item(
            serde_json::from_value(json!({
                "TableName": WITH_LSI,
                "Key": key("upd-lsi"),
                "AttributeUpdates": {
                    "data": {"Action": "PUT", "Value": {"S": "y".repeat(389_800)}}
                }
            }))
            .unwrap(),
        )
        .unwrap_err();
    assert_eq!(err.to_string(), UPDATE_REFUSAL);
    assert_eq!(stored(&db, WITH_LSI, key("upd-lsi")), before);
}

#[test]
fn the_lsi_entry_is_sized_by_what_the_index_holds() {
    // Not captured: these follow from counting the entry the index stores,
    // which is DynamoDB's documented rule. An ALL-projected entry is the item
    // again, so the pair fits while the item is at most half the limit.
    let db = make_db();
    put(&db, WITH_LSI, item_of_size("half", MAX_ITEM_BYTES / 2)).unwrap();
    let err = put(&db, WITH_LSI, item_of_size("over", MAX_ITEM_BYTES / 2 + 1)).unwrap_err();
    assert_eq!(err.to_string(), PUT_REFUSAL);

    // An item with no value for the index's sort key has no entry to count.
    let mut sparse = item_of_size("sparse", 390_000);
    sparse.as_object_mut().unwrap().remove("li");
    put(&db, WITH_LSI, sparse).unwrap();

    // A KEYS_ONLY entry holds `pk`, `sk` and `li` alone, a few bytes beside an
    // item whose padding it leaves out.
    let keys: dynoxide::types::Item = serde_json::from_value(json!({
        "pk": {"S": "k"}, "sk": {"N": "1"}, "li": {"S": "idx"}
    }))
    .unwrap();
    let room = MAX_ITEM_BYTES - dynoxide::types::item_size(&keys);
    let mut fits = item_of_size("k", room);
    put(&db, KEYS_ONLY_LSI, fits.clone()).unwrap();
    let padded = format!("{}x", fits["data"]["S"].as_str().unwrap());
    fits["data"] = json!({"S": padded});
    let err = put(&db, KEYS_ONLY_LSI, fits).unwrap_err();
    assert_eq!(err.to_string(), PUT_REFUSAL);
}

// --- An attribute name's length ---

fn named(pk: &str, name_len: usize) -> Value {
    let mut item = json!({"pk": {"S": pk}});
    item["a".repeat(name_len)] = json!({"S": "value"});
    item
}

const NAME_TOO_LARGE: &str =
    "1 validation error detected: Attribute name is too large, must be less than 65536 bytes";

#[test]
fn put_item_stores_a_65535_byte_attribute_name_and_refuses_one_byte_more() {
    // Captured on PutItem: the longest name round-trips, the next is refused
    // with this message and no item is written.
    let db = make_db();
    put(&db, HASH_ONLY, named("max", 65_535)).unwrap();
    let got = stored(&db, HASH_ONLY, json!({"pk": {"S": "max"}})).unwrap();
    assert_eq!(got["a".repeat(65_535)], json!({"S": "value"}));

    let err = put(&db, HASH_ONLY, named("over", 65_536)).unwrap_err();
    assert_eq!(err.to_string(), NAME_TOO_LARGE);
    assert_eq!(stored(&db, HASH_ONLY, json!({"pk": {"S": "over"}})), None);
}

#[test]
fn an_attribute_name_is_measured_in_utf8_bytes() {
    // The message gives the limit in bytes. Not captured with a name outside
    // ASCII: 32,768 two-byte characters are 65,536 bytes.
    let db = make_db();
    let mut item = json!({"pk": {"S": "utf8"}});
    item["é".repeat(32_768)] = json!({"S": "value"});
    let err = put(&db, HASH_ONLY, item).unwrap_err();
    assert_eq!(err.to_string(), NAME_TOO_LARGE);
}

// --- The total size of ExpressionAttributeValues ---

const VALUES_TOO_LARGE: &str =
    "1 validation error detected: ExpressionAttributeValues exceeds max size";

/// The captured over-limit request: six 490 KB values compared in the
/// condition beside the one the update writes.
fn update_with_oversized_values(pk: &str) -> Value {
    let mut values = json!({":m2": {"S": "written2"}});
    for i in 0..6u8 {
        let fill = char::from(b'a' + i).to_string().repeat(490 * 1024);
        values[format!(":o{i}")] = json!({"S": fill});
    }
    json!({
        "TableName": HASH_ONLY,
        "Key": {"pk": {"S": pk}},
        "UpdateExpression": "SET marker = :m2",
        "ConditionExpression": "attribute_exists(pk) OR :o0 = :o1 OR :o2 = :o3 OR :o4 = :o5",
        "ExpressionAttributeValues": values
    })
}

/// The captured control: 950 KB in the condition and 950 KB in a DELETE that
/// removes nothing, under 2 MB between them.
fn update_with_values_under_the_limit(pk: &str) -> Value {
    json!({
        "TableName": HASH_ONLY,
        "Key": {"pk": {"S": pk}},
        "UpdateExpression": "SET marker = :m DELETE tags :vu",
        "ConditionExpression": "attribute_exists(pk) OR pk = :vc",
        "ExpressionAttributeValues": {
            ":m": {"S": "written"},
            ":vc": {"S": "c".repeat(950 * 1024)},
            ":vu": {"SS": ["u".repeat(950 * 1024)]}
        }
    })
}

#[test]
fn update_item_refuses_expression_values_over_2_mb_and_changes_nothing() {
    let db = make_db();
    put(
        &db,
        HASH_ONLY,
        json!({"pk": {"S": "row"}, "marker": {"S": "initial"}}),
    )
    .unwrap();

    db.update_item(serde_json::from_value(update_with_values_under_the_limit("row")).unwrap())
        .unwrap();
    let row = json!({"pk": {"S": "row"}});
    assert_eq!(
        stored(&db, HASH_ONLY, row.clone()),
        Some(json!({"pk": {"S": "row"}, "marker": {"S": "written"}}))
    );

    let err = db
        .update_item(serde_json::from_value(update_with_oversized_values("row")).unwrap())
        .unwrap_err();
    assert_eq!(err.to_string(), VALUES_TOO_LARGE);
    assert_eq!(
        stored(&db, HASH_ONLY, row),
        Some(json!({"pk": {"S": "row"}, "marker": {"S": "written"}}))
    );
}

#[test]
fn expression_values_are_held_to_2_mb_of_names_and_values() {
    // Not captured to the byte: DynamoDB documents the limit as the sum of
    // the lengths of the substitution names and values. One value padded so
    // that sum is exactly 2 MB is accepted, and one byte more is refused.
    let db = make_db();
    let limit = 2 * 1024 * 1024;
    let request = |padding: usize| {
        json!({
            "TableName": HASH_ONLY,
            "Key": {"pk": {"S": "edge"}},
            "UpdateExpression": "SET marker = :m",
            "ConditionExpression": "attribute_not_exists(nope) OR nope <> :big",
            "ExpressionAttributeValues": {
                ":m": {"S": "x"},
                ":big": {"S": "b".repeat(padding)}
            }
        })
    };
    let fixed = ":m".len() + 1 + ":big".len();
    db.update_item(serde_json::from_value(request(limit - fixed)).unwrap())
        .unwrap();
    let err = db
        .update_item(serde_json::from_value(request(limit - fixed + 1)).unwrap())
        .unwrap_err();
    assert_eq!(err.to_string(), VALUES_TOO_LARGE);
}

// --- PutItem looks the table up before it sizes the item ---

#[test]
fn put_item_reports_a_missing_table_before_an_oversized_item() {
    // Captured: PutItem of a 409,600-byte value to a table that does not
    // exist is ResourceNotFoundException, where BatchWriteItem reports the
    // size. Against a table that exists both report the size.
    let db = make_db();
    let big = json!({"pk": {"S": "big"}, "blob": {"S": "x".repeat(400 * 1024)}});

    let err = put(&db, "Absent", big.clone()).unwrap_err();
    assert!(
        matches!(&err, DynoxideError::ResourceNotFoundException(message)
            if message == "Requested resource not found"),
        "{err:?}"
    );
    let err = batch_put(&db, "Absent", vec![big.clone()]).unwrap_err();
    assert!(
        matches!(&err, DynoxideError::ValidationException(message) if message == PUT_REFUSAL),
        "{err:?}"
    );

    assert_eq!(
        put(&db, HASH_ONLY, big.clone()).unwrap_err().to_string(),
        PUT_REFUSAL
    );
    assert_eq!(
        batch_put(&db, HASH_ONLY, vec![big])
            .unwrap_err()
            .to_string(),
        PUT_REFUSAL
    );
    assert_eq!(stored(&db, HASH_ONLY, json!({"pk": {"S": "big"}})), None);
}

#[test]
fn put_item_still_reports_a_fault_in_the_request_before_the_missing_table() {
    // What the request alone decides keeps its place ahead of the table
    // lookup: here a value the condition never uses.
    let db = make_db();
    let err = db
        .put_item(
            serde_json::from_value(json!({
                "TableName": "Absent",
                "Item": {"pk": {"S": "big"}, "blob": {"S": "x".repeat(400 * 1024)}},
                "ConditionExpression": "attribute_not_exists(pk)",
                "ExpressionAttributeValues": {":unused": {"S": "v"}}
            }))
            .unwrap(),
        )
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("Value provided in ExpressionAttributeValues unused in expressions"),
        "{err}"
    );
}

#[cfg(feature = "http-server")]
mod over_http {
    use super::*;

    async fn start_server() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let db = make_db();
        tokio::spawn(async move {
            dynoxide::server::serve_on(listener, db).await;
        });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        url
    }

    /// The HTTP status, the error type after its `#` and the message.
    async fn answer(url: &str, operation: &str, body: Value) -> (u16, String, String) {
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
        let body: Value = response.json().await.unwrap_or(Value::Null);
        let kind = body["__type"]
            .as_str()
            .and_then(|t| t.rsplit('#').next())
            .unwrap_or_default()
            .to_string();
        let message = body["message"]
            .as_str()
            .or(body["Message"].as_str())
            .unwrap_or_default()
            .to_string();
        (status, kind, message)
    }

    fn refused(message: &str) -> (u16, String, String) {
        (400, "ValidationException".to_string(), message.to_string())
    }

    #[tokio::test]
    async fn each_refusal_reaches_the_wire_as_dynamodb_sends_it() {
        let url = start_server().await;
        let put = |table: &str, item: Value| json!({"TableName": table, "Item": item});

        assert_eq!(
            answer(&url, "PutItem", put(WITH_LSI, item_of_size("a", 390_000))).await,
            refused(PUT_REFUSAL)
        );
        assert_eq!(
            answer(
                &url,
                "BatchWriteItem",
                json!({"RequestItems": {WITH_LSI: [
                    {"PutRequest": {"Item": item_of_size("b", 390_000)}}
                ]}})
            )
            .await,
            refused(PUT_REFUSAL)
        );
        assert_eq!(
            answer(
                &url,
                "UpdateItem",
                json!({
                    "TableName": WITH_LSI,
                    "Key": key("c"),
                    "UpdateExpression": "SET li = :l, #d = :v",
                    "ExpressionAttributeNames": {"#d": "data"},
                    "ExpressionAttributeValues": {
                        ":l": {"S": "idx"}, ":v": {"S": "y".repeat(389_800)}
                    }
                })
            )
            .await,
            refused(UPDATE_REFUSAL)
        );
        assert_eq!(
            answer(&url, "PutItem", put(HASH_ONLY, named("over", 65_536))).await,
            refused(NAME_TOO_LARGE)
        );
        assert_eq!(
            answer(&url, "UpdateItem", update_with_oversized_values("row")).await,
            refused(VALUES_TOO_LARGE)
        );

        let big = json!({"pk": {"S": "big"}, "blob": {"S": "x".repeat(400 * 1024)}});
        assert_eq!(
            answer(&url, "PutItem", put("Absent", big.clone())).await,
            (
                400,
                "ResourceNotFoundException".to_string(),
                "Requested resource not found".to_string()
            )
        );
        assert_eq!(
            answer(
                &url,
                "BatchWriteItem",
                json!({"RequestItems": {"Absent": [{"PutRequest": {"Item": big}}]}})
            )
            .await,
            refused(PUT_REFUSAL)
        );
    }

    #[tokio::test]
    async fn the_accepted_side_of_each_limit_is_stored_over_http() {
        let url = start_server().await;
        let ok = (200, String::new(), String::new());
        assert_eq!(
            answer(
                &url,
                "PutItem",
                json!({"TableName": HASH_ONLY, "Item": named("max", 65_535)})
            )
            .await,
            ok
        );
        assert_eq!(
            answer(
                &url,
                "PutItem",
                json!({"TableName": HASH_ONLY, "Item": {"pk": {"S": "row"}}})
            )
            .await,
            ok
        );
        assert_eq!(
            answer(
                &url,
                "UpdateItem",
                update_with_values_under_the_limit("row")
            )
            .await,
            ok
        );
    }
}
