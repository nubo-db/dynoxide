//! Size limits a write is held to besides the item's own 400 KB: the item
//! together with its local secondary index entries, the length of an
//! attribute name, the total size of `ExpressionAttributeValues`, and where
//! PutItem checks the item's size against a table that does not exist.
//!
//! Each answer asserted against a capture was given by DynamoDB in eu-west-2
//! on 2026-11-29; the test that pins it says which request was sent. Anything
//! else here is marked as following from the rule rather than from a capture.
//!
//! Every captured request had the one fault and nothing else wrong with it,
//! so no capture says which fault DynamoDB reports when a request has two.
//! The local secondary index entries, the attribute name and the expression
//! values are each checked last, and the tests named for another fault hold
//! each request to the answer it had before these limits were enforced.

use dynoxide::Database;
use dynoxide::DynoxideError;
use dynoxide::actions::execute_statement::ExecuteStatementRequest;
use serde_json::{Value, json};

fn from<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

/// What a caller is told: the refusal in full, or that the write went through.
fn answer<T>(result: Result<T, DynoxideError>) -> String {
    match result {
        Ok(_) => "written".to_string(),
        Err(e) => format!("{e:?}"),
    }
}

fn statement(db: &Database, statement: String, parameter: &Value) -> Result<(), DynoxideError> {
    db.execute_statement(ExecuteStatementRequest {
        statement,
        parameters: Some(vec![from(parameter.clone())]),
        ..Default::default()
    })
    .map(|_| ())
}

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

/// A small item under the key the routes below write to, for the ones that
/// update an item.
fn seed(db: &Database, table: &str) {
    put(
        db,
        table,
        json!({"pk": {"S": "r"}, "sk": {"N": "1"}, "li": {"S": "idx"}}),
    )
    .unwrap();
}

/// The `data` value that brings the item `r` to `bytes` bytes.
fn data_for(bytes: usize) -> Value {
    item_of_size("r", bytes)["data"].clone()
}

fn first_error(
    result: Result<
        dynoxide::actions::batch_execute_statement::BatchExecuteStatementResponse,
        DynoxideError,
    >,
) -> String {
    match result {
        Ok(response) => match &response.responses[0].error {
            Some(error) => format!("{} {}", error.code, error.message),
            None => "written".to_string(),
        },
        Err(e) => format!("{e:?}"),
    }
}

const INSERT: &str = "VALUE {'pk': 'r', 'sk': 1, 'li': 'idx', 'data': ?}";
const UPDATE: &str = "SET \"data\" = ? WHERE pk = 'r' AND sk = 1";

/// A route that writes an item: it brings the item `r` of a table to a
/// number of bytes and says what it was told.
type Route = (&'static str, fn(&Database, &str, usize) -> String);

/// Every route but the three captured ones and import, which sizes nothing
/// on a table without a local secondary index.
fn uncaptured_routes() -> Vec<Route> {
    vec![
        ("UpdateItem with AttributeUpdates", |db, table, bytes| {
            seed(db, table);
            answer(db.update_item(from(json!({
                "TableName": table,
                "Key": key("r"),
                "AttributeUpdates": {"data": {"Action": "PUT", "Value": data_for(bytes)}}
            }))))
        }),
        ("a transacted Put", |db, table, bytes| {
            answer(db.transact_write_items(from(json!({"TransactItems": [
                {"Put": {"TableName": table, "Item": item_of_size("r", bytes)}}
            ]}))))
        }),
        ("a transacted Update", |db, table, bytes| {
            seed(db, table);
            answer(
                db.transact_write_items(from(json!({"TransactItems": [{"Update": {
                    "TableName": table,
                    "Key": key("r"),
                    "UpdateExpression": "SET #d = :v",
                    "ExpressionAttributeNames": {"#d": "data"},
                    "ExpressionAttributeValues": {":v": data_for(bytes)}
                }}]}))),
            )
        }),
        ("a PartiQL INSERT", |db, table, bytes| {
            answer(statement(
                db,
                format!("INSERT INTO \"{table}\" {INSERT}"),
                &data_for(bytes),
            ))
        }),
        ("a PartiQL UPDATE", |db, table, bytes| {
            seed(db, table);
            answer(statement(
                db,
                format!("UPDATE \"{table}\" {UPDATE}"),
                &data_for(bytes),
            ))
        }),
        ("an INSERT in BatchExecuteStatement", |db, table, bytes| {
            first_error(db.batch_execute_statement(from(json!({"Statements": [{
                "Statement": format!("INSERT INTO \"{table}\" {INSERT}"),
                "Parameters": [data_for(bytes)]
            }]}))))
        }),
        ("an UPDATE in BatchExecuteStatement", |db, table, bytes| {
            seed(db, table);
            first_error(db.batch_execute_statement(from(json!({"Statements": [{
                "Statement": format!("UPDATE \"{table}\" {UPDATE}"),
                "Parameters": [data_for(bytes)]
            }]}))))
        }),
        ("an INSERT in ExecuteTransaction", |db, table, bytes| {
            answer(db.execute_transaction(from(json!({"TransactStatements": [{
                "Statement": format!("INSERT INTO \"{table}\" {INSERT}"),
                "Parameters": [data_for(bytes)]
            }]}))))
        }),
        ("an UPDATE in ExecuteTransaction", |db, table, bytes| {
            seed(db, table);
            answer(db.execute_transaction(from(json!({"TransactStatements": [{
                "Statement": format!("UPDATE \"{table}\" {UPDATE}"),
                "Parameters": [data_for(bytes)]
            }]}))))
        }),
    ]
}

#[test]
fn every_other_route_counts_the_lsi_entry_in_its_own_words_for_an_item_over_400kb() {
    // Not captured on these routes. DynamoDB documents the limit as the
    // table's, so a route that stored what PutItem refuses would leave an
    // item the captured routes can no longer write. Each route answers a
    // 390,000-byte item on the table with the index as it answers one over
    // 400KB on the table without, and stores the same item there.
    let routes = uncaptured_routes();
    assert_eq!(routes.len(), 9);
    for (name, write) in routes {
        assert_eq!(write(&make_db(), PLAIN, 390_000), "written", "{name}");
        let over_400kb = write(&make_db(), PLAIN, MAX_ITEM_BYTES + 1);
        assert!(
            over_400kb.contains("has exceeded the maximum allowed size"),
            "{name}: {over_400kb}"
        );

        let db = make_db();
        assert_eq!(write(&db, WITH_LSI, 390_000), over_400kb, "{name}");
        let left = stored(&db, WITH_LSI, key("r"));
        assert!(
            left.is_none_or(|item| item.get("data").is_none()),
            "{name}: nothing is written"
        );
        // Half the limit fits with its entry, by every route.
        assert_eq!(
            write(&make_db(), WITH_LSI, MAX_ITEM_BYTES / 2),
            "written",
            "{name}"
        );
    }
}

#[test]
fn a_batch_over_a_limit_in_two_tables_is_answered_the_same_way_each_time() {
    // Not captured. The request's tables arrive in no order, so the pass
    // that checks these limits takes them by name: the same batch is not
    // refused for one table on one send and for the other on the next.
    let db = make_db();
    db.create_table(from(json!({
        "TableName": "AnIndexed",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "gpk", "AttributeType": "S"}
        ],
        "GlobalSecondaryIndexes": [{
            "IndexName": "gsi1",
            "KeySchema": [{"AttributeName": "gpk", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"}
        }],
        "BillingMode": "PAY_PER_REQUEST"
    })))
    .unwrap();
    let mut answers = std::collections::BTreeSet::new();
    for _ in 0..40 {
        let err = db
            .batch_write_item(from(json!({"RequestItems": {
                WITH_LSI: [{"PutRequest": {"Item": item_of_size("over", 390_000)}}],
                "AnIndexed": [{"PutRequest": {"Item": {
                    "pk": {"S": "p"}, "gpk": {"S": "g".repeat(2049)}
                }}}]
            }})))
            .unwrap_err();
        answers.insert(err.to_string());
    }
    assert_eq!(
        answers.into_iter().collect::<Vec<_>>(),
        [
            "One or more parameter values were invalid: Size limit exceeded for Index Key gpk \
             Actual Size: 2049 bytes Max Size: 2048 bytes IndexName: gsi1"
        ]
    );
}

#[test]
fn an_item_over_both_limits_is_refused_for_its_index_entries() {
    // Not captured: each limit was captured on a request over that limit
    // alone. An item over both is refused for its size with its entries.
    let db = make_db();
    let said = |result: Result<(), DynoxideError>| result.unwrap_err().to_string();
    let long_key = json!({"S": "k".repeat(1025)});
    let index_key_refusal = "One or more parameter values were invalid: Size limit exceeded \
                             for Index Key li Actual Size: 1025 bytes Max Size: 1024 bytes \
                             IndexName: lsi1";

    let mut sound_size = item_of_size("small", 2_000);
    sound_size["li"] = long_key.clone();
    let mut over_both = item_of_size("big", 390_000);
    over_both["li"] = long_key.clone();

    assert_eq!(
        said(put(&db, WITH_LSI, sound_size.clone())),
        index_key_refusal
    );
    assert_eq!(said(put(&db, WITH_LSI, over_both.clone())), PUT_REFUSAL);
    assert_eq!(
        said(batch_put(&db, WITH_LSI, vec![sound_size])),
        index_key_refusal
    );
    assert_eq!(said(batch_put(&db, WITH_LSI, vec![over_both])), PUT_REFUSAL);

    seed(&db, WITH_LSI);
    let update = |bytes: usize| {
        db.update_item(from(json!({
            "TableName": WITH_LSI,
            "Key": {"pk": {"S": "r"}, "sk": {"N": "1"}},
            "UpdateExpression": "SET li = :k, #d = :v",
            "ExpressionAttributeNames": {"#d": "data"},
            "ExpressionAttributeValues": {":k": long_key.clone(), ":v": data_for(bytes)}
        })))
        .map(|_| ())
    };
    assert_eq!(said(update(2_000)), index_key_refusal);
    assert_eq!(said(update(390_000)), UPDATE_REFUSAL);
}

#[test]
fn a_transacted_put_over_the_limit_with_its_entry_stops_the_whole_request() {
    // Not captured. A Put over 400KB is a ValidationException for the request
    // and not a cancellation, so this is too, and the sound action beside it
    // is not written.
    let db = make_db();
    let err = db
        .transact_write_items(from(json!({"TransactItems": [
            {"Put": {"TableName": WITH_LSI, "Item": item_of_size("sound", 100)}},
            {"Put": {"TableName": WITH_LSI, "Item": item_of_size("over", 390_000)}}
        ]})))
        .unwrap_err();
    assert!(
        matches!(&err, DynoxideError::ValidationException(message) if message == PUT_REFUSAL),
        "{err:?}"
    );
    assert_eq!(stored(&db, WITH_LSI, key("sound")), None);
    assert_eq!(stored(&db, WITH_LSI, key("over")), None);
    assert_eq!(index_count(&db, WITH_LSI, "sound"), 0);
}

#[test]
fn an_import_counts_the_lsi_entry_and_fails_whole() {
    // Not captured: an import has no DynamoDB counterpart. It takes PutItem's
    // words, and the sound item ahead of the oversized one is not imported.
    let db = make_db();
    let err = db
        .import_items(
            WITH_LSI,
            vec![
                from(item_of_size("sound", 100)),
                from(item_of_size("over", 390_000)),
            ],
            dynoxide::ImportOptions::default(),
        )
        .unwrap_err();
    assert_eq!(err.to_string(), PUT_REFUSAL);
    assert_eq!(stored(&db, WITH_LSI, key("sound")), None);
    assert_eq!(index_count(&db, WITH_LSI, "sound"), 0);

    // An item that fits beside no entry is imported, on a table without a
    // local secondary index.
    db.import_items(
        PLAIN,
        vec![from(item_of_size("fits", 390_000))],
        dynoxide::ImportOptions::default(),
    )
    .unwrap();
    assert!(stored(&db, PLAIN, key("fits")).is_some());
}

#[test]
fn an_import_holds_an_item_with_no_index_entry_to_400kb() {
    // Not captured. An item over 400KB on its own is refused in PutItem's
    // words, whether or not the table has a local secondary index, and the
    // import fails whole. Releases up to 1.8.2 stored it.
    let db = make_db();
    let over = |pk: &str| {
        let mut item = item_of_size(pk, MAX_ITEM_BYTES + 1);
        item.as_object_mut().unwrap().remove("li");
        item["more"] = json!({"S": "x"});
        let typed: dynoxide::types::Item = from(item.clone());
        assert_eq!(dynoxide::types::item_size(&typed), MAX_ITEM_BYTES + 1);
        item
    };
    for table in [WITH_LSI, PLAIN] {
        let err = db
            .import_items(
                table,
                vec![from(item_of_size("sound", 100)), from(over("over"))],
                dynoxide::ImportOptions::default(),
            )
            .unwrap_err();
        assert_eq!(err.to_string(), PUT_REFUSAL, "{table}");
        assert_eq!(stored(&db, table, key("sound")), None, "{table}");
        assert_eq!(stored(&db, table, key("over")), None, "{table}");
    }

    // One byte smaller, at exactly 400KB, the item is imported.
    let mut exact = item_of_size("exact", MAX_ITEM_BYTES);
    exact.as_object_mut().unwrap().remove("li");
    exact["more"] = json!({"S": "x"});
    let typed: dynoxide::types::Item = from(exact.clone());
    assert_eq!(dynoxide::types::item_size(&typed), MAX_ITEM_BYTES);
    db.import_items(PLAIN, vec![from(exact)], dynoxide::ImportOptions::default())
        .unwrap();
    assert!(stored(&db, PLAIN, key("exact")).is_some());
}

#[test]
fn an_item_over_the_limit_with_its_entry_and_another_fault_is_answered_for_the_fault() {
    // Not captured. Each request is answered as it is with an item of
    // 200,000 bytes, which fits beside its entry. When the limit was checked
    // earlier, PutItem with no sort key, a wrong-typed index key or a failing
    // condition and BatchWriteItem with a later item missing its sort key were
    // answered for the limit instead. The other cases got their present
    // answer then too, so they guard against a regression only.
    type Case = (&'static str, fn(&Database, usize) -> String);
    let cases: Vec<Case> = vec![
        ("PutItem with no sort key", |db, bytes| {
            let mut item = item_of_size("new", bytes);
            item.as_object_mut().unwrap().remove("sk");
            answer(put(db, WITH_LSI, item))
        }),
        ("PutItem with a wrong-typed index key", |db, bytes| {
            let mut item = item_of_size("new", bytes);
            item["li"] = json!({"N": "1"});
            answer(put(db, WITH_LSI, item))
        }),
        ("PutItem whose condition fails", |db, bytes| {
            answer(db.put_item(from(json!({
                "TableName": WITH_LSI,
                "Item": item_of_size("r", bytes),
                "ConditionExpression": "attribute_not_exists(pk)"
            }))))
        }),
        ("UpdateItem whose condition fails", |db, bytes| {
            answer(db.update_item(from(json!({
                "TableName": WITH_LSI,
                "Key": key("r"),
                "UpdateExpression": "SET #d = :v",
                "ConditionExpression": "attribute_not_exists(pk)",
                "ExpressionAttributeNames": {"#d": "data"},
                "ExpressionAttributeValues": {":v": data_for(bytes)}
            }))))
        }),
        (
            "UpdateItem setting the index key to the wrong type",
            |db, bytes| {
                answer(db.update_item(from(json!({
                    "TableName": WITH_LSI,
                    "Key": key("r"),
                    "UpdateExpression": "SET #d = :v, li = :n",
                    "ExpressionAttributeNames": {"#d": "data"},
                    "ExpressionAttributeValues": {":v": data_for(bytes), ":n": {"N": "1"}}
                }))))
            },
        ),
        (
            "BatchWriteItem that also names a missing table",
            |db, bytes| {
                answer(db.batch_write_item(from(json!({"RequestItems": {
                    WITH_LSI: [{"PutRequest": {"Item": item_of_size("new", bytes)}}],
                    "Absent": [{"PutRequest": {"Item": key("other")}}]
                }}))))
            },
        ),
        (
            "BatchWriteItem with a later item missing its sort key",
            |db, bytes| {
                answer(db.batch_write_item(from(json!({"RequestItems": {WITH_LSI: [
                    {"PutRequest": {"Item": item_of_size("new", bytes)}},
                    {"PutRequest": {"Item": {"pk": {"S": "keyless"}}}}
                ]}}))))
            },
        ),
        ("a transacted Put whose condition fails", |db, bytes| {
            answer(
                db.transact_write_items(from(json!({"TransactItems": [{"Put": {
                    "TableName": WITH_LSI,
                    "Item": item_of_size("new", bytes),
                    "ConditionExpression": "attribute_exists(pk)"
                }}]}))),
            )
        }),
        ("a transacted Put beside a check that fails", |db, bytes| {
            answer(db.transact_write_items(from(json!({"TransactItems": [
                {"Put": {"TableName": WITH_LSI, "Item": item_of_size("new", bytes)}},
                {"ConditionCheck": {
                    "TableName": WITH_LSI,
                    "Key": key("r"),
                    "ConditionExpression": "attribute_not_exists(pk)"
                }}
            ]}))))
        }),
        (
            "a transacted Update beside a check that fails",
            |db, bytes| {
                answer(db.transact_write_items(from(json!({"TransactItems": [
                    {"Update": {
                        "TableName": WITH_LSI,
                        "Key": key("r"),
                        "UpdateExpression": "SET #d = :v",
                        "ExpressionAttributeNames": {"#d": "data"},
                        "ExpressionAttributeValues": {":v": data_for(bytes)}
                    }},
                    {"ConditionCheck": {
                        "TableName": WITH_LSI,
                        "Key": key("other"),
                        "ConditionExpression": "attribute_exists(pk)"
                    }}
                ]}))))
            },
        ),
        ("a PartiQL INSERT over an item that exists", |db, bytes| {
            answer(statement(
                db,
                format!("INSERT INTO \"{WITH_LSI}\" {INSERT}"),
                &data_for(bytes),
            ))
        }),
        (
            "ExecuteTransaction with a later statement that fails",
            |db, bytes| {
                answer(db.execute_transaction(from(json!({"TransactStatements": [
                    {
                        "Statement": format!(
                            "INSERT INTO \"{WITH_LSI}\" \
                             VALUE {{'pk': 'new', 'sk': 1, 'li': 'idx', 'data': ?}}"
                        ),
                        "Parameters": [data_for(bytes)]
                    },
                    {"Statement": format!(
                        "UPDATE \"{WITH_LSI}\" SET x = 'y' WHERE pk = 'absent' AND sk = 1"
                    )}
                ]}))))
            },
        ),
        (
            "an import with a later item missing its sort key",
            |db, bytes| {
                answer(db.import_items(
                    WITH_LSI,
                    vec![
                        from(item_of_size("new", bytes)),
                        from(json!({"pk": {"S": "keyless"}})),
                    ],
                    dynoxide::ImportOptions::default(),
                ))
            },
        ),
    ];
    assert_eq!(cases.len(), 13);
    for (name, send) in cases {
        let seeded = || {
            let db = make_db();
            seed(&db, WITH_LSI);
            db
        };
        let fitting = send(&seeded(), 200_000);
        assert_ne!(fitting, "written", "{name}: the other fault is not one");
        assert!(!fitting.contains("maximum allowed size"), "{name}");

        let db = seeded();
        assert_eq!(send(&db, 390_000), fitting, "{name}");
        assert_eq!(stored(&db, WITH_LSI, key("new")), None, "{name}");
        assert_eq!(
            stored(&db, WITH_LSI, key("r")),
            Some(json!({"pk": {"S": "r"}, "sk": {"N": "1"}, "li": {"S": "idx"}})),
            "{name}"
        );
    }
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

#[test]
fn an_overlong_attribute_name_beside_another_fault_is_answered_for_the_fault() {
    // Not captured. Each request is answered as it is with a name of 65,535
    // bytes, the longest that is stored.
    type Case = (&'static str, fn(&Database, usize) -> String);
    let cases: Vec<Case> = vec![
        ("a table that does not exist", |db, len| {
            answer(put(db, "Absent", named("new", len)))
        }),
        ("a ReturnValues PutItem does not take", |db, len| {
            answer(db.put_item(from(json!({
                "TableName": HASH_ONLY, "Item": named("new", len), "ReturnValues": "UPDATED_NEW"
            }))))
        }),
        ("a value the condition does not use", |db, len| {
            answer(db.put_item(from(json!({
                "TableName": HASH_ONLY,
                "Item": named("new", len),
                "ConditionExpression": "attribute_not_exists(pk)",
                "ExpressionAttributeValues": {":unused": {"S": "v"}}
            }))))
        }),
        ("an empty set", |db, len| {
            let mut item = named("new", len);
            item["empty"] = json!({"SS": []});
            answer(put(db, HASH_ONLY, item))
        }),
        ("a value nested too deeply", |db, len| {
            let mut item = named("new", len);
            let mut nested = json!({"S": "leaf"});
            for _ in 0..33 {
                nested = json!({"L": [nested]});
            }
            item["nested"] = nested;
            answer(put(db, HASH_ONLY, item))
        }),
        ("an item over 400KB", |db, len| {
            let mut item = named("new", len);
            item["blob"] = json!({"S": "x".repeat(400 * 1024)});
            answer(put(db, HASH_ONLY, item))
        }),
        ("no partition key", |db, len| {
            let mut item = named("new", len);
            item.as_object_mut().unwrap().remove("pk");
            answer(put(db, HASH_ONLY, item))
        }),
        ("a partition key of the wrong type", |db, len| {
            let mut item = named("new", len);
            item["pk"] = json!({"N": "1"});
            answer(put(db, HASH_ONLY, item))
        }),
        ("a condition that fails", |db, len| {
            answer(db.put_item(from(json!({
                "TableName": HASH_ONLY,
                "Item": named("new", len),
                "ConditionExpression": "attribute_exists(pk)"
            }))))
        }),
    ];
    assert_eq!(cases.len(), 9);
    for (name, send) in cases {
        let longest = send(&make_db(), 65_535);
        assert_ne!(longest, "written", "{name}: the other fault is not one");
        assert!(!longest.contains("Attribute name is too large"), "{name}");

        let db = make_db();
        assert_eq!(send(&db, 65_536), longest, "{name}");
        assert_eq!(
            stored(&db, HASH_ONLY, json!({"pk": {"S": "new"}})),
            None,
            "{name}"
        );
    }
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

/// An update that would store nothing, REMOVE and DELETE alone at a key with
/// no item, is held to the same 2 MB: it is refused as it is at a key that
/// holds an item, and still stores nothing. Not captured: the request
/// captured over 2 MB updated an item that was there.
#[test]
fn an_update_that_stores_nothing_is_held_to_2_mb_of_values_too() {
    let db = make_db();
    let request = |pk: &str| {
        let mut request = update_with_oversized_values(pk);
        request["UpdateExpression"] = json!("REMOVE marker DELETE tags :m2");
        request["ConditionExpression"] =
            json!("attribute_not_exists(nope) OR :o0 = :o1 OR :o2 = :o3 OR :o4 = :o5");
        request["ExpressionAttributeValues"][":m2"] = json!({"SS": ["written2"]});
        request
    };
    put(
        &db,
        HASH_ONLY,
        json!({"pk": {"S": "row"}, "marker": {"S": "initial"}}),
    )
    .unwrap();
    for pk in ["row", "absent"] {
        let err = db
            .update_item(serde_json::from_value(request(pk)).unwrap())
            .expect_err(pk);
        assert_eq!(err.to_string(), VALUES_TOO_LARGE, "{pk}");
    }
    assert_eq!(stored(&db, HASH_ONLY, json!({"pk": {"S": "absent"}})), None);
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

#[test]
fn expression_values_over_2_mb_beside_another_fault_are_answered_for_the_fault() {
    // Not captured: the one request captured over 2 MB had a condition that
    // passed and an update DynamoDB would otherwise have applied. Each request
    // here is the captured one with a fault added, and is answered as it is
    // with six values of 1,000 bytes in place of six of 490 KB.
    type Case = (&'static str, fn(&mut Value));
    let cases: Vec<Case> = vec![
        ("a value nothing uses", |request| {
            request["ExpressionAttributeValues"][":unused"] = json!({"S": "v"});
        }),
        ("a value that is not defined", |request| {
            request["UpdateExpression"] = json!("SET marker = :m2, other = :nope");
        }),
        ("an UpdateExpression that does not parse", |request| {
            request["UpdateExpression"] = json!("SET marker = = :m2");
        }),
        ("a reserved word", |request| {
            request["UpdateExpression"] = json!("SET name = :m2");
        }),
        ("a table that does not exist", |request| {
            request["TableName"] = json!("Absent");
        }),
        ("a key of the wrong type", |request| {
            request["Key"] = json!({"pk": {"N": "1"}});
        }),
        ("a condition that fails", |request| {
            request["ConditionExpression"] =
                json!("attribute_not_exists(pk) OR :o0 = :o1 OR :o2 = :o3 OR :o4 = :o5");
        }),
        ("a key attribute as the target", |request| {
            request["UpdateExpression"] = json!("SET pk = :m2");
        }),
        ("an item the update would take over 400KB", |request| {
            request["UpdateExpression"] = json!("SET marker = :m2, a = :o0, b = :o1");
            request["ConditionExpression"] =
                json!("attribute_exists(pk) OR :o2 = :o3 OR :o4 = :o5");
            // Enough for the item alone: two values of 210,000 bytes.
            for name in [":o0", ":o1"] {
                request["ExpressionAttributeValues"][name] = json!({"S": "z".repeat(210_000)});
            }
        }),
    ];
    assert_eq!(cases.len(), 9);
    for (name, add_the_fault) in cases {
        let send = |fill: usize| {
            let db = make_db();
            let row = json!({"pk": {"S": "row"}, "marker": {"S": "initial"}});
            put(&db, HASH_ONLY, row.clone()).unwrap();
            let mut request = update_with_oversized_values("row");
            for i in 0..6 {
                request["ExpressionAttributeValues"][format!(":o{i}")] =
                    json!({"S": i.to_string().repeat(fill)});
            }
            add_the_fault(&mut request);
            let answer = answer(db.update_item(from(request)));
            assert_eq!(
                stored(&db, HASH_ONLY, json!({"pk": {"S": "row"}})),
                Some(row),
                "{name}"
            );
            answer
        };
        let small = send(1_000);
        assert_ne!(small, "written", "{name}: the other fault is not one");
        assert!(!small.contains("exceeds max size"), "{name}");
        assert_eq!(send(490 * 1024), small, "{name}");
    }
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
        // The captured request was sent to an item that exists, so its
        // condition passes.
        let row = json!({"pk": {"S": "row"}, "marker": {"S": "initial"}});
        assert_eq!(answer(&url, "PutItem", put(HASH_ONLY, row)).await.0, 200);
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

/// Not captured: a write whose condition breaks an operand rule, comparing an
/// operand with itself, and whose item is under 400 KB alone and over it with
/// its ALL-projected local index entry. The condition holds for the absent
/// item, so nothing else stops the write. The operand rule refused it before
/// the index entry was counted, so it is the one reported, by PutItem,
/// UpdateItem and both in a transaction. Nothing is written.
#[test]
fn a_conditions_operand_rule_is_reported_ahead_of_the_lsi_entry_limit() {
    let db = make_db();
    let condition = "attribute_not_exists(#d) OR #d = #d";
    let detail = "Invalid ConditionExpression: The first operand must be distinct from the \
                  remaining operands for this operator or function; operator: =, first \
                  operand: [data]";
    let put = json!({
        "TableName": WITH_LSI, "Item": item_of_size("op", 390_000),
        "ConditionExpression": condition, "ExpressionAttributeNames": {"#d": "data"}
    });
    let update = json!({
        "TableName": WITH_LSI, "Key": key("op"),
        "UpdateExpression": "SET li = :l, #d = :v", "ConditionExpression": condition,
        "ExpressionAttributeNames": {"#d": "data"},
        "ExpressionAttributeValues": {":l": {"S": "idx"}, ":v": {"S": "y".repeat(390_000)}}
    });
    let transact = |action: &str, body: &Value| {
        answer(db.transact_write_items(from(json!({"TransactItems": [{action: body}]}))))
    };
    let answers = [
        ("PutItem", answer(db.put_item(from(put.clone())))),
        ("UpdateItem", answer(db.update_item(from(update.clone())))),
        ("a transaction's Put", transact("Put", &put)),
        ("a transaction's Update", transact("Update", &update)),
    ];
    for (route, said) in &answers {
        assert!(said.starts_with("ValidationException("), "{route}: {said}");
        assert!(said.contains(detail), "{route}: {said}");
    }
    assert_eq!(answers.len(), 4);
    assert_eq!(stored(&db, WITH_LSI, key("op")), None);
}
