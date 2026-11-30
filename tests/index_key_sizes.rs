//! The size limit on a secondary index key value.
//!
//! Captured on DynamoDB in eu-west-2 on 2026-11-29 for a 2,049-byte partition
//! key of a global secondary index: BatchWriteItem refuses the whole batch and
//! UpdateItem refuses the update, both in the words of `over_limit` below, and
//! neither writes anything. A 2,048-byte value is accepted and can be queried
//! on the index. Each request had nothing else wrong with it.
//!
//! Everything else here is taken from that capture and was not captured, and
//! the test that holds it says so: the other routes that write an item; a
//! sort key attribute's limit of 1,024 bytes, which is the table sort key's;
//! a table's own key attribute keeping the table's limits when an index
//! reuses it; each attribute of a multi-attribute key held on its own; an
//! item refused although it would not be in the index; and where the refusal
//! sits among a request's other faults, which is last, so that a request
//! with another fault gets the answer it had before the limit was enforced.

use dynoxide::Database;
use dynoxide::DynoxideError;
use dynoxide::actions::execute_statement::ExecuteStatementRequest;
use serde_json::{Value, json};

const TABLE: &str = "IdxSizes";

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

fn statement(db: &Database, statement: &str, parameter: &str) -> Result<(), DynoxideError> {
    db.execute_statement(ExecuteStatementRequest {
        statement: statement.to_string(),
        parameters: Some(vec![dynoxide::AttributeValue::S(parameter.to_string())]),
        ..Default::default()
    })
    .map(|_| ())
}

/// A table with a global index on `gpk`, another sorted by `gsk`, and a local
/// index sorted by `lsk`.
fn make_db() -> Database {
    let db = Database::memory().unwrap();
    db.create_table(
        serde_json::from_value(json!({
            "TableName": TABLE,
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"}
            ],
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"},
                {"AttributeName": "gpk", "AttributeType": "S"},
                {"AttributeName": "gsk", "AttributeType": "B"},
                {"AttributeName": "lsk", "AttributeType": "S"}
            ],
            "GlobalSecondaryIndexes": [{
                "IndexName": "gsi1",
                "KeySchema": [{"AttributeName": "gpk", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            }, {
                "IndexName": "gsi2",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "gsk", "KeyType": "RANGE"}
                ],
                "Projection": {"ProjectionType": "KEYS_ONLY"}
            }],
            "LocalSecondaryIndexes": [{
                "IndexName": "lsi1",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "lsk", "KeyType": "RANGE"}
                ],
                "Projection": {"ProjectionType": "KEYS_ONLY"}
            }],
            "BillingMode": "PAY_PER_REQUEST"
        }))
        .unwrap(),
    )
    .unwrap();
    db
}

fn over_limit(attr: &str, actual: usize, max: usize, index: &str) -> String {
    format!(
        "One or more parameter values were invalid: Size limit exceeded for Index Key {attr} \
         Actual Size: {actual} bytes Max Size: {max} bytes IndexName: {index}"
    )
}

fn key(pk: &str) -> Value {
    json!({"pk": {"S": pk}, "sk": {"S": "s"}})
}

fn item(pk: &str, gpk_len: usize) -> Value {
    json!({"pk": {"S": pk}, "sk": {"S": "s"}, "gpk": {"S": "g".repeat(gpk_len)}})
}

fn put(db: &Database, item: Value) -> Result<(), String> {
    db.put_item(serde_json::from_value(json!({"TableName": TABLE, "Item": item})).unwrap())
        .map(|_| ())
        .map_err(|e| e.to_string())
}

fn update(db: &Database, pk: &str, attr: &str, value: Value) -> Result<(), String> {
    db.update_item(
        serde_json::from_value(json!({
            "TableName": TABLE,
            "Key": key(pk),
            "UpdateExpression": format!("SET {attr} = :v"),
            "ExpressionAttributeValues": {":v": value}
        }))
        .unwrap(),
    )
    .map(|_| ())
    .map_err(|e| e.to_string())
}

fn stored(db: &Database, pk: &str) -> Option<Value> {
    db.get_item(
        serde_json::from_value(json!({"TableName": TABLE, "Key": key(pk), "ConsistentRead": true}))
            .unwrap(),
    )
    .unwrap()
    .item
    .map(|item| serde_json::to_value(item).unwrap())
}

fn index_count(db: &Database, gpk: &str) -> usize {
    db.query(
        serde_json::from_value(json!({
            "TableName": TABLE,
            "IndexName": "gsi1",
            "KeyConditionExpression": "gpk = :g",
            "ExpressionAttributeValues": {":g": {"S": gpk}}
        }))
        .unwrap(),
    )
    .unwrap()
    .count
}

#[test]
fn put_item_refuses_an_index_partition_key_over_2048_bytes_and_stores_one_at_it() {
    // Not captured on PutItem: it follows BatchWriteItem, which was.
    let db = make_db();
    assert_eq!(
        put(&db, item("over", 2049)).unwrap_err(),
        over_limit("gpk", 2049, 2048, "gsi1")
    );
    assert_eq!(stored(&db, "over"), None);

    put(&db, item("at", 2048)).unwrap();
    assert_eq!(index_count(&db, &"g".repeat(2048)), 1);
}

#[test]
fn update_item_refuses_an_index_partition_key_over_2048_bytes_and_creates_nothing() {
    // The captured shape: the update would create the item.
    let db = make_db();
    assert_eq!(
        update(&db, "over", "gpk", json!({"S": "g".repeat(2049)})).unwrap_err(),
        over_limit("gpk", 2049, 2048, "gsi1")
    );
    assert_eq!(stored(&db, "over"), None);

    update(&db, "at", "gpk", json!({"S": "g".repeat(2048)})).unwrap();
    assert_eq!(index_count(&db, &"g".repeat(2048)), 1);
}

#[test]
fn update_item_leaves_a_stored_item_and_its_index_entry_alone_when_refused() {
    let db = make_db();
    put(
        &db,
        json!({"pk": {"S": "p"}, "sk": {"S": "s"}, "gpk": {"S": "small"}}),
    )
    .unwrap();
    let before = stored(&db, "p");

    assert_eq!(
        update(&db, "p", "gpk", json!({"S": "g".repeat(3000)})).unwrap_err(),
        over_limit("gpk", 3000, 2048, "gsi1")
    );
    assert_eq!(stored(&db, "p"), before);
    assert_eq!(index_count(&db, "small"), 1);

    // The legacy parameter goes through the same check.
    let err = db
        .update_item(
            serde_json::from_value(json!({
                "TableName": TABLE,
                "Key": key("p"),
                "AttributeUpdates": {
                    "gpk": {"Action": "PUT", "Value": {"S": "g".repeat(2049)}}
                }
            }))
            .unwrap(),
        )
        .unwrap_err();
    assert_eq!(err.to_string(), over_limit("gpk", 2049, 2048, "gsi1"));
    assert_eq!(stored(&db, "p"), before);
}

/// A table whose item `p` holds a 2,049-byte `gpk` from before the index on
/// it existed, which is how a table comes to hold one.
fn db_with_an_oversized_index_key_stored() -> Database {
    let db = Database::memory().unwrap();
    db.create_table(
        serde_json::from_value(json!({
            "TableName": TABLE,
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"}
            ],
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"}
            ],
            "BillingMode": "PAY_PER_REQUEST"
        }))
        .unwrap(),
    )
    .unwrap();
    put(&db, item("p", 2049)).unwrap();
    db.update_table(
        serde_json::from_value(json!({
            "TableName": TABLE,
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"},
                {"AttributeName": "gpk", "AttributeType": "S"}
            ],
            "GlobalSecondaryIndexUpdates": [{"Create": {
                "IndexName": "gsi1",
                "KeySchema": [{"AttributeName": "gpk", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            }}]
        }))
        .unwrap(),
    )
    .unwrap();

    db
}

#[test]
fn an_update_that_leaves_an_oversized_index_key_alone_is_not_refused_for_it() {
    // Not captured. An update is held to the limit for what it writes, so a
    // statement that does not name the attribute goes through on every route.
    let db = db_with_an_oversized_index_key_stored();
    update(&db, "p", "untouched", json!({"S": "x"})).unwrap();
    db.update_item(from(json!({
        "TableName": TABLE,
        "Key": key("p"),
        "AttributeUpdates": {"legacy": {"Action": "PUT", "Value": {"S": "x"}}}
    })))
    .unwrap();
    db.transact_write_items(from(json!({"TransactItems": [{"Update": {
        "TableName": TABLE,
        "Key": key("p"),
        "UpdateExpression": "SET transacted = :v",
        "ExpressionAttributeValues": {":v": {"S": "x"}}
    }}]})))
    .unwrap();
    statement(
        &db,
        &format!("UPDATE \"{TABLE}\" SET partiql = ? WHERE pk = 'p' AND sk = 's'"),
        "x",
    )
    .unwrap();

    let after = stored(&db, "p").unwrap();
    assert_eq!(after["gpk"], json!({"S": "g".repeat(2049)}));
    for written in ["untouched", "legacy", "transacted", "partiql"] {
        assert_eq!(after[written], json!({"S": "x"}), "{written}");
    }

    assert_eq!(
        update(&db, "p", "gpk", json!({"S": "g".repeat(2050)})).unwrap_err(),
        over_limit("gpk", 2050, 2048, "gsi1")
    );
}

#[test]
fn an_update_that_names_an_oversized_index_key_is_refused_even_at_the_stored_value() {
    // Not captured. PutItem of the item as it is stored is refused, so an
    // update that writes the same value to the attribute is refused as well,
    // on every route: the routes agree about what may be written.
    let db = db_with_an_oversized_index_key_stored();
    let before = stored(&db, "p");
    let same = "g".repeat(2049);
    let refusal = over_limit("gpk", 2049, 2048, "gsi1");

    assert_eq!(put(&db, item("p", 2049)).unwrap_err(), refusal);
    assert_eq!(
        update(&db, "p", "gpk", json!({"S": same})).unwrap_err(),
        refusal
    );
    let keeping = db.update_item(from(json!({
        "TableName": TABLE,
        "Key": key("p"),
        "UpdateExpression": "SET gpk = if_not_exists(gpk, :v)",
        "ExpressionAttributeValues": {":v": {"S": "small"}}
    })));
    assert_eq!(keeping.unwrap_err().to_string(), refusal);
    let legacy = db.update_item(from(json!({
        "TableName": TABLE,
        "Key": key("p"),
        "AttributeUpdates": {"gpk": {"Action": "PUT", "Value": {"S": same}}}
    })));
    assert_eq!(legacy.unwrap_err().to_string(), refusal);
    let transacted = db.transact_write_items(from(json!({"TransactItems": [{"Update": {
        "TableName": TABLE,
        "Key": key("p"),
        "UpdateExpression": "SET gpk = :v",
        "ExpressionAttributeValues": {":v": {"S": same}}
    }}]})));
    match transacted.unwrap_err() {
        DynoxideError::TransactionCanceledException(_, reasons) => {
            assert_eq!(reasons[0].code, "ValidationError");
            assert_eq!(reasons[0].message.as_deref(), Some(refusal.as_str()));
        }
        other => panic!("expected a cancellation, got {other:?}"),
    }
    let partiql = statement(
        &db,
        &format!("UPDATE \"{TABLE}\" SET gpk = ? WHERE pk = 'p' AND sk = 's'"),
        &same,
    );
    assert_eq!(partiql.unwrap_err().to_string(), refusal);

    assert_eq!(stored(&db, "p"), before);
}

#[test]
fn batch_write_item_refuses_the_whole_batch_and_writes_neither_item() {
    // The captured shape: a sound item ahead of the oversized one.
    let db = make_db();
    let err = db
        .batch_write_item(
            serde_json::from_value(json!({
                "RequestItems": {TABLE: [
                    {"PutRequest": {"Item": json!({
                        "pk": {"S": "valid"}, "sk": {"S": "s"}, "gpk": {"S": "g-valid"}
                    })}},
                    {"PutRequest": {"Item": item("bad", 2049)}}
                ]}
            }))
            .unwrap(),
        )
        .unwrap_err();
    assert_eq!(err.to_string(), over_limit("gpk", 2049, 2048, "gsi1"));
    assert_eq!(stored(&db, "valid"), None);
    assert_eq!(stored(&db, "bad"), None);
    assert_eq!(index_count(&db, "g-valid"), 0);
}

#[test]
fn a_transaction_cancels_on_an_oversized_index_key_and_writes_nothing() {
    let db = make_db();
    put(
        &db,
        json!({"pk": {"S": "p"}, "sk": {"S": "s"}, "gpk": {"S": "small"}}),
    )
    .unwrap();

    let actions = [
        json!({"Put": {"TableName": TABLE, "Item": item("new", 2049)}}),
        json!({"Update": {
            "TableName": TABLE,
            "Key": key("p"),
            "UpdateExpression": "SET gpk = :v",
            "ExpressionAttributeValues": {":v": {"S": "g".repeat(2049)}}
        }}),
    ];
    for action in actions {
        let sibling = json!({"Put": {"TableName": TABLE, "Item": {
            "pk": {"S": "sibling"}, "sk": {"S": "s"}
        }}});
        let err = db
            .transact_write_items(
                serde_json::from_value(json!({"TransactItems": [sibling, action]})).unwrap(),
            )
            .unwrap_err();
        match err {
            DynoxideError::TransactionCanceledException(_, reasons) => {
                assert_eq!(reasons[0].code, "None");
                assert_eq!(reasons[1].code, "ValidationError");
                assert_eq!(
                    reasons[1].message.as_deref(),
                    Some(over_limit("gpk", 2049, 2048, "gsi1").as_str())
                );
            }
            other => panic!("expected a cancellation, got {other:?}"),
        }
        assert_eq!(stored(&db, "sibling"), None);
        assert_eq!(stored(&db, "new"), None);
        assert_eq!(index_count(&db, "small"), 1);
    }
}

#[test]
fn partiql_insert_and_update_refuse_an_oversized_index_key() {
    let db = make_db();
    let statement = |statement: &str| {
        db.execute_statement(ExecuteStatementRequest {
            statement: statement.to_string(),
            parameters: Some(vec![dynoxide::AttributeValue::S("g".repeat(2049))]),
            ..Default::default()
        })
        .map(|_| ())
        .map_err(|e| e.to_string())
    };

    assert_eq!(
        statement(&format!(
            "INSERT INTO \"{TABLE}\" VALUE {{'pk': 'new', 'sk': 's', 'gpk': ?}}"
        ))
        .unwrap_err(),
        over_limit("gpk", 2049, 2048, "gsi1")
    );
    assert_eq!(stored(&db, "new"), None);

    put(
        &db,
        json!({"pk": {"S": "p"}, "sk": {"S": "s"}, "gpk": {"S": "small"}}),
    )
    .unwrap();
    let before = stored(&db, "p");
    assert_eq!(
        statement(&format!(
            "UPDATE \"{TABLE}\" SET gpk = ? WHERE pk = 'p' AND sk = 's'"
        ))
        .unwrap_err(),
        over_limit("gpk", 2049, 2048, "gsi1")
    );
    assert_eq!(stored(&db, "p"), before);
    assert_eq!(index_count(&db, "small"), 1);
}

#[test]
fn an_import_refuses_an_oversized_index_key() {
    // Not captured: an import has no DynamoDB counterpart. It fails whole, so
    // the sound item ahead of the oversized one is not imported either.
    let db = make_db();
    let items = vec![
        dynoxide::item! { "pk" => "sound", "sk" => "s" },
        dynoxide::item! { "pk" => "p", "sk" => "s", "gpk" => "g".repeat(2049) },
    ];
    let err = db
        .import_items(TABLE, items, dynoxide::ImportOptions::default())
        .unwrap_err();
    assert!(
        err.to_string()
            .contains(&over_limit("gpk", 2049, 2048, "gsi1")),
        "{err}"
    );
    assert_eq!(stored(&db, "p"), None);
    assert_eq!(stored(&db, "sound"), None);
}

/// A table whose partition key is also the sort key of the global index
/// `flip`, with a second index, `multi`, keyed on two partition key
/// attributes and a sort key attribute.
fn flip_db() -> Database {
    let db = Database::memory().unwrap();
    db.create_table(from(json!({
        "TableName": TABLE,
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"}
        ],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
            {"AttributeName": "fk", "AttributeType": "S"},
            {"AttributeName": "h1", "AttributeType": "S"},
            {"AttributeName": "h2", "AttributeType": "S"},
            {"AttributeName": "r", "AttributeType": "S"}
        ],
        "GlobalSecondaryIndexes": [{
            "IndexName": "flip",
            "KeySchema": [
                {"AttributeName": "fk", "KeyType": "HASH"},
                {"AttributeName": "pk", "KeyType": "RANGE"}
            ],
            "Projection": {"ProjectionType": "ALL"}
        }, {
            "IndexName": "multi",
            "KeySchema": [
                {"AttributeName": "h1", "KeyType": "HASH"},
                {"AttributeName": "h2", "KeyType": "HASH"},
                {"AttributeName": "r", "KeyType": "RANGE"}
            ],
            "Projection": {"ProjectionType": "KEYS_ONLY"}
        }],
        "BillingMode": "PAY_PER_REQUEST"
    })))
    .unwrap();
    db
}

#[test]
fn a_table_key_reused_as_an_index_sort_key_keeps_the_tables_own_limit() {
    // Not captured. A table's partition key may be 2,048 bytes long, and no
    // capture says an index that uses it as a sort key shortens that, so
    // every route stores such an item and puts it in the index, as it always
    // did.
    for len in [1025, 2048] {
        let db = flip_db();
        let pk = "p".repeat(len);
        let key = |sk: &str| json!({"pk": {"S": pk}, "sk": {"S": sk}});
        let item = |sk: &str| json!({"pk": {"S": pk}, "sk": {"S": sk}, "fk": {"S": "f"}});
        let insert = |sk: &str, other: &str| {
            format!("INSERT INTO \"{TABLE}\" VALUE {{'pk': ?, 'sk': '{sk}'{other}}}")
        };

        put(&db, item("put")).unwrap();
        db.batch_write_item(from(
            json!({"RequestItems": {TABLE: [{"PutRequest": {"Item": item("batch")}}]}}),
        ))
        .unwrap();
        db.transact_write_items(from(json!({"TransactItems": [
            {"Put": {"TableName": TABLE, "Item": item("transacted put")}},
            {"Update": {
                "TableName": TABLE,
                "Key": key("transacted update"),
                "UpdateExpression": "SET fk = :f",
                "ExpressionAttributeValues": {":f": {"S": "f"}}
            }}
        ]})))
        .unwrap();
        statement(&db, &insert("insert", ", 'fk': 'f'"), &pk).unwrap();
        db.update_item(from(json!({
            "TableName": TABLE,
            "Key": key("update"),
            "UpdateExpression": "SET fk = :f",
            "ExpressionAttributeValues": {":f": {"S": "f"}}
        })))
        .unwrap();
        db.update_item(from(json!({
            "TableName": TABLE,
            "Key": key("legacy"),
            "AttributeUpdates": {"fk": {"Action": "PUT", "Value": {"S": "f"}}}
        })))
        .unwrap();
        db.import_items(
            TABLE,
            vec![from(item("import"))],
            dynoxide::ImportOptions::default(),
        )
        .unwrap();
        // An item with no `fk` is in neither index, and is stored all the
        // same. A PartiQL UPDATE then puts it in `flip`.
        statement(&db, &insert("sparse", ""), &pk).unwrap();
        statement(
            &db,
            &format!("UPDATE \"{TABLE}\" SET fk = 'f' WHERE pk = ? AND sk = 'sparse'"),
            &pk,
        )
        .unwrap();

        let indexed = db
            .query(from(json!({
                "TableName": TABLE,
                "IndexName": "flip",
                "KeyConditionExpression": "fk = :f",
                "ExpressionAttributeValues": {":f": {"S": "f"}}
            })))
            .unwrap();
        assert_eq!(indexed.count, 9, "a {len}-byte table partition key");
    }

    // The table's own limit is the one that applies, and is reported as the
    // table's.
    let db = flip_db();
    let over = json!({"pk": {"S": "p".repeat(2049)}, "sk": {"S": "s"}, "fk": {"S": "f"}});
    assert_eq!(
        put(&db, over).unwrap_err(),
        "One or more parameter values were invalid: Size of hashkey has exceeded the maximum \
         size limit of2048 bytes"
    );
}

#[test]
fn each_attribute_of_a_multi_attribute_index_key_is_held_to_the_limit_on_its_own() {
    // Not captured. Two partition key attributes of 2,048 bytes each are
    // stored; either one a byte longer is refused, naming it.
    let db = flip_db();
    let with = |pk: &str, h1: usize, h2: Option<usize>| {
        let mut item = key(pk);
        item["h1"] = json!({"S": "a".repeat(h1)});
        item["r"] = json!({"S": "r"});
        if let Some(h2) = h2 {
            item["h2"] = json!({"S": "b".repeat(h2)});
        }
        item
    };
    put(&db, with("both at the limit", 2048, Some(2048))).unwrap();
    assert_eq!(
        put(&db, with("second over", 2048, Some(2049))).unwrap_err(),
        over_limit("h2", 2049, 2048, "multi")
    );
    assert_eq!(stored(&db, "second over"), None);

    // Not captured either: an item with no `h2` would not be in the index,
    // and is refused for its `h1` all the same.
    put(&db, with("outside the index", 2048, None)).unwrap();
    assert_eq!(
        put(&db, with("outside and over", 2049, None)).unwrap_err(),
        over_limit("h1", 2049, 2048, "multi")
    );
    assert_eq!(stored(&db, "outside and over"), None);
}

#[test]
fn a_request_with_another_fault_is_answered_for_that_fault() {
    // Not captured: each captured request had an oversized index key and
    // nothing else wrong with it, so no capture says which fault DynamoDB
    // reports when there are two. The limit is checked last, and each request
    // here gets the answer it gets with the key at 2,048 bytes, where the
    // limit plays no part. A few cases (PutItem with no sort key, both
    // UpdateItem cases with a condition or an unused value, and the PartiQL
    // UPDATE of an absent item) got that answer when the limit was checked
    // earlier too, so they only guard against a regression. Every operation
    // has at least one other case that the earlier order answered for the
    // limit instead.
    type Case = (&'static str, fn(&Database, usize) -> String);
    let cases: Vec<Case> = vec![
        ("PutItem whose condition fails", |db, len| {
            answer(db.put_item(from(json!({
                "TableName": TABLE,
                "Item": item("p", len),
                "ConditionExpression": "attribute_not_exists(pk)"
            }))))
        }),
        (
            "PutItem with a wrong-typed key of another index",
            |db, len| {
                let mut both = item("new", len);
                both["gsk"] = json!({"S": "not binary"});
                answer(db.put_item(from(json!({"TableName": TABLE, "Item": both}))))
            },
        ),
        ("PutItem with an empty key of another index", |db, len| {
            let mut both = item("new", len);
            both["gsk"] = json!({"B": ""});
            answer(db.put_item(from(json!({"TableName": TABLE, "Item": both}))))
        }),
        ("PutItem with no sort key", |db, len| {
            let mut keyless = item("new", len);
            keyless.as_object_mut().unwrap().remove("sk");
            answer(db.put_item(from(json!({"TableName": TABLE, "Item": keyless}))))
        }),
        ("UpdateItem whose condition fails", |db, len| {
            answer(db.update_item(from(json!({
                "TableName": TABLE,
                "Key": key("p"),
                "UpdateExpression": "SET gpk = :g",
                "ConditionExpression": "attribute_not_exists(pk)",
                "ExpressionAttributeValues": {":g": {"S": "g".repeat(len)}}
            }))))
        }),
        (
            "UpdateItem setting a wrong-typed key of another index",
            |db, len| {
                answer(db.update_item(from(json!({
                    "TableName": TABLE,
                    "Key": key("p"),
                    "UpdateExpression": "SET gpk = :g, gsk = :w",
                    "ExpressionAttributeValues": {
                        ":g": {"S": "g".repeat(len)}, ":w": {"S": "not binary"}
                    }
                }))))
            },
        ),
        ("UpdateItem with a value it does not use", |db, len| {
            answer(db.update_item(from(json!({
                "TableName": TABLE,
                "Key": key("p"),
                "UpdateExpression": "SET gpk = :g",
                "ExpressionAttributeValues": {
                    ":g": {"S": "g".repeat(len)}, ":unused": {"S": "x"}
                }
            }))))
        }),
        (
            "BatchWriteItem that also names a missing table",
            |db, len| {
                answer(db.batch_write_item(from(json!({"RequestItems": {
                    TABLE: [{"PutRequest": {"Item": item("new", len)}}],
                    "Absent": [{"PutRequest": {"Item": key("other")}}]
                }}))))
            },
        ),
        (
            "BatchWriteItem with a later item missing its sort key",
            |db, len| {
                answer(db.batch_write_item(from(json!({"RequestItems": {TABLE: [
                    {"PutRequest": {"Item": item("new", len)}},
                    {"PutRequest": {"Item": {"pk": {"S": "keyless"}}}}
                ]}}))))
            },
        ),
        (
            "BatchWriteItem with a later wrong-typed index key",
            |db, len| {
                answer(db.batch_write_item(from(json!({"RequestItems": {TABLE: [
                    {"PutRequest": {"Item": item("new", len)}},
                    {"PutRequest": {"Item": {
                        "pk": {"S": "wrong"}, "sk": {"S": "s"}, "gsk": {"S": "not binary"}
                    }}}
                ]}}))))
            },
        ),
        ("a transacted Put whose condition fails", |db, len| {
            answer(
                db.transact_write_items(from(json!({"TransactItems": [{"Put": {
                    "TableName": TABLE,
                    "Item": item("new", len),
                    "ConditionExpression": "attribute_exists(pk)"
                }}]}))),
            )
        }),
        ("a transacted Put beside a check that fails", |db, len| {
            answer(db.transact_write_items(from(json!({"TransactItems": [
                {"Put": {"TableName": TABLE, "Item": item("new", len)}},
                {"ConditionCheck": {
                    "TableName": TABLE,
                    "Key": key("p"),
                    "ConditionExpression": "attribute_not_exists(pk)"
                }}
            ]}))))
        }),
        (
            "a transacted Update beside a Put with a wrong-typed index key",
            |db, len| {
                answer(db.transact_write_items(from(json!({"TransactItems": [
                    {"Update": {
                        "TableName": TABLE,
                        "Key": key("p"),
                        "UpdateExpression": "SET gpk = :g",
                        "ExpressionAttributeValues": {":g": {"S": "g".repeat(len)}}
                    }},
                    {"Put": {"TableName": TABLE, "Item": {
                        "pk": {"S": "wrong"}, "sk": {"S": "s"}, "gsk": {"S": "not binary"}
                    }}}
                ]}))))
            },
        ),
        ("a PartiQL INSERT over an item that exists", |db, len| {
            answer(statement(
                db,
                &format!("INSERT INTO \"{TABLE}\" VALUE {{'pk': 'p', 'sk': 's', 'gpk': ?}}"),
                &"g".repeat(len),
            ))
        }),
        (
            "a PartiQL UPDATE of an item that does not exist",
            |db, len| {
                answer(statement(
                    db,
                    &format!("UPDATE \"{TABLE}\" SET gpk = ? WHERE pk = 'absent' AND sk = 's'"),
                    &"g".repeat(len),
                ))
            },
        ),
        (
            "ExecuteTransaction with a later statement that fails",
            |db, len| {
                answer(db.execute_transaction(from(json!({"TransactStatements": [
                    {
                        "Statement": format!(
                            "INSERT INTO \"{TABLE}\" VALUE {{'pk': 'new', 'sk': 's', 'gpk': ?}}"
                        ),
                        "Parameters": [{"S": "g".repeat(len)}]
                    },
                    {"Statement": format!(
                        "UPDATE \"{TABLE}\" SET x = 'y' WHERE pk = 'absent' AND sk = 's'"
                    )}
                ]}))))
            },
        ),
        (
            "an import with a later item missing its sort key",
            |db, len| {
                answer(db.import_items(
                    TABLE,
                    vec![
                        from(item("new", len)),
                        from(json!({"pk": {"S": "keyless"}})),
                    ],
                    dynoxide::ImportOptions::default(),
                ))
            },
        ),
        ("an import with a later wrong-typed index key", |db, len| {
            answer(db.import_items(
                TABLE,
                vec![
                    from(item("new", len)),
                    from(json!({"pk": {"S": "typed"}, "sk": {"S": "s"}, "gpk": {"N": "1"}})),
                ],
                dynoxide::ImportOptions::default(),
            ))
        }),
    ];
    assert_eq!(cases.len(), 18);
    for (name, send) in cases {
        let seeded = || {
            let db = make_db();
            put(&db, key("p")).unwrap();
            db
        };
        let at_the_limit = send(&seeded(), 2048);
        assert_ne!(
            at_the_limit, "written",
            "{name}: the other fault is not one"
        );
        assert!(!at_the_limit.contains("Size limit exceeded"), "{name}");

        let db = seeded();
        assert_eq!(send(&db, 2049), at_the_limit, "{name}");
        // Refused either way, with nothing written.
        assert_eq!(stored(&db, "new"), None, "{name}");
        assert_eq!(stored(&db, "p"), Some(key("p")), "{name}");
    }
}

#[test]
fn a_transaction_reports_the_refusal_once_nothing_else_cancels_it() {
    // Not captured. The same two actions as above, with the other fault taken
    // away: the oversized key now cancels the transaction, and the sound
    // action beside it is not written.
    let db = make_db();
    let err = db
        .execute_transaction(from(json!({"TransactStatements": [
            {"Statement": format!(
                "INSERT INTO \"{TABLE}\" VALUE {{'pk': 'sound', 'sk': 's'}}"
            )},
            {
                "Statement": format!(
                    "INSERT INTO \"{TABLE}\" VALUE {{'pk': 'new', 'sk': 's', 'gpk': ?}}"
                ),
                "Parameters": [{"S": "g".repeat(2049)}]
            }
        ]})))
        .unwrap_err();
    match err {
        DynoxideError::TransactionCanceledException(_, reasons) => {
            assert_eq!(reasons[0].code, "None");
            assert_eq!(reasons[1].code, "ValidationError");
            assert_eq!(
                reasons[1].message.as_deref(),
                Some(over_limit("gpk", 2049, 2048, "gsi1").as_str())
            );
        }
        other => panic!("expected a cancellation, got {other:?}"),
    }
    assert_eq!(stored(&db, "sound"), None);
    assert_eq!(stored(&db, "new"), None);
}

#[test]
fn a_sort_key_attribute_of_an_index_is_held_to_1024_bytes() {
    // Not captured for an index: the limit and the words follow the partition
    // key's, with the table's own sort key limit as the figure.
    let db = make_db();
    let binary = |len: usize| {
        use std::fmt::Write;
        // Base64 of `len` zero bytes.
        let mut out = String::new();
        let full = len / 3;
        for _ in 0..full {
            out.push_str("AAAA");
        }
        match len % 3 {
            1 => write!(out, "AA==").unwrap(),
            2 => write!(out, "AAA=").unwrap(),
            _ => {}
        }
        out
    };

    let with = |pk: &str, attr: &str, value: Value| {
        let mut item = key(pk);
        item[attr] = value;
        item
    };
    assert_eq!(
        put(&db, with("gsk-over", "gsk", json!({"B": binary(1025)}))).unwrap_err(),
        over_limit("gsk", 1025, 1024, "gsi2")
    );
    put(&db, with("gsk-at", "gsk", json!({"B": binary(1024)}))).unwrap();

    assert_eq!(
        put(&db, with("lsk-over", "lsk", json!({"S": "l".repeat(1025)}))).unwrap_err(),
        over_limit("lsk", 1025, 1024, "lsi1")
    );
    put(&db, with("lsk-at", "lsk", json!({"S": "l".repeat(1024)}))).unwrap();
}

#[test]
fn a_table_key_fault_and_a_wrong_typed_index_key_are_reported_first() {
    let db = make_db();
    // The table's own partition key over its limit, beside an oversized index key.
    let mut both = item("p", 2049);
    both["pk"] = json!({"S": "p".repeat(2049)});
    assert_eq!(
        put(&db, both).unwrap_err(),
        "One or more parameter values were invalid: Size of hashkey has exceeded the maximum \
         size limit of2048 bytes"
    );
    // A value of the wrong type is a type fault, whatever its length.
    let mut wrong = key("p");
    wrong["gpk"] = json!({"B": "AAAA"});
    assert!(
        put(&db, wrong)
            .unwrap_err()
            .contains("Type mismatch for Index Key gpk")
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
        (status, response.json().await.unwrap_or(Value::Null))
    }

    #[tokio::test]
    async fn the_three_item_writes_answer_400_with_the_captured_message() {
        let url = start_server().await;
        let requests = [
            (
                "PutItem",
                json!({"TableName": TABLE, "Item": item("a", 2049)}),
            ),
            (
                "UpdateItem",
                json!({
                    "TableName": TABLE,
                    "Key": key("b"),
                    "UpdateExpression": "SET gpk = :g",
                    "ExpressionAttributeValues": {":g": {"S": "g".repeat(2049)}}
                }),
            ),
            (
                "BatchWriteItem",
                json!({"RequestItems": {TABLE: [{"PutRequest": {"Item": item("c", 2049)}}]}}),
            ),
        ];
        for (operation, body) in requests {
            let (status, answer) = send(&url, operation, body).await;
            assert_eq!(status, 400, "{operation}");
            assert_eq!(
                answer["__type"], "com.amazon.coral.validate#ValidationException",
                "{operation}"
            );
            assert_eq!(
                answer["message"],
                over_limit("gpk", 2049, 2048, "gsi1"),
                "{operation}"
            );
        }
        let (status, scan) = send(&url, "Scan", json!({"TableName": TABLE})).await;
        assert_eq!((status, &scan["Count"]), (200, &json!(0)));
    }
}

/// Not captured: a PartiQL INSERT that DynamoDB refuses as not well formed,
/// here for a keyword as an attribute name, whose item also holds an index
/// key value over the limit. The statement's own refusal was made before the
/// size limit was enforced, so it is the one reported, as any other fault the
/// request had before is: by ExecuteStatement, by a batch for the member,
/// which charges the member nothing, and by a transaction. Nothing is written.
#[test]
fn an_insert_that_is_not_well_formed_is_refused_for_that_ahead_of_an_oversized_index_key() {
    use dynoxide::actions::batch_execute_statement::{
        BatchExecuteStatementRequest, BatchStatementRequest,
    };
    use dynoxide::actions::execute_transaction::{
        ExecuteTransactionRequest, ParameterizedStatement,
    };
    const NOT_WELL_FORMED: &str =
        "Statement wasn't well formed, can't be processed: Unexpected keyword";
    let db = make_db();
    let insert =
        format!("INSERT INTO \"{TABLE}\" VALUE {{'pk': 'kw', 'sk': 's', 'gpk': ?, size: 'x'}}");
    let oversized = "g".repeat(2049);

    assert_eq!(
        answer(statement(&db, &insert, &oversized)),
        format!(
            "{:?}",
            DynoxideError::ValidationException(NOT_WELL_FORMED.to_string())
        )
    );

    let batch = |gpk: &str| {
        let mut member = BatchStatementRequest::default();
        member.statement = insert.clone();
        member.parameters = Some(vec![dynoxide::AttributeValue::S(gpk.to_string())]);
        db.batch_execute_statement(BatchExecuteStatementRequest {
            statements: vec![member],
            return_consumed_capacity: Some("TOTAL".to_string()),
        })
        .unwrap()
    };
    let refused = batch(&oversized);
    let error = refused.responses[0]
        .error
        .as_ref()
        .expect("the slot failed");
    assert_eq!(
        (error.code.as_str(), error.message.as_str()),
        ("ValidationError", NOT_WELL_FORMED)
    );
    // Charged as the same member with a key value that fits.
    let fits = batch("g");
    assert_eq!(
        serde_json::to_value(&refused.consumed_capacity).unwrap(),
        serde_json::to_value(&fits.consumed_capacity).unwrap()
    );

    let sound = ParameterizedStatement {
        statement: format!("INSERT INTO \"{TABLE}\" VALUE {{'pk': 'sound', 'sk': 's'}}"),
        ..Default::default()
    };
    let both = ParameterizedStatement {
        statement: insert.clone(),
        parameters: Some(vec![dynoxide::AttributeValue::S(oversized.clone())]),
        ..Default::default()
    };
    let outcome = db.execute_transaction(ExecuteTransactionRequest {
        transact_statements: vec![sound, both],
        ..Default::default()
    });
    assert_eq!(
        answer(outcome),
        format!(
            "{:?}",
            DynoxideError::ValidationException(format!(
                "Validation failed in TransactStatements[1]: {NOT_WELL_FORMED}"
            ))
        )
    );

    for pk in ["kw", "sound"] {
        assert_eq!(stored(&db, pk), None, "{pk}");
    }
}

/// Not captured: a write whose condition breaks an operand rule, comparing an
/// operand with itself, and which would set an index key value over the
/// limit. The condition holds for the absent item, so nothing else stops the
/// write. The operand rule refused it before the size limit was enforced, so
/// it is the one reported, by PutItem, UpdateItem and both in a transaction.
/// Nothing is written.
#[test]
fn a_conditions_operand_rule_is_reported_ahead_of_an_oversized_index_key() {
    let db = make_db();
    let condition = "attribute_not_exists(gpk) OR gpk = gpk";
    let detail = "Invalid ConditionExpression: The first operand must be distinct from the \
                  remaining operands for this operator or function; operator: =, first \
                  operand: [gpk]";
    let put = json!({
        "TableName": TABLE, "Item": item("op", 2049), "ConditionExpression": condition
    });
    let update = json!({
        "TableName": TABLE, "Key": key("op"),
        "UpdateExpression": "SET gpk = :g", "ConditionExpression": condition,
        "ExpressionAttributeValues": {":g": {"S": "g".repeat(2049)}}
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
    assert_eq!(stored(&db, "op"), None);
}

/// Not captured: a transaction with a Put over the index key limit and a
/// Delete whose key does not fit the table. The key mismatch cancelled the
/// transaction before the limit was enforced, with every other action's
/// reason `None`, and it still does: the oversized Put is one of those
/// others. Nothing is written.
#[test]
fn a_key_that_does_not_fit_cancels_a_transaction_ahead_of_an_oversized_index_key() {
    let db = make_db();
    let outcome = db.transact_write_items(from(json!({"TransactItems": [
        {"Put": {"TableName": TABLE, "Item": item("big", 2049)}},
        {"Delete": {"TableName": TABLE, "Key": {"pk": {"S": "other"}}}}
    ]})));
    match outcome {
        Err(DynoxideError::TransactionCanceledException(message, reasons)) => {
            assert!(message.ends_with("[None, ValidationError]"), "{message}");
            assert_eq!(
                reasons[1].message.as_deref(),
                Some("The provided key element does not match the schema")
            );
        }
        other => panic!("expected a cancellation, got {other:?}"),
    }
    assert_eq!(stored(&db, "big"), None);
}
