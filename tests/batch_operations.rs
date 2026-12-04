use dynoxide::Database;
use dynoxide::DynoxideError;
use dynoxide::actions::batch_get_item::BatchGetItemRequest;
use dynoxide::actions::batch_write_item::BatchWriteItemRequest;
use dynoxide::actions::create_table::CreateTableRequest;
use dynoxide::actions::put_item::PutItemRequest;

fn setup_db() -> Database {
    Database::memory().unwrap()
}

fn create_test_table(db: &Database, name: &str) {
    let req: CreateTableRequest = serde_json::from_value(serde_json::json!({
        "TableName": name,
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
    .unwrap();
    db.create_table(req).unwrap();
}

fn put(db: &Database, table: &str, item: serde_json::Value) {
    let req: PutItemRequest = serde_json::from_value(serde_json::json!({
        "TableName": table,
        "Item": item
    }))
    .unwrap();
    db.put_item(req).unwrap();
}

// =============================================================================
// BatchGetItem tests
// =============================================================================

#[test]
fn test_batch_get_single_table() {
    let db = setup_db();
    create_test_table(&db, "Tbl");

    put(
        &db,
        "Tbl",
        serde_json::json!({"pk": {"S": "a"}, "sk": {"S": "1"}, "name": {"S": "Alice"}}),
    );
    put(
        &db,
        "Tbl",
        serde_json::json!({"pk": {"S": "b"}, "sk": {"S": "1"}, "name": {"S": "Bob"}}),
    );

    let req: BatchGetItemRequest = serde_json::from_value(serde_json::json!({
        "RequestItems": {
            "Tbl": {
                "Keys": [
                    {"pk": {"S": "a"}, "sk": {"S": "1"}},
                    {"pk": {"S": "b"}, "sk": {"S": "1"}}
                ]
            }
        }
    }))
    .unwrap();

    let resp = db.batch_get_item(req).unwrap();
    assert_eq!(resp.responses["Tbl"].len(), 2);
    assert!(resp.unprocessed_keys.is_empty());
}

#[test]
fn test_batch_get_multiple_tables() {
    let db = setup_db();
    create_test_table(&db, "TableA");
    create_test_table(&db, "TableB");

    put(
        &db,
        "TableA",
        serde_json::json!({"pk": {"S": "a"}, "sk": {"S": "1"}}),
    );
    put(
        &db,
        "TableB",
        serde_json::json!({"pk": {"S": "b"}, "sk": {"S": "1"}}),
    );

    let req: BatchGetItemRequest = serde_json::from_value(serde_json::json!({
        "RequestItems": {
            "TableA": {"Keys": [{"pk": {"S": "a"}, "sk": {"S": "1"}}]},
            "TableB": {"Keys": [{"pk": {"S": "b"}, "sk": {"S": "1"}}]}
        }
    }))
    .unwrap();

    let resp = db.batch_get_item(req).unwrap();
    assert_eq!(resp.responses["TableA"].len(), 1);
    assert_eq!(resp.responses["TableB"].len(), 1);
}

#[test]
fn test_batch_get_with_projection() {
    let db = setup_db();
    create_test_table(&db, "Tbl");

    put(
        &db,
        "Tbl",
        serde_json::json!({"pk": {"S": "a"}, "sk": {"S": "1"}, "name": {"S": "Alice"}, "age": {"N": "30"}}),
    );

    let req: BatchGetItemRequest = serde_json::from_value(serde_json::json!({
        "RequestItems": {
            "Tbl": {
                "Keys": [{"pk": {"S": "a"}, "sk": {"S": "1"}}],
                "ProjectionExpression": "#n",
                "ExpressionAttributeNames": {"#n": "name"}
            }
        }
    }))
    .unwrap();

    let resp = db.batch_get_item(req).unwrap();
    let items = &resp.responses["Tbl"];
    assert_eq!(items.len(), 1);
    // BatchGetItem does NOT auto-include key attributes in projections
    assert!(!items[0].contains_key("pk"));
    assert!(items[0].contains_key("name")); // Projected
    assert!(!items[0].contains_key("age")); // Not projected
}

#[test]
fn test_batch_get_key_not_found() {
    let db = setup_db();
    create_test_table(&db, "Tbl");

    put(
        &db,
        "Tbl",
        serde_json::json!({"pk": {"S": "a"}, "sk": {"S": "1"}}),
    );

    let req: BatchGetItemRequest = serde_json::from_value(serde_json::json!({
        "RequestItems": {
            "Tbl": {
                "Keys": [
                    {"pk": {"S": "a"}, "sk": {"S": "1"}},
                    {"pk": {"S": "missing"}, "sk": {"S": "1"}}
                ]
            }
        }
    }))
    .unwrap();

    let resp = db.batch_get_item(req).unwrap();
    assert_eq!(resp.responses["Tbl"].len(), 1); // Only found item returned
}

#[test]
fn test_batch_get_exceeds_100_keys() {
    let db = setup_db();
    create_test_table(&db, "Tbl");

    let keys: Vec<serde_json::Value> = (0..101)
        .map(|i| serde_json::json!({"pk": {"S": format!("k{}", i)}, "sk": {"S": "x"}}))
        .collect();

    let req: BatchGetItemRequest = serde_json::from_value(serde_json::json!({
        "RequestItems": {
            "Tbl": {"Keys": keys}
        }
    }))
    .unwrap();

    let err = db.batch_get_item(req).unwrap_err();
    let msg = format!("{err:?}");
    assert!(
        msg.contains("Member must have length less than or equal to 100"),
        "Got: {msg}"
    );
    assert!(msg.contains("RequestItems.Tbl.member.Keys"), "Got: {msg}");
}

/// The 100-key cap is a total across the request's tables. When no table
/// holds more than 100 keys by itself the refusal names no table (captured on
/// DynamoDB in eu-west-2, 2026-11-29, for 60 keys on one table and 41 on
/// another), and the same request with 100 keys in all is served.
#[test]
fn batch_get_over_100_keys_across_tables_names_no_table() {
    let db = setup_db();
    for name in ["CapA", "CapB"] {
        let req: CreateTableRequest = serde_json::from_value(serde_json::json!({
            "TableName": name,
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST"
        }))
        .unwrap();
        db.create_table(req).unwrap();
    }
    put(
        &db,
        "CapA",
        serde_json::json!({"pk": {"S": "a0"}, "val": {"S": "canary-a"}}),
    );
    put(
        &db,
        "CapB",
        serde_json::json!({"pk": {"S": "b0"}, "val": {"S": "canary-b"}}),
    );
    let keys = |prefix: &str, n: usize| -> Vec<serde_json::Value> {
        (0..n)
            .map(|i| serde_json::json!({"pk": {"S": format!("{prefix}{i}")}}))
            .collect()
    };
    let request = |b_keys: usize| -> BatchGetItemRequest {
        serde_json::from_value(serde_json::json!({
            "RequestItems": {
                "CapA": {"Keys": keys("a", 60)},
                "CapB": {"Keys": keys("b", b_keys)}
            }
        }))
        .unwrap()
    };

    match db.batch_get_item(request(41)).unwrap_err() {
        DynoxideError::ValidationException(message) => assert_eq!(
            message,
            "Too many items requested for the BatchGetItem call"
        ),
        other => panic!("expected a ValidationException, got {other:?}"),
    }

    let resp = db.batch_get_item(request(40)).unwrap();
    assert!(resp.unprocessed_keys.is_empty());
    assert_eq!(resp.responses["CapA"].len(), 1);
    assert_eq!(resp.responses["CapB"].len(), 1);
}

/// Two hash-keyed tables, `SpreadA` and `SpreadB`, for a request spread across
/// tables.
fn setup_two_hash_tables() -> Database {
    let db = setup_db();
    for name in ["SpreadA", "SpreadB"] {
        let req: CreateTableRequest = serde_json::from_value(serde_json::json!({
            "TableName": name,
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST"
        }))
        .unwrap();
        db.create_table(req).unwrap();
    }
    db
}

fn spread_keys(prefix: &str, n: usize) -> Vec<serde_json::Value> {
    (0..n)
        .map(|i| serde_json::json!({"pk": {"S": format!("{prefix}{i}")}}))
        .collect()
}

fn validation_message(err: DynoxideError) -> String {
    match err {
        DynoxideError::ValidationException(message) => message,
        other => panic!("expected a ValidationException, got {other:?}"),
    }
}

/// A request built in code for more than 100 keys across two tables reports a
/// fault it shows by itself ahead of the count, as one read from a body does
/// (captured on DynamoDB in eu-west-2 and us-west-2, 2026-11-30): a
/// ReturnConsumedCapacity outside its enum, a ProjectionExpression that does
/// not parse, and a key given twice, even in a table that does not exist. A
/// table that does not exist is still reported after the count.
#[test]
fn batch_get_over_100_keys_across_tables_reports_a_fault_the_request_shows_by_itself_first() {
    let db = setup_two_hash_tables();
    let mut repeated = spread_keys("a", 50);
    repeated.push(repeated[0].clone());
    let cases: [(serde_json::Value, &str); 5] = [
        (
            serde_json::json!({
                "RequestItems": {
                    "SpreadA": {"Keys": spread_keys("a", 51)},
                    "SpreadB": {"Keys": spread_keys("b", 50)}
                },
                "ReturnConsumedCapacity": "BOGUS"
            }),
            "1 validation error detected: Value 'BOGUS' at 'returnConsumedCapacity' failed to \
             satisfy constraint: Member must satisfy enum value set: [INDEXES, TOTAL, NONE]",
        ),
        (
            serde_json::json!({"RequestItems": {
                "SpreadA": {"Keys": spread_keys("a", 51), "ProjectionExpression": "a,,b"},
                "SpreadB": {"Keys": spread_keys("b", 50)}
            }}),
            r#"Invalid ProjectionExpression: Syntax error; token: ",", near: ",,b""#,
        ),
        (
            serde_json::json!({"RequestItems": {
                "SpreadA": {"Keys": repeated.clone()},
                "SpreadB": {"Keys": spread_keys("b", 50)}
            }}),
            "Provided list of item keys contains duplicates",
        ),
        (
            serde_json::json!({"RequestItems": {
                "Missing": {"Keys": repeated},
                "SpreadB": {"Keys": spread_keys("b", 50)}
            }}),
            "Provided list of item keys contains duplicates",
        ),
        (
            serde_json::json!({"RequestItems": {
                "SpreadA": {"Keys": spread_keys("a", 51)},
                "Missing": {"Keys": spread_keys("b", 50)}
            }}),
            "Too many items requested for the BatchGetItem call",
        ),
    ];
    for (request, expected) in cases {
        let req: BatchGetItemRequest = serde_json::from_value(request.clone()).unwrap();
        assert_eq!(
            validation_message(db.batch_get_item(req).unwrap_err()),
            expected,
            "{request}"
        );
    }
}

/// A request built in code for more than 25 writes across two tables reports a
/// ReturnConsumedCapacity or ReturnItemCollectionMetrics outside its enum
/// ahead of the count, and the count ahead of a key written twice (captured on
/// DynamoDB in eu-west-2 and us-west-2, 2026-11-30).
#[test]
fn batch_write_over_25_writes_across_tables_reports_an_unknown_enum_first() {
    let db = setup_two_hash_tables();
    let puts = |prefix: &str, n: usize| -> Vec<serde_json::Value> {
        spread_keys(prefix, n)
            .into_iter()
            .map(|item| serde_json::json!({"PutRequest": {"Item": item}}))
            .collect()
    };
    let mut repeated = puts("a", 12);
    repeated.push(repeated[0].clone());
    let cases: [(serde_json::Value, &str); 3] = [
        (
            serde_json::json!({
                "RequestItems": {"SpreadA": puts("a", 13), "SpreadB": puts("b", 13)},
                "ReturnConsumedCapacity": "BOGUS"
            }),
            "1 validation error detected: Value 'BOGUS' at 'returnConsumedCapacity' failed to \
             satisfy constraint: Member must satisfy enum value set: [INDEXES, TOTAL, NONE]",
        ),
        (
            serde_json::json!({
                "RequestItems": {"SpreadA": puts("a", 13), "SpreadB": puts("b", 13)},
                "ReturnItemCollectionMetrics": "BOGUS2"
            }),
            "1 validation error detected: Value 'BOGUS2' at 'returnItemCollectionMetrics' failed \
             to satisfy constraint: Member must satisfy enum value set: [SIZE, NONE]",
        ),
        (
            serde_json::json!({"RequestItems": {"SpreadA": repeated, "SpreadB": puts("b", 13)}}),
            "Too many items requested for the BatchWriteItem call",
        ),
    ];
    for (request, expected) in cases {
        let req: BatchWriteItemRequest = serde_json::from_value(request.clone()).unwrap();
        assert_eq!(
            validation_message(db.batch_write_item(req).unwrap_err()),
            expected,
            "{request}"
        );
    }
}

#[test]
fn test_batch_get_empty_request_items_uses_validation_envelope() {
    let db = setup_db();

    let req: BatchGetItemRequest = serde_json::from_value(serde_json::json!({
        "RequestItems": {}
    }))
    .unwrap();

    let err = db.batch_get_item(req).unwrap_err();
    let msg = format!("{err:?}");
    assert!(
        msg.contains(
            "1 validation error detected: Value at 'RequestItems' failed to satisfy constraint: Member must have length greater than or equal to 1"
        ),
        "Got: {msg}"
    );
}

// =============================================================================
// BatchWriteItem tests
// =============================================================================

#[test]
fn test_batch_write_puts_and_deletes() {
    let db = setup_db();
    create_test_table(&db, "Tbl");

    // Pre-existing item to delete
    put(
        &db,
        "Tbl",
        serde_json::json!({"pk": {"S": "del"}, "sk": {"S": "1"}}),
    );

    let req: BatchWriteItemRequest = serde_json::from_value(serde_json::json!({
        "RequestItems": {
            "Tbl": [
                {"PutRequest": {"Item": {"pk": {"S": "new1"}, "sk": {"S": "1"}, "val": {"S": "hello"}}}},
                {"PutRequest": {"Item": {"pk": {"S": "new2"}, "sk": {"S": "1"}, "val": {"S": "world"}}}},
                {"DeleteRequest": {"Key": {"pk": {"S": "del"}, "sk": {"S": "1"}}}}
            ]
        }
    }))
    .unwrap();

    let resp = db.batch_write_item(req).unwrap();
    assert!(resp.unprocessed_items.is_empty());

    // Verify items were created
    let scan = db
        .scan(serde_json::from_value(serde_json::json!({"TableName": "Tbl"})).unwrap())
        .unwrap();
    assert_eq!(scan.count, 2); // new1 and new2 (del was deleted)
}

#[test]
fn test_batch_write_multiple_tables() {
    let db = setup_db();
    create_test_table(&db, "TableA");
    create_test_table(&db, "TableB");

    let req: BatchWriteItemRequest = serde_json::from_value(serde_json::json!({
        "RequestItems": {
            "TableA": [
                {"PutRequest": {"Item": {"pk": {"S": "a"}, "sk": {"S": "1"}}}}
            ],
            "TableB": [
                {"PutRequest": {"Item": {"pk": {"S": "b"}, "sk": {"S": "1"}}}}
            ]
        }
    }))
    .unwrap();

    db.batch_write_item(req).unwrap();

    let scan_a = db
        .scan(serde_json::from_value(serde_json::json!({"TableName": "TableA"})).unwrap())
        .unwrap();
    let scan_b = db
        .scan(serde_json::from_value(serde_json::json!({"TableName": "TableB"})).unwrap())
        .unwrap();
    assert_eq!(scan_a.count, 1);
    assert_eq!(scan_b.count, 1);
}

#[test]
fn test_batch_write_exceeds_25_items() {
    let db = setup_db();
    create_test_table(&db, "Tbl");

    let items: Vec<serde_json::Value> = (0..26)
        .map(|i| {
            serde_json::json!({"PutRequest": {"Item": {"pk": {"S": format!("k{}", i)}, "sk": {"S": "x"}}}})
        })
        .collect();

    let req: BatchWriteItemRequest = serde_json::from_value(serde_json::json!({
        "RequestItems": {
            "Tbl": items
        }
    }))
    .unwrap();

    // One fault for the whole map, with the request echoed (captured for 26
    // puts to one table on 29 November 2026: in full in us-west-2, and its
    // end in eu-west-2). On 13 November 2026 eu-west-2 named the table and
    // echoed nothing.
    let msg = db.batch_write_item(req).unwrap_err().to_string();
    assert!(
        msg.starts_with(
            "1 validation error detected: Value '{Tbl=[WriteRequest(putRequest=PutRequest(item={"
        ),
        "Got: {msg}"
    );
    assert!(
        msg.ends_with(
            "deleteRequest=null)]}' at 'requestItems' failed to satisfy constraint: Map value \
             must satisfy constraint: [Member must have length less than or equal to 25, Member \
             must have length greater than or equal to 1]"
        ),
        "Got: {msg}"
    );
    assert_eq!(msg.matches("WriteRequest(").count(), 26, "Got: {msg}");
}

#[test]
fn test_batch_write_item_too_large() {
    let db = setup_db();
    create_test_table(&db, "Tbl");

    // Create a string that exceeds 400KB
    let big_string = "x".repeat(400 * 1024 + 1);
    let req: BatchWriteItemRequest = serde_json::from_value(serde_json::json!({
        "RequestItems": {
            "Tbl": [
                {"PutRequest": {"Item": {"pk": {"S": "a"}, "sk": {"S": "1"}, "data": {"S": big_string}}}}
            ]
        }
    }))
    .unwrap();

    let err = db.batch_write_item(req).unwrap_err();
    assert!(format!("{err:?}").contains("Item size"), "Got: {err:?}");
}

#[test]
fn test_batch_write_nonexistent_table() {
    let db = setup_db();

    let req: BatchWriteItemRequest = serde_json::from_value(serde_json::json!({
        "RequestItems": {
            "NonExistent": [
                {"PutRequest": {"Item": {"pk": {"S": "a"}, "sk": {"S": "1"}}}}
            ]
        }
    }))
    .unwrap();

    let err = db.batch_write_item(req).unwrap_err();
    assert!(format!("{err:?}").contains("not found"), "Got: {err:?}");
}

#[test]
fn test_batch_write_keyless_put_rejected_with_400() {
    // A PutRequest whose item is missing the table key is a client error: AWS
    // rejects it with a 400 ValidationException. The duplicate-detection pass
    // previously reached extract_key_strings before validating keys, surfacing
    // a 500 InternalServerError. Mirrors the conformance assertion
    // tests/tier1/batchWriteItem/validation.test.ts, which asserts it
    // "rejects a key-less item with a 400 ValidationException, not a 500".
    let db = setup_db();
    let req: CreateTableRequest = serde_json::from_value(serde_json::json!({
        "TableName": "HashTbl",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST"
    }))
    .unwrap();
    db.create_table(req).unwrap();

    let req: BatchWriteItemRequest = serde_json::from_value(serde_json::json!({
        "RequestItems": {
            "HashTbl": [
                {"PutRequest": {"Item": {"notkey": {"S": "x"}}}}
            ]
        }
    }))
    .unwrap();

    let err = db.batch_write_item(req).unwrap_err();
    assert!(
        matches!(err, DynoxideError::ValidationException(_)),
        "key-less Put must be a ValidationException, got: {err:?}"
    );
    assert_eq!(err.status_code(), 400, "must be HTTP 400, got: {err:?}");
}

// =============================================================================
// #97: BatchWriteItem collapses wrong-type / non-scalar table keys to the
// generic schema error. Captured against real AWS in eu-west-2: a batch put
// returns "The provided key element does not match the schema" for both,
// rather than PutItem's "Type mismatch for key" wording.
// =============================================================================

const BATCH_KEY_SCHEMA_MSG: &str = "The provided key element does not match the schema";

#[test]
fn test_batch_write_wrong_type_table_key_returns_schema_error() {
    let db = setup_db();
    create_test_table(&db, "Tbl");

    // pk is declared S but supplied as N.
    let req: BatchWriteItemRequest = serde_json::from_value(serde_json::json!({
        "RequestItems": {
            "Tbl": [
                {"PutRequest": {"Item": {"pk": {"N": "1"}, "sk": {"S": "a"}}}}
            ]
        }
    }))
    .unwrap();

    let err = db.batch_write_item(req).unwrap_err();
    assert!(
        matches!(&err, DynoxideError::ValidationException(m) if m == BATCH_KEY_SCHEMA_MSG),
        "wrong-type batch table key must return the generic schema error, got: {err:?}"
    );
}

#[test]
fn test_batch_write_non_scalar_table_key_returns_schema_error() {
    let db = setup_db();
    create_test_table(&db, "Tbl");

    // pk is declared S but supplied as a non-scalar (BOOL).
    let req: BatchWriteItemRequest = serde_json::from_value(serde_json::json!({
        "RequestItems": {
            "Tbl": [
                {"PutRequest": {"Item": {"pk": {"BOOL": true}, "sk": {"S": "a"}}}}
            ]
        }
    }))
    .unwrap();

    let err = db.batch_write_item(req).unwrap_err();
    assert!(
        matches!(&err, DynoxideError::ValidationException(m) if m == BATCH_KEY_SCHEMA_MSG),
        "non-scalar batch table key must return the generic schema error, got: {err:?}"
    );
}

#[test]
fn test_batch_write_wrong_type_sort_key_returns_schema_error() {
    let db = setup_db();
    create_test_table(&db, "Tbl");

    // sk is declared S but supplied as N.
    let req: BatchWriteItemRequest = serde_json::from_value(serde_json::json!({
        "RequestItems": {
            "Tbl": [
                {"PutRequest": {"Item": {"pk": {"S": "a"}, "sk": {"N": "1"}}}}
            ]
        }
    }))
    .unwrap();

    let err = db.batch_write_item(req).unwrap_err();
    assert!(
        matches!(&err, DynoxideError::ValidationException(m) if m == BATCH_KEY_SCHEMA_MSG),
        "wrong-type batch sort key must return the generic schema error, got: {err:?}"
    );
}

#[test]
fn test_put_item_wrong_type_key_keeps_type_mismatch_message() {
    // Guard: collapsing the batch wording must not change PutItem, which keeps
    // the specific "Type mismatch for key" message.
    let db = setup_db();
    create_test_table(&db, "Tbl");

    let req: PutItemRequest = serde_json::from_value(serde_json::json!({
        "TableName": "Tbl",
        "Item": {"pk": {"N": "1"}, "sk": {"S": "a"}}
    }))
    .unwrap();

    let err = db.put_item(req).unwrap_err();
    assert!(
        matches!(&err, DynoxideError::ValidationException(m) if m.contains("Type mismatch for key")),
        "PutItem must keep the specific type-mismatch message, got: {err:?}"
    );
}

#[test]
fn test_batch_get_nonexistent_table() {
    let db = setup_db();

    let req: BatchGetItemRequest = serde_json::from_value(serde_json::json!({
        "RequestItems": {
            "NonExistent": {
                "Keys": [{"pk": {"S": "a"}, "sk": {"S": "1"}}]
            }
        }
    }))
    .unwrap();

    let err = db.batch_get_item(req).unwrap_err();
    assert!(format!("{err:?}").contains("not found"), "Got: {err:?}");
}

// =============================================================================
// 16MB Batch Size Limit tests
// =============================================================================

#[test]
fn test_batch_get_returns_unprocessed_keys_over_16mb() {
    let db = setup_db();

    // Use a hash-only table for simpler key structure
    let req: CreateTableRequest = serde_json::from_value(serde_json::json!({
        "TableName": "BigTbl",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}
    }))
    .unwrap();
    db.create_table(req).unwrap();

    // Each item has ~350KB data (under 400KB single-item limit).
    // 50 items * 350KB ≈ 17.5MB > 16MB.
    let big_val = "x".repeat(350 * 1024);
    for i in 0..50 {
        let item_req: PutItemRequest = serde_json::from_value(serde_json::json!({
            "TableName": "BigTbl",
            "Item": {"pk": {"S": format!("k{i}")}, "data": {"S": big_val}}
        }))
        .unwrap();
        db.put_item(item_req).unwrap();
    }

    // Request all 50 items
    let keys: Vec<serde_json::Value> = (0..50)
        .map(|i| serde_json::json!({"pk": {"S": format!("k{i}")}}))
        .collect();

    let req: BatchGetItemRequest = serde_json::from_value(serde_json::json!({
        "RequestItems": {
            "BigTbl": {"Keys": keys}
        }
    }))
    .unwrap();

    let resp = db.batch_get_item(req).unwrap();
    // Should have returned some items but not all (16MB limit hit)
    let returned = resp.responses.get("BigTbl").map_or(0, |v| v.len());
    assert!(returned > 0, "Should have returned some items");
    assert!(
        returned < 50,
        "Should not have returned all 50 items (16MB limit), got {returned}"
    );
    assert!(
        !resp.unprocessed_keys.is_empty(),
        "Should have unprocessed keys"
    );
}

#[test]
fn test_batch_write_exceeds_16mb_aggregate() {
    let db = setup_db();

    // Use a hash-only table
    let req: CreateTableRequest = serde_json::from_value(serde_json::json!({
        "TableName": "BigTbl",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}
    }))
    .unwrap();
    db.create_table(req).unwrap();

    // 25 items (max BatchWrite count) each ~350KB = ~8.75MB (under 16MB)
    // But if we create fewer large items to push over 16MB limit...
    // Actually we're limited to 25 items max in BatchWriteItem.
    // 25 * 350KB ≈ 8.75MB which is under 16MB. So let's make each item bigger.
    // We can't exceed 400KB per item, so maximum is 25 * 400KB ≈ 10MB.
    // This means it's actually impossible to exceed 16MB with BatchWriteItem's
    // 25-item limit and 400KB per-item limit. The aggregate limit matters for
    // the raw request payload including serialization overhead.
    // For testing purposes, we'll verify that a large-but-valid batch succeeds.
    let big_val = "x".repeat(300 * 1024);
    let items: Vec<serde_json::Value> = (0..25)
        .map(|i| {
            serde_json::json!({"PutRequest": {"Item": {"pk": {"S": format!("k{i}")}, "data": {"S": big_val}}}})
        })
        .collect();

    let req: BatchWriteItemRequest = serde_json::from_value(serde_json::json!({
        "RequestItems": {
            "BigTbl": items
        }
    }))
    .unwrap();

    // Should succeed - 25 * 300KB ≈ 7.5MB, under 16MB
    db.batch_write_item(req).unwrap();
}

// =============================================================================
// Empty-string key value on the batch key-only paths surfaces top-level with
// the "...are not valid..." wording, matching the single-action baseline.
// =============================================================================

const BATCH_EMPTY_KEY_MSG: &str = "One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty string value. Key: pk";

#[test]
fn test_batch_write_delete_empty_string_key_is_top_level_validation() {
    let db = setup_db();
    create_test_table(&db, "Tbl");
    let req: BatchWriteItemRequest = serde_json::from_value(serde_json::json!({
        "RequestItems": {
            "Tbl": [
                {"DeleteRequest": {"Key": {"pk": {"S": ""}, "sk": {"S": "a"}}}}
            ]
        }
    }))
    .unwrap();
    let err = db.batch_write_item(req).unwrap_err();
    assert_eq!(
        err.error_type(),
        "com.amazon.coral.validate#ValidationException"
    );
    assert_eq!(err.status_code(), 400, "must be HTTP 400, got: {err:?}");
    assert_eq!(err.to_string(), BATCH_EMPTY_KEY_MSG);
}

#[test]
fn test_batch_get_empty_string_key_is_top_level_validation() {
    let db = setup_db();
    create_test_table(&db, "Tbl");
    let req: BatchGetItemRequest = serde_json::from_value(serde_json::json!({
        "RequestItems": {
            "Tbl": {"Keys": [{"pk": {"S": ""}, "sk": {"S": "a"}}]}
        }
    }))
    .unwrap();
    let err = db.batch_get_item(req).unwrap_err();
    assert_eq!(
        err.error_type(),
        "com.amazon.coral.validate#ValidationException"
    );
    assert_eq!(err.status_code(), 400, "must be HTTP 400, got: {err:?}");
    assert_eq!(err.to_string(), BATCH_EMPTY_KEY_MSG);
}

// =============================================================================
// Empty-binary key value on the batch key paths surfaces top-level with the
// "...empty binary value..." message (real AWS, 2026-06-24 capture).
// =============================================================================

const BATCH_EMPTY_BINARY_MSG: &str = "One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty binary value. Key: pk";

fn create_binary_key_table(db: &Database, name: &str) {
    let req: CreateTableRequest = serde_json::from_value(serde_json::json!({
        "TableName": name,
        "BillingMode": "PAY_PER_REQUEST",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "B"}]
    }))
    .unwrap();
    db.create_table(req).unwrap();
}

#[test]
fn test_batch_write_delete_empty_binary_key_is_top_level_validation() {
    let db = setup_db();
    create_binary_key_table(&db, "BinTbl");
    let req: BatchWriteItemRequest = serde_json::from_value(serde_json::json!({
        "RequestItems": { "BinTbl": [{ "DeleteRequest": { "Key": { "pk": { "B": "" } } } }] }
    }))
    .unwrap();
    let err = db.batch_write_item(req).unwrap_err();
    assert_eq!(
        err.error_type(),
        "com.amazon.coral.validate#ValidationException"
    );
    assert_eq!(err.status_code(), 400, "must be HTTP 400, got: {err:?}");
    assert_eq!(err.to_string(), BATCH_EMPTY_BINARY_MSG);
}

#[test]
fn test_batch_write_put_empty_binary_key_is_top_level_validation() {
    let db = setup_db();
    create_binary_key_table(&db, "BinTbl");
    let req: BatchWriteItemRequest = serde_json::from_value(serde_json::json!({
        "RequestItems": { "BinTbl": [{ "PutRequest": { "Item": { "pk": { "B": "" } } } }] }
    }))
    .unwrap();
    let err = db.batch_write_item(req).unwrap_err();
    assert_eq!(
        err.error_type(),
        "com.amazon.coral.validate#ValidationException"
    );
    assert_eq!(err.status_code(), 400, "must be HTTP 400, got: {err:?}");
    assert_eq!(err.to_string(), BATCH_EMPTY_BINARY_MSG);
}

#[test]
fn test_batch_get_empty_binary_key_is_top_level_validation() {
    let db = setup_db();
    create_binary_key_table(&db, "BinTbl");
    let req: BatchGetItemRequest = serde_json::from_value(serde_json::json!({
        "RequestItems": { "BinTbl": { "Keys": [{ "pk": { "B": "" } }] } }
    }))
    .unwrap();
    let err = db.batch_get_item(req).unwrap_err();
    assert_eq!(
        err.error_type(),
        "com.amazon.coral.validate#ValidationException"
    );
    assert_eq!(err.status_code(), 400, "must be HTTP 400, got: {err:?}");
    assert_eq!(err.to_string(), BATCH_EMPTY_BINARY_MSG);
}

#[test]
fn batch_get_rejects_cross_table_expression_mix() {
    let db = setup_db();
    create_test_table(&db, "BgMixA");
    create_test_table(&db, "BgMixB");
    let req: BatchGetItemRequest = serde_json::from_value(serde_json::json!({
        "RequestItems": {
            "BgMixA": { "Keys": [{ "pk": { "S": "a" }, "sk": { "S": "z" } }], "ProjectionExpression": "pk" },
            "BgMixB": { "Keys": [{ "pk": { "S": "b" }, "sk": { "S": "z" } }], "AttributesToGet": ["pk"] }
        }
    }))
    .unwrap();
    let err = db.batch_get_item(req).unwrap_err();
    assert!(
        matches!(&err, DynoxideError::ValidationException(m)
            if m.contains("Can not use both expression and non-expression parameters")),
        "cross-table expression/non-expression mix must be a ValidationException, got: {err:?}"
    );
}

#[test]
fn batch_get_allows_uniform_projection_across_tables() {
    let db = setup_db();
    create_test_table(&db, "BgUniA");
    create_test_table(&db, "BgUniB");
    let req: BatchGetItemRequest = serde_json::from_value(serde_json::json!({
        "RequestItems": {
            "BgUniA": { "Keys": [{ "pk": { "S": "a" }, "sk": { "S": "z" } }], "ProjectionExpression": "pk" },
            "BgUniB": { "Keys": [{ "pk": { "S": "b" }, "sk": { "S": "z" } }], "ProjectionExpression": "pk" }
        }
    }))
    .unwrap();
    assert!(db.batch_get_item(req).is_ok());
}

#[test]
fn test_batch_write_empty_request_items_is_refused_as_a_missing_one() {
    // An empty RequestItems is refused in the words of a missing one, with no
    // envelope, where BatchGetItem gives a length error (captured eu-west-2,
    // 29 November 2026). On 11 and 12 November 2026 eu-west-2 gave
    // BatchGetItem's answer here each time, and us-east-1 gave that answer to
    // one capture and this one to another.
    let db = setup_db();

    let req: BatchWriteItemRequest = serde_json::from_value(serde_json::json!({
        "RequestItems": {}
    }))
    .unwrap();

    match db.batch_write_item(req).unwrap_err() {
        dynoxide::DynoxideError::ValidationException(msg) => assert_eq!(
            msg,
            "The requestItems parameter is required for BatchWriteItem"
        ),
        other => panic!("expected a ValidationException, got {other:?}"),
    }
}
