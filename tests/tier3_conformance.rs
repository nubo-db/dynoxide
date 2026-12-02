//! Tests for Tier 3 DynamoDB conformance: validation ordering, error messages,
//! and reserved word detection.

use dynoxide::Database;
use dynoxide::actions::create_table::CreateTableRequest;
use dynoxide::actions::describe_table::DescribeTableRequest;
use dynoxide::actions::query::QueryRequest;
use dynoxide::actions::scan::ScanRequest;
use dynoxide::errors::DynoxideError;
use dynoxide::types::AttributeValue;
use std::collections::HashMap;

fn make_db() -> Database {
    Database::memory().unwrap()
}

fn create_table_with_gsi(db: &Database, name: &str) {
    let req: CreateTableRequest = serde_json::from_value(serde_json::json!({
        "TableName": name,
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"}
        ],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
            {"AttributeName": "gsi_pk", "AttributeType": "S"}
        ],
        "BillingMode": "PAY_PER_REQUEST",
        "GlobalSecondaryIndexes": [{
            "IndexName": "gsi-index",
            "KeySchema": [
                {"AttributeName": "gsi_pk", "KeyType": "HASH"}
            ],
            "Projection": {"ProjectionType": "ALL"}
        }]
    }))
    .unwrap();
    db.create_table(req).unwrap();
}

fn create_table_with_lsi(db: &Database, name: &str) {
    let req: CreateTableRequest = serde_json::from_value(serde_json::json!({
        "TableName": name,
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"}
        ],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
            {"AttributeName": "lsi_sk", "AttributeType": "S"}
        ],
        "BillingMode": "PAY_PER_REQUEST",
        "LocalSecondaryIndexes": [{
            "IndexName": "lsi-index",
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "lsi_sk", "KeyType": "RANGE"}
            ],
            "Projection": {"ProjectionType": "ALL"}
        }]
    }))
    .unwrap();
    db.create_table(req).unwrap();
}

// ---- Group A: CreateTable validation ordering ----

#[test]
fn create_table_empty_table_name_returns_constraint_format() {
    let result = serde_json::from_value::<CreateTableRequest>(serde_json::json!({
        "TableName": "",
        "BillingMode": "PAY_PER_REQUEST",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}]
    }));
    let err = result.unwrap_err().to_string();
    // Should contain multi-field constraint format, not the old flat message
    assert!(
        err.contains("2 validation errors detected"),
        "Expected multi-field constraint format, got: {err}"
    );
    assert!(
        err.contains("Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"),
        "Expected pattern constraint, got: {err}"
    );
    assert!(
        err.contains("Member must have length greater than or equal to 3"),
        "Expected length constraint, got: {err}"
    );
}

#[test]
fn create_table_invalid_pattern_returns_constraint_format() {
    let result = serde_json::from_value::<CreateTableRequest>(serde_json::json!({
        "TableName": "a!b",
        "BillingMode": "PAY_PER_REQUEST",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}]
    }));
    let err = result.unwrap_err().to_string();
    assert!(
        err.contains("1 validation error detected"),
        "Expected single constraint error, got: {err}"
    );
    assert!(
        err.contains("Value 'a!b' at 'tableName' failed to satisfy constraint"),
        "Expected tableName constraint, got: {err}"
    );
}

#[test]
fn create_table_short_name_returns_constraint_format() {
    // Table name "ab" is length 2: should get constraint format, not old flat message
    let result = serde_json::from_value::<CreateTableRequest>(serde_json::json!({
        "TableName": "ab",
        "BillingMode": "PAY_PER_REQUEST",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}]
    }));
    let err = result.unwrap_err().to_string();
    assert!(
        err.contains("1 validation error detected"),
        "Expected constraint format for short name, got: {err}"
    );
    assert!(
        err.contains("Member must have length greater than or equal to 3"),
        "Expected length constraint, got: {err}"
    );
}

#[test]
fn create_table_missing_name_still_returns_required_error() {
    let result = serde_json::from_value::<CreateTableRequest>(serde_json::json!({
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}]
    }));
    let err = result.unwrap_err().to_string();
    assert!(
        err.contains("The parameter 'TableName' is required but was not present in the request"),
        "Expected 'required' error for missing TableName, got: {err}"
    );
}

// ---- Group B: CreateTable vector index request-model constraints ----
//
// The dimensions form is captured verbatim from real DynamoDB (eu-west-2,
// 2026-08-11); the index-name forms follow the request-model constraint
// pattern shared with GSIs and LSIs.

fn vector_request(vix: serde_json::Value) -> serde_json::Value {
    serde_json::json!({
        "TableName": "VecTable",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST",
        "VectorIndexes": [vix]
    })
}

#[test]
fn create_table_vector_index_dimensions_zero_uses_enveloped_constraint_format() {
    let result = serde_json::from_value::<CreateTableRequest>(vector_request(serde_json::json!({
        "IndexName": "vix",
        "VectorAttribute": {"AttributeName": "embedding"},
        "Dimensions": 0,
        "DistanceFunction": "COSINE",
        "Projection": {"ProjectionType": "ALL"}
    })));
    let err = result.unwrap_err().to_string();
    assert!(
        err.contains(
            "1 validation error detected: Value '0' at 'vectorIndexes.1.member.dimensions' \
             failed to satisfy constraint: Member must have value greater than or equal to 1"
        ),
        "Expected enveloped dimensions constraint, got: {err}"
    );
}

#[test]
fn create_table_vector_index_short_name_uses_constraint_format() {
    let result = serde_json::from_value::<CreateTableRequest>(vector_request(serde_json::json!({
        "IndexName": "vx",
        "VectorAttribute": {"AttributeName": "embedding"},
        "Dimensions": 3,
        "DistanceFunction": "COSINE",
        "Projection": {"ProjectionType": "ALL"}
    })));
    let err = result.unwrap_err().to_string();
    assert!(
        err.contains("1 validation error detected"),
        "Expected single constraint error, got: {err}"
    );
    assert!(
        err.contains(
            "Value 'vx' at 'vectorIndexes.1.member.indexName' failed to satisfy constraint: \
             Member must have length greater than or equal to 3"
        ),
        "Expected indexName length constraint, got: {err}"
    );
}

#[test]
fn create_table_vector_index_missing_dimensions_reports_null_member() {
    let result = serde_json::from_value::<CreateTableRequest>(vector_request(serde_json::json!({
        "IndexName": "vix",
        "VectorAttribute": {"AttributeName": "embedding"},
        "DistanceFunction": "COSINE",
        "Projection": {"ProjectionType": "ALL"}
    })));
    let err = result.unwrap_err().to_string();
    assert!(
        err.contains(
            "Value null at 'vectorIndexes.1.member.dimensions' failed to satisfy constraint: \
             Member must not be null"
        ),
        "Expected null-member constraint, got: {err}"
    );
}

// ---- Group C: Query error messages ----

#[test]
fn query_rejects_invalid_select_value() {
    // Query checks Select after the expression-mixing check rather than with
    // the other members (captured 2026-10-09), so it is refused by the
    // operation, not while the request is decoded.
    let request = serde_json::from_value::<QueryRequest>(serde_json::json!({
        "TableName": "TestTable",
        "KeyConditionExpression": "pk = :pk",
        "ExpressionAttributeValues": {":pk": {"S": "a"}},
        "Select": "INVALID_VALUE"
    }))
    .unwrap();
    let err = make_db().query(request).unwrap_err().to_string();
    assert!(
        err.contains("at 'select' failed to satisfy constraint"),
        "Expected select enum validation error, got: {err}"
    );
    assert!(
        err.contains("SPECIFIC_ATTRIBUTES, COUNT, ALL_ATTRIBUTES, ALL_PROJECTED_ATTRIBUTES"),
        "Expected enum set in AWS API-model order, got: {err}"
    );
}

#[test]
fn scan_rejects_invalid_select_value() {
    // The newer validation layer checks Select once the request is read, so
    // the request decodes and `scan` refuses it, in the envelope.
    let request = serde_json::from_value::<ScanRequest>(serde_json::json!({
        "TableName": "TestTable",
        "Select": "BAD"
    }))
    .unwrap();
    let err = make_db().scan(request).unwrap_err().to_string();
    assert!(
        err.starts_with(
            "1 validation error detected: Value 'BAD' at 'select' failed to satisfy constraint"
        ),
        "Expected select enum validation error, got: {err}"
    );
}

#[test]
fn query_rejects_limit_zero() {
    let result = serde_json::from_value::<QueryRequest>(serde_json::json!({
        "TableName": "TestTable",
        "KeyConditionExpression": "pk = :pk",
        "ExpressionAttributeValues": {":pk": {"S": "a"}},
        "Limit": 0
    }));
    let err = result.unwrap_err().to_string();
    assert!(
        err.contains("at 'Limit' failed to satisfy constraint"),
        "Expected limit validation error, got: {err}"
    );
    assert!(
        err.contains("greater than or equal to 1"),
        "Expected limit >= 1, got: {err}"
    );
}

#[test]
fn scan_rejects_limit_zero() {
    let result = serde_json::from_value::<ScanRequest>(serde_json::json!({
        "TableName": "TestTable",
        "Limit": 0
    }));
    let err = result.unwrap_err().to_string();
    // In the newer validation layer Scan words it as Query does: capital 'Limit',
    // and the value is not echoed.
    assert!(
        err.contains("Value at 'Limit' failed to satisfy constraint"),
        "Expected scan limit validation error, got: {err}"
    );
    assert!(
        err.contains("greater than or equal to 1"),
        "Expected limit >= 1 message, got: {err}"
    );
}

#[test]
fn query_rejects_consistent_read_on_gsi() {
    let db = make_db();
    create_table_with_gsi(&db, "GsiTable");

    let request = QueryRequest {
        table_name: "GsiTable".to_string(),
        index_name: Some("gsi-index".to_string()),
        key_condition_expression: Some("gsi_pk = :pk".to_string()),
        expression_attribute_values: Some(HashMap::from([(
            ":pk".to_string(),
            AttributeValue::S("test".to_string()),
        )])),
        consistent_read: Some(true),
        ..Default::default()
    };

    let result = db.query(request);
    let err = result.unwrap_err();
    match err {
        DynoxideError::ValidationException(msg) => {
            assert!(
                msg.contains("Consistent reads are not supported on global secondary indexes"),
                "Expected GSI consistent read error, got: {msg}"
            );
        }
        other => panic!("Expected ValidationException, got: {other:?}"),
    }
}

#[test]
fn query_allows_consistent_read_on_lsi() {
    let db = make_db();
    create_table_with_lsi(&db, "LsiTable");

    let request = QueryRequest {
        table_name: "LsiTable".to_string(),
        index_name: Some("lsi-index".to_string()),
        key_condition_expression: Some("pk = :pk".to_string()),
        expression_attribute_values: Some(HashMap::from([(
            ":pk".to_string(),
            AttributeValue::S("test".to_string()),
        )])),
        consistent_read: Some(true),
        ..Default::default()
    };

    // Should succeed - ConsistentRead is allowed on LSIs
    let result = db.query(request);
    assert!(
        result.is_ok(),
        "ConsistentRead on LSI should be allowed: {result:?}"
    );
}

#[test]
fn query_rejects_undefined_expression_attribute_name_in_filter() {
    let db = make_db();
    create_table_with_gsi(&db, "NameRefTable");

    let request = QueryRequest {
        table_name: "NameRefTable".to_string(),
        key_condition_expression: Some("pk = :pk".to_string()),
        filter_expression: Some("#nonexistent = :val".to_string()),
        expression_attribute_values: Some(HashMap::from([
            (":pk".to_string(), AttributeValue::S("test".to_string())),
            (":val".to_string(), AttributeValue::S("x".to_string())),
        ])),
        // No ExpressionAttributeNames provided - #nonexistent is undefined
        ..Default::default()
    };

    let result = db.query(request);
    let err = result.unwrap_err();
    match err {
        DynoxideError::ValidationException(msg) => {
            assert!(
                msg.contains("Invalid FilterExpression"),
                "Expected 'Invalid FilterExpression' prefix, got: {msg}"
            );
        }
        other => panic!("Expected ValidationException, got: {other:?}"),
    }
}

#[test]
fn scan_rejects_consistent_read_on_gsi() {
    let db = make_db();
    create_table_with_gsi(&db, "GsiScanTable");

    let request = ScanRequest {
        table_name: "GsiScanTable".to_string(),
        index_name: Some("gsi-index".to_string()),
        consistent_read: Some(true),
        ..Default::default()
    };

    let result = db.scan(request);
    let err = result.unwrap_err();
    match err {
        DynoxideError::ValidationException(msg) => {
            assert!(
                msg.contains("Consistent reads are not supported on global secondary indexes"),
                "Expected GSI consistent read error, got: {msg}"
            );
        }
        other => panic!("Expected ValidationException, got: {other:?}"),
    }
}

// ---- Group B: Reserved word validation in expressions ----

#[test]
fn reserved_word_in_condition_expression_rejected() {
    let db = make_db();
    create_table_with_gsi(&db, "ReservedCondTbl");

    let request = dynoxide::actions::put_item::PutItemRequest {
        table_name: "ReservedCondTbl".to_string(),
        item: HashMap::from([
            ("pk".to_string(), AttributeValue::S("a".to_string())),
            ("sk".to_string(), AttributeValue::S("b".to_string())),
            (
                "status".to_string(),
                AttributeValue::S("active".to_string()),
            ),
        ]),
        condition_expression: Some("status = :val".to_string()),
        expression_attribute_values: Some(HashMap::from([(
            ":val".to_string(),
            AttributeValue::S("active".to_string()),
        )])),
        ..Default::default()
    };

    let err = db.put_item(request).unwrap_err();
    match err {
        DynoxideError::ValidationException(msg) => {
            assert!(msg.contains("reserved keyword"), "got: {msg}");
            assert!(msg.contains("status"), "got: {msg}");
        }
        other => panic!("Expected ValidationException, got: {other:?}"),
    }
}

#[test]
fn reserved_word_in_update_expression_rejected() {
    let db = make_db();
    create_table_with_gsi(&db, "ReservedUpdTbl");

    let request = dynoxide::actions::update_item::UpdateItemRequest {
        table_name: "ReservedUpdTbl".to_string(),
        key: HashMap::from([
            ("pk".to_string(), AttributeValue::S("a".to_string())),
            ("sk".to_string(), AttributeValue::S("b".to_string())),
        ]),
        update_expression: Some("SET name = :val".to_string()),
        expression_attribute_values: Some(HashMap::from([(
            ":val".to_string(),
            AttributeValue::S("Alice".to_string()),
        )])),
        ..Default::default()
    };

    let err = db.update_item(request).unwrap_err();
    match err {
        DynoxideError::ValidationException(msg) => {
            assert!(msg.contains("reserved keyword"), "got: {msg}");
            assert!(msg.contains("name"), "got: {msg}");
        }
        other => panic!("Expected ValidationException, got: {other:?}"),
    }
}

#[test]
fn reserved_word_in_filter_expression_rejected() {
    let db = make_db();
    create_table_with_gsi(&db, "ReservedFiltTbl");

    let request = QueryRequest {
        table_name: "ReservedFiltTbl".to_string(),
        key_condition_expression: Some("pk = :pk".to_string()),
        filter_expression: Some("status = :val".to_string()),
        expression_attribute_values: Some(HashMap::from([
            (":pk".to_string(), AttributeValue::S("a".to_string())),
            (":val".to_string(), AttributeValue::S("active".to_string())),
        ])),
        ..Default::default()
    };

    let err = db.query(request).unwrap_err();
    match err {
        DynoxideError::ValidationException(msg) => {
            assert!(msg.contains("reserved keyword"), "got: {msg}");
        }
        other => panic!("Expected ValidationException, got: {other:?}"),
    }
}

#[test]
fn reserved_word_in_projection_expression_rejected() {
    let db = make_db();
    create_table_with_gsi(&db, "ReservedProjTbl");

    let request = dynoxide::actions::get_item::GetItemRequest {
        table_name: "ReservedProjTbl".to_string(),
        key: HashMap::from([
            ("pk".to_string(), AttributeValue::S("a".to_string())),
            ("sk".to_string(), AttributeValue::S("b".to_string())),
        ]),
        projection_expression: Some("status".to_string()),
        ..Default::default()
    };

    let err = db.get_item(request).unwrap_err();
    match err {
        DynoxideError::ValidationException(msg) => {
            assert!(msg.contains("reserved keyword"), "got: {msg}");
        }
        other => panic!("Expected ValidationException, got: {other:?}"),
    }
}

#[test]
fn aliased_reserved_word_is_allowed() {
    let db = make_db();
    create_table_with_gsi(&db, "AliasedTbl");

    let request = dynoxide::actions::put_item::PutItemRequest {
        table_name: "AliasedTbl".to_string(),
        item: HashMap::from([
            ("pk".to_string(), AttributeValue::S("a".to_string())),
            ("sk".to_string(), AttributeValue::S("b".to_string())),
            (
                "status".to_string(),
                AttributeValue::S("active".to_string()),
            ),
        ]),
        condition_expression: Some("attribute_not_exists(#s)".to_string()),
        expression_attribute_names: Some(HashMap::from([("#s".to_string(), "status".to_string())])),
        ..Default::default()
    };

    db.put_item(request).unwrap();
}

#[test]
fn reserved_word_case_insensitive() {
    let db = make_db();
    create_table_with_gsi(&db, "CaseTbl");

    let request = dynoxide::actions::put_item::PutItemRequest {
        table_name: "CaseTbl".to_string(),
        item: HashMap::from([
            ("pk".to_string(), AttributeValue::S("a".to_string())),
            ("sk".to_string(), AttributeValue::S("b".to_string())),
        ]),
        condition_expression: Some("Status = :val".to_string()),
        expression_attribute_values: Some(HashMap::from([(
            ":val".to_string(),
            AttributeValue::S("active".to_string()),
        )])),
        ..Default::default()
    };

    assert!(
        db.put_item(request).is_err(),
        "Mixed-case reserved word should be rejected"
    );
}

// --------------------------------------------------------------------------
// UpdateExpression / ProjectionExpression syntax error context
// --------------------------------------------------------------------------

#[test]
fn update_expression_missing_eav_carries_invalid_update_expression_prefix() {
    // R7: UpdateItem with `SET attr1 = :v` and no ExpressionAttributeValues should
    // carry the `Invalid UpdateExpression:` prefix on the missing-EAV message.
    // UpdateItem wraps this family in the request-validation envelope at its
    // operation boundary (eu-west-2), so the prefix sits inside the envelope.
    use dynoxide::actions::create_table::CreateTableRequest;
    use dynoxide::actions::update_item::UpdateItemRequest;
    let db = make_db();
    let req: CreateTableRequest = serde_json::from_value(serde_json::json!({
        "TableName": "EavTbl",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST"
    }))
    .unwrap();
    db.create_table(req).unwrap();

    let req: UpdateItemRequest = serde_json::from_value(serde_json::json!({
        "TableName": "EavTbl",
        "Key": {"pk": {"S": "k1"}},
        "UpdateExpression": "SET attr1 = :v"
    }))
    .unwrap();
    let err = db.update_item(req).unwrap_err().to_string();
    assert!(
        err.starts_with(
            "1 validation error detected: Invalid UpdateExpression: \
             An expression attribute value used in expression is not defined"
        ),
        "Expected enveloped Invalid UpdateExpression: prefix on missing-EAV error, got: {err}"
    );
}

// ---- Group D: CreateTable INCLUDE-projection NonKeyAttributes validation ----
//
// A secondary index with ProjectionType INCLUDE must carry a NonKeyAttributes
// list. The rejection fires in the typed validator (validate_proj_structure),
// reached by both GSI and LSI, so the request deserialises and the
// ValidationException surfaces at create_table time. The exact wording is
// asserted against real AWS eu-west-2 by the Parity Suite.

#[test]
fn create_table_gsi_include_without_non_key_attributes_rejected() {
    let db = make_db();
    let req: CreateTableRequest = serde_json::from_value(serde_json::json!({
        "TableName": "GsiIncludeNoNka",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "gsipk", "AttributeType": "S"}
        ],
        "BillingMode": "PAY_PER_REQUEST",
        "GlobalSecondaryIndexes": [{
            "IndexName": "gsi_inc",
            "KeySchema": [{"AttributeName": "gsipk", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "INCLUDE"}
        }]
    }))
    .expect("INCLUDE with no NonKeyAttributes deserialises; rejection happens at create_table");
    match db.create_table(req) {
        Err(DynoxideError::ValidationException(msg)) => assert_eq!(
            msg,
            "One or more parameter values were invalid: ProjectionType is INCLUDE, but NonKeyAttributes is not specified"
        ),
        other => panic!("Expected ValidationException, got: {other:?}"),
    }
}

#[test]
fn create_table_lsi_include_without_non_key_attributes_rejected() {
    let db = make_db();
    let req: CreateTableRequest = serde_json::from_value(serde_json::json!({
        "TableName": "LsiIncludeNoNka",
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"}
        ],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
            {"AttributeName": "lsi_sk", "AttributeType": "S"}
        ],
        "BillingMode": "PAY_PER_REQUEST",
        "LocalSecondaryIndexes": [{
            "IndexName": "lsi_inc",
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "lsi_sk", "KeyType": "RANGE"}
            ],
            "Projection": {"ProjectionType": "INCLUDE"}
        }]
    }))
    .expect("INCLUDE with no NonKeyAttributes deserialises; rejection happens at create_table");
    match db.create_table(req) {
        Err(DynoxideError::ValidationException(msg)) => assert_eq!(
            msg,
            "One or more parameter values were invalid: ProjectionType is INCLUDE, but NonKeyAttributes is not specified"
        ),
        other => panic!("Expected ValidationException, got: {other:?}"),
    }
}

#[test]
fn create_table_gsi_include_with_non_key_attributes_succeeds() {
    let db = make_db();
    let req: CreateTableRequest = serde_json::from_value(serde_json::json!({
        "TableName": "GsiIncludeOk",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "gsipk", "AttributeType": "S"}
        ],
        "BillingMode": "PAY_PER_REQUEST",
        "GlobalSecondaryIndexes": [{
            "IndexName": "gsi_inc",
            "KeySchema": [{"AttributeName": "gsipk", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": ["extra"]}
        }]
    }))
    .unwrap();
    db.create_table(req)
        .expect("INCLUDE with a NonKeyAttributes list should succeed");
}

#[test]
fn create_table_gsi_all_with_non_key_attributes_rejected() {
    let db = make_db();
    let req: CreateTableRequest = serde_json::from_value(serde_json::json!({
        "TableName": "GsiAllWithNka",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "gsipk", "AttributeType": "S"}
        ],
        "BillingMode": "PAY_PER_REQUEST",
        "GlobalSecondaryIndexes": [{
            "IndexName": "gsi_all",
            "KeySchema": [{"AttributeName": "gsipk", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL", "NonKeyAttributes": ["extra"]}
        }]
    }))
    .unwrap();
    match db.create_table(req) {
        Err(DynoxideError::ValidationException(msg)) => assert_eq!(
            msg,
            "One or more parameter values were invalid: ProjectionType is ALL, but NonKeyAttributes is specified"
        ),
        other => panic!("Expected ValidationException, got: {other:?}"),
    }
}

#[test]
fn create_table_gsi_keys_only_with_non_key_attributes_rejected() {
    let db = make_db();
    let req: CreateTableRequest = serde_json::from_value(serde_json::json!({
        "TableName": "GsiKeysOnlyWithNka",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "gsipk", "AttributeType": "S"}
        ],
        "BillingMode": "PAY_PER_REQUEST",
        "GlobalSecondaryIndexes": [{
            "IndexName": "gsi_ko",
            "KeySchema": [{"AttributeName": "gsipk", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "KEYS_ONLY", "NonKeyAttributes": ["extra"]}
        }]
    }))
    .unwrap();
    match db.create_table(req) {
        Err(DynoxideError::ValidationException(msg)) => assert_eq!(
            msg,
            "One or more parameter values were invalid: ProjectionType is KEYS_ONLY, but NonKeyAttributes is specified"
        ),
        other => panic!("Expected ValidationException, got: {other:?}"),
    }
}

#[test]
fn create_table_gsi_include_empty_non_key_attributes_still_rejected() {
    // The empty-list case is caught earlier, on the JSON collector path, with
    // the multi-field "length greater than or equal to 1" envelope. This guards
    // that the new INCLUDE/absent rule does not disturb it.
    let result = serde_json::from_value::<CreateTableRequest>(serde_json::json!({
        "TableName": "GsiIncludeEmpty",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "gsipk", "AttributeType": "S"}
        ],
        "BillingMode": "PAY_PER_REQUEST",
        "GlobalSecondaryIndexes": [{
            "IndexName": "gsi_inc",
            "KeySchema": [{"AttributeName": "gsipk", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": []}
        }]
    }));
    let err = result.unwrap_err().to_string();
    assert!(
        err.contains("Member must have length greater than or equal to 1"),
        "Expected empty-NonKeyAttributes length constraint, got: {err}"
    );
}

// ---- Group E: CreateTable StreamSpecification consistency ----
//
// A stream that is disabled must not also carry a view type: the view type only
// has meaning when the stream is enabled, and real DynamoDB (eu-west-2, asserted
// by the Parity Suite) rejects the combination. The check lives in the typed
// validator, so the request deserialises and the ValidationException surfaces at
// create_table time.

#[test]
fn create_table_stream_disabled_with_view_type_rejected() {
    let db = make_db();
    let req: CreateTableRequest = serde_json::from_value(serde_json::json!({
        "TableName": "StreamDisabledView",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST",
        "StreamSpecification": {"StreamEnabled": false, "StreamViewType": "NEW_AND_OLD_IMAGES"}
    }))
    .expect("disabled stream with a view type deserialises; rejection happens at create_table");
    match db.create_table(req) {
        Err(DynoxideError::ValidationException(msg)) => assert_eq!(
            msg,
            "One or more parameter values were invalid: Table is being created with a stream disabled, UpdateViewType should not be specified"
        ),
        other => panic!("Expected ValidationException, got: {other:?}"),
    }
}

#[test]
fn create_table_stream_disabled_without_view_type_succeeds() {
    let db = make_db();
    let req: CreateTableRequest = serde_json::from_value(serde_json::json!({
        "TableName": "StreamDisabledNoView",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST",
        "StreamSpecification": {"StreamEnabled": false}
    }))
    .unwrap();
    db.create_table(req)
        .expect("disabled stream with no view type should succeed");
}

#[test]
fn create_table_stream_enabled_with_view_type_succeeds() {
    let db = make_db();
    let req: CreateTableRequest = serde_json::from_value(serde_json::json!({
        "TableName": "StreamEnabledView",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST",
        "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"}
    }))
    .unwrap();
    db.create_table(req)
        .expect("enabled stream with a view type should succeed");
}

/// DynamoDB refuses an enabled stream with no view type (eu-west-2 and
/// us-west-2, 30 November 2026), and no table is created.
#[test]
fn create_table_stream_enabled_without_view_type_is_refused() {
    let db = make_db();
    let req: CreateTableRequest = serde_json::from_value(serde_json::json!({
        "TableName": "StreamEnabledNoView",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST",
        "StreamSpecification": {"StreamEnabled": true}
    }))
    .unwrap();
    let err = db
        .create_table(req)
        .expect_err("an enabled stream with no view type should be refused");
    assert!(
        matches!(&err, DynoxideError::ValidationException(message) if message
            == "One or more parameter values were invalid: Table is being created with a \
                stream enabled, UpdateViewType is required"),
        "{err:?}"
    );
    assert!(
        db.describe_table(DescribeTableRequest {
            table_name: "StreamEnabledNoView".to_string(),
        })
        .is_err()
    );
}
