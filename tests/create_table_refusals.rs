//! CreateTable requests DynamoDB refuses: a key attribute name longer than
//! 255 characters, a table class it doesn't have, and a key schema fault in a
//! request that also lacks its throughput.
//!
//! Each answer was observed in eu-west-2 on 29 November 2026 for a request a
//! client sent, and none of the refused requests left a table behind. A
//! request built in code is given the same answers.

use dynoxide::Database;
use dynoxide::actions::create_table::CreateTableRequest;
use dynoxide::types::{
    AttributeDefinition, KeySchemaElement, KeyType, ProvisionedThroughput, ScalarAttributeType,
};
use serde_json::{Value, json};

const INVALID_TABLE_CLASS: &str = "Invalid table-class parameter provided. Please try again with a valid table-class \
     value: [STANDARD, STANDARD_INFREQUENT_ACCESS].";

const THROUGHPUT_MISSING: &str = "One or more parameter values were invalid: ReadCapacityUnits and WriteCapacityUnits \
     must both be specified when BillingMode is PROVISIONED";

const THROUGHPUT_NOT_WANTED: &str = "One or more parameter values were invalid: Neither ReadCapacityUnits nor \
     WriteCapacityUnits can be specified when BillingMode is PAY_PER_REQUEST";

const KEY_NOT_DEFINED: &str = "Invalid KeySchema: Some index key attribute have no definition";

/// What DynamoDB says of a key attribute name over the limit: the fault is
/// listed for the key schema and again for the attribute definitions.
fn name_too_long(name: &str) -> String {
    format!(
        "2 validation errors detected: Value '{name}' at 'keySchema.1.member.attributeName' \
         failed to satisfy constraint: Member must have length less than or equal to 255; \
         Value '{name}' at 'attributeDefinitions.1.member.attributeName' failed to satisfy \
         constraint: Member must have length less than or equal to 255"
    )
}

/// A code and message, as `(String, String)`.
type Refusal = (String, String);

fn validation(message: &str) -> Refusal {
    ("ValidationException".to_string(), message.to_string())
}

fn refusal(e: dynoxide::DynoxideError) -> Refusal {
    let code = e.error_type().rsplit('#').next().unwrap().to_string();
    (code, e.to_string())
}

/// Send a request as a client's JSON, which is checked as it is read.
fn create(db: &Database, request: Value) -> Result<Value, Refusal> {
    let request: CreateTableRequest = match serde_json::from_value(request) {
        Ok(request) => request,
        // A fault found while the body is read carries this marker to the
        // server, which answers it as a validation error.
        Err(e) => {
            let message = e.to_string();
            let message = message.strip_prefix("VALIDATION:").unwrap_or(&message);
            return Err(validation(message));
        }
    };
    create_built(db, request)
}

/// Send a request built in code, which nothing has read.
fn create_built(db: &Database, request: CreateTableRequest) -> Result<Value, Refusal> {
    db.create_table(request)
        .map(|response| serde_json::to_value(response).unwrap()["TableDescription"].clone())
        .map_err(refusal)
}

fn exists(db: &Database, table: &str) -> bool {
    db.describe_table(serde_json::from_value(json!({"TableName": table})).unwrap())
        .is_ok()
}

fn hash_key(name: &str) -> Value {
    json!([{"AttributeName": name, "KeyType": "HASH"}])
}

fn string_attribute(name: &str) -> Value {
    json!([{"AttributeName": name, "AttributeType": "S"}])
}

/// Two HASH elements naming the same attribute, with no definitions sent.
fn doubled_hash_key() -> Value {
    json!([
        {"AttributeName": "pk", "KeyType": "HASH"},
        {"AttributeName": "pk", "KeyType": "HASH"}
    ])
}

fn built(name: &str, key: &str) -> CreateTableRequest {
    CreateTableRequest {
        table_name: name.to_string(),
        key_schema: vec![KeySchemaElement {
            attribute_name: key.to_string(),
            key_type: KeyType::HASH,
        }],
        attribute_definitions: vec![AttributeDefinition {
            attribute_name: key.to_string(),
            attribute_type: ScalarAttributeType::S,
        }],
        billing_mode: Some("PAY_PER_REQUEST".to_string()),
        ..Default::default()
    }
}

// --- A key attribute name over 255 characters ------------------------------

#[test]
fn a_key_attribute_name_of_255_characters_is_taken() {
    let db = Database::memory().unwrap();
    let name = "k".repeat(255);
    let created = create(
        &db,
        json!({
            "TableName": "AtTheLimit",
            "KeySchema": hash_key(&name),
            "AttributeDefinitions": string_attribute(&name),
            "BillingMode": "PAY_PER_REQUEST"
        }),
    )
    .unwrap();
    assert_eq!(created["KeySchema"][0]["AttributeName"], name);

    assert!(create_built(&db, built("AtTheLimitBuilt", &name)).is_ok());
}

#[test]
fn a_key_attribute_name_of_256_characters_is_refused_in_both_lists() {
    let db = Database::memory().unwrap();
    let name = "k".repeat(256);
    assert_eq!(
        create(
            &db,
            json!({
                "TableName": "OverTheLimit",
                "KeySchema": hash_key(&name),
                "AttributeDefinitions": string_attribute(&name),
                "BillingMode": "PAY_PER_REQUEST"
            }),
        ),
        Err(validation(&name_too_long(&name)))
    );
    assert!(!exists(&db, "OverTheLimit"));
}

#[test]
fn a_request_built_in_code_is_refused_for_the_same_name() {
    let db = Database::memory().unwrap();
    let name = "k".repeat(256);
    assert_eq!(
        create_built(&db, built("OverTheLimit", &name)),
        Err(validation(&name_too_long(&name)))
    );
    assert!(!exists(&db, "OverTheLimit"));
}

/// Not observed: the length is counted in UTF-16 units, as a table name's
/// is. DynamoDB was sent 256 ASCII characters.
#[test]
fn a_key_attribute_names_length_is_counted_in_utf16_units() {
    let db = Database::memory().unwrap();
    // 128 characters outside the basic plane are 256 units.
    let over = "\u{1F600}".repeat(128);
    assert_eq!(
        create(
            &db,
            json!({
                "TableName": "OverInUnits",
                "KeySchema": hash_key(&over),
                "AttributeDefinitions": string_attribute(&over),
                "BillingMode": "PAY_PER_REQUEST"
            }),
        ),
        Err(validation(&name_too_long(&over)))
    );
    // 255 two-byte characters are 255 units, and 510 bytes.
    let at_limit = "\u{e9}".repeat(255);
    assert!(
        create(
            &db,
            json!({
                "TableName": "AtTheLimitInUnits",
                "KeySchema": hash_key(&at_limit),
                "AttributeDefinitions": string_attribute(&at_limit),
                "BillingMode": "PAY_PER_REQUEST"
            }),
        )
        .is_ok()
    );
}

/// Not observed: an over-long name beside a fault of another kind. The
/// length is listed with the faults of the `validation errors detected` kind,
/// which Dynoxide reports ahead of the others, so the length is what is
/// reported where the other fault was before.
#[test]
fn an_over_long_name_is_reported_ahead_of_a_fault_checked_later() {
    let db = Database::memory().unwrap();
    let name = "k".repeat(256);
    let in_the_key_schema = format!(
        "1 validation error detected: Value '{name}' at 'keySchema.1.member.attributeName' \
         failed to satisfy constraint: Member must have length less than or equal to 255"
    );
    // The key has no definition, which is a fault of its own.
    assert_eq!(
        create(
            &db,
            json!({
                "TableName": "TwoFaults",
                "KeySchema": hash_key(&name),
                "AttributeDefinitions": string_attribute("pk"),
                "BillingMode": "PAY_PER_REQUEST"
            }),
        ),
        Err(validation(&in_the_key_schema))
    );
    // On demand, with a throughput it can't have.
    assert_eq!(
        create(
            &db,
            json!({
                "TableName": "TwoFaults",
                "KeySchema": hash_key(&name),
                "AttributeDefinitions": string_attribute(&name),
                "BillingMode": "PAY_PER_REQUEST",
                "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}
            }),
        ),
        Err(validation(&name_too_long(&name)))
    );
    assert!(!exists(&db, "TwoFaults"));
}

// --- A table class DynamoDB doesn't have -----------------------------------

#[test]
fn an_unknown_table_class_is_refused_with_the_two_it_could_be() {
    let db = Database::memory().unwrap();
    assert_eq!(
        create(
            &db,
            json!({
                "TableName": "Classless",
                "KeySchema": hash_key("pk"),
                "AttributeDefinitions": string_attribute("pk"),
                "BillingMode": "PAY_PER_REQUEST",
                "TableClass": "FREQUENT_ACCESS"
            }),
        ),
        Err(validation(INVALID_TABLE_CLASS))
    );
    assert!(!exists(&db, "Classless"));

    let mut request = built("Classless", "pk");
    request.table_class = Some("FREQUENT_ACCESS".to_string());
    assert_eq!(
        create_built(&db, request),
        Err(validation(INVALID_TABLE_CLASS))
    );
    assert!(!exists(&db, "Classless"));
}

#[test]
fn a_table_class_it_has_is_taken_and_reported_alone() {
    let db = Database::memory().unwrap();
    let created = create(
        &db,
        json!({
            "TableName": "Standard",
            "KeySchema": hash_key("pk"),
            "AttributeDefinitions": string_attribute("pk"),
            "BillingMode": "PAY_PER_REQUEST",
            "TableClass": "STANDARD"
        }),
    )
    .unwrap();
    assert_eq!(
        created["TableClassSummary"],
        json!({"TableClass": "STANDARD"})
    );
}

// --- A key schema fault beside a throughput fault --------------------------

/// The three requests share a key schema that names an attribute with no
/// definition. Which fault is reported depends on the throughput alone.
#[test]
fn the_throughput_fault_is_reported_ahead_of_the_key_schema_fault() {
    let db = Database::memory().unwrap();

    // No billing mode, which is PROVISIONED, and no throughput.
    assert_eq!(
        create(
            &db,
            json!({
                "TableName": "Faulty",
                "AttributeDefinitions": [],
                "KeySchema": doubled_hash_key()
            }),
        ),
        Err(validation(THROUGHPUT_MISSING))
    );
    assert!(!exists(&db, "Faulty"));

    // On demand, with a throughput it can't have.
    assert_eq!(
        create(
            &db,
            json!({
                "TableName": "Faulty",
                "AttributeDefinitions": [],
                "KeySchema": doubled_hash_key(),
                "BillingMode": "PAY_PER_REQUEST",
                "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}
            }),
        ),
        Err(validation(THROUGHPUT_NOT_WANTED))
    );
    assert!(!exists(&db, "Faulty"));

    // With the throughput in order, the key schema fault is what is left.
    assert_eq!(
        create(
            &db,
            json!({
                "TableName": "Faulty",
                "AttributeDefinitions": [],
                "KeySchema": doubled_hash_key(),
                "BillingMode": "PROVISIONED",
                "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}
            }),
        ),
        Err(validation(KEY_NOT_DEFINED))
    );
    assert!(!exists(&db, "Faulty"));
}

#[test]
fn a_request_built_in_code_reports_the_throughput_fault_first_too() {
    let db = Database::memory().unwrap();
    let doubled = vec![
        KeySchemaElement {
            attribute_name: "pk".to_string(),
            key_type: KeyType::HASH,
        },
        KeySchemaElement {
            attribute_name: "pk".to_string(),
            key_type: KeyType::HASH,
        },
    ];

    assert_eq!(
        create_built(
            &db,
            CreateTableRequest {
                table_name: "Faulty".to_string(),
                key_schema: doubled.clone(),
                ..Default::default()
            },
        ),
        Err(validation(THROUGHPUT_MISSING))
    );

    assert_eq!(
        create_built(
            &db,
            CreateTableRequest {
                table_name: "Faulty".to_string(),
                key_schema: doubled,
                billing_mode: Some("PROVISIONED".to_string()),
                provisioned_throughput: Some(ProvisionedThroughput {
                    read_capacity_units: Some(5),
                    write_capacity_units: Some(5),
                }),
                ..Default::default()
            },
        ),
        Err(validation(KEY_NOT_DEFINED))
    );
    assert!(!exists(&db, "Faulty"));
}

/// Not observed: a request whose only fault is that it has no billing mode
/// and no throughput. The one request DynamoDB was sent with neither had a
/// key schema fault as well, so its refusal doesn't say what DynamoDB does
/// with this one. Dynoxide takes it, as it did before, and stores the table
/// as provisioned with no throughput.
#[test]
fn a_request_in_order_apart_from_its_missing_throughput_is_still_taken() {
    let db = Database::memory().unwrap();
    let created = create(
        &db,
        json!({
            "TableName": "NoThroughput",
            "AttributeDefinitions": string_attribute("pk"),
            "KeySchema": hash_key("pk")
        }),
    );
    assert!(created.is_ok(), "{created:?}");
    assert!(exists(&db, "NoThroughput"));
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
    async fn each_refusal_reaches_a_client_and_leaves_no_table() {
        let url = start_server().await;
        let long = "k".repeat(256);
        let rows = [
            (
                json!({
                    "TableName": "Refused",
                    "KeySchema": hash_key(&long),
                    "AttributeDefinitions": string_attribute(&long),
                    "BillingMode": "PAY_PER_REQUEST"
                }),
                name_too_long(&long),
            ),
            (
                json!({
                    "TableName": "Refused",
                    "KeySchema": hash_key("pk"),
                    "AttributeDefinitions": string_attribute("pk"),
                    "BillingMode": "PAY_PER_REQUEST",
                    "TableClass": "FREQUENT_ACCESS"
                }),
                INVALID_TABLE_CLASS.to_string(),
            ),
            (
                json!({
                    "TableName": "Refused",
                    "AttributeDefinitions": [],
                    "KeySchema": doubled_hash_key()
                }),
                THROUGHPUT_MISSING.to_string(),
            ),
        ];
        for (body, message) in rows {
            let (status, answer) = send(&url, "CreateTable", body).await;
            assert_eq!(status, 400, "{answer}");
            assert_eq!(
                answer["__type"],
                "com.amazon.coral.validate#ValidationException"
            );
            assert_eq!(answer["message"], message);

            let (status, answer) =
                send(&url, "DescribeTable", json!({"TableName": "Refused"})).await;
            assert_eq!(status, 400, "{answer}");
            assert_eq!(
                answer["message"],
                "Requested resource not found: Table: Refused not found"
            );
        }
    }
}
