//! CreateTable requests DynamoDB refuses: a key attribute name longer than
//! 255 characters, a table class it doesn't have, a table with neither a
//! billing mode nor a throughput, a key schema fault in a request that also
//! lacks its throughput, a stream view type or an encryption type it doesn't
//! have or doesn't take, and tags TagResource would refuse.
//!
//! The name, the class and the key schema fault were observed in eu-west-2 on
//! 29 November 2026, and the rest in eu-west-2 and us-west-2 on 30 November
//! 2026, each for a request a client sent. None of the refused requests left
//! a table behind. A request built in code is given the same answers.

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
/// length is checked after every other check, so the other fault is
/// reported, as it was before the length was checked.
#[test]
fn a_fault_of_another_kind_is_reported_ahead_of_an_over_long_name() {
    let db = Database::memory().unwrap();
    let name = "k".repeat(256);
    let long_key = |extra: Value| {
        let mut request = json!({
            "TableName": "TwoFaults",
            "KeySchema": hash_key(&name),
            "AttributeDefinitions": string_attribute(&name),
            "BillingMode": "PAY_PER_REQUEST"
        });
        for (member, value) in extra.as_object().unwrap() {
            request[member] = value.clone();
        }
        request
    };
    for (case, request, answer) in [
        (
            "a key with no definition",
            long_key(json!({"AttributeDefinitions": string_attribute("pk")})),
            validation(&format!(
                "One or more parameter values were invalid: Some index key attributes are not \
                 defined in AttributeDefinitions. Keys: [{name}], AttributeDefinitions: [pk]"
            )),
        ),
        (
            "a KeyType DynamoDB doesn't have",
            long_key(json!({"KeySchema": [{"AttributeName": name, "KeyType": "PARTITION"}]})),
            validation(
                "1 validation error detected: Value 'PARTITION' at 'keySchema.1.member.keyType' \
                 failed to satisfy constraint: Member must satisfy enum value set: [HASH, RANGE]",
            ),
        ),
        (
            "an on-demand table with a throughput",
            long_key(json!({
                "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}
            })),
            validation(THROUGHPUT_NOT_WANTED),
        ),
        (
            "a table class DynamoDB doesn't have",
            long_key(json!({"TableClass": "FREQUENT_ACCESS"})),
            validation(INVALID_TABLE_CLASS),
        ),
        (
            "a reserved tag key",
            long_key(json!({"Tags": [{"Key": "aws:reserved", "Value": "x"}]})),
            validation("Tag Key cannot be prefixed with aws:, Key: aws:reserved"),
        ),
    ] {
        assert_eq!(create(&db, request), Err(answer), "{case}");
    }
    assert!(!exists(&db, "TwoFaults"));

    // A table of the name that exists is reported too.
    create(
        &db,
        json!({
            "TableName": "TwoFaults",
            "KeySchema": hash_key("pk"),
            "AttributeDefinitions": string_attribute("pk"),
            "BillingMode": "PAY_PER_REQUEST"
        }),
    )
    .unwrap();
    let (code, _) = create(&db, long_key(json!({}))).unwrap_err();
    assert_eq!(code, "ResourceInUseException");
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

/// With no throughput, a table is refused for it ahead of a later fault,
/// whether the request names PROVISIONED or no billing mode at all, which is
/// PROVISIONED. That order was seen for an empty list of global or local
/// secondary indexes, an attribute definition no key or index uses, and a
/// disabled stream given a view type (eu-west-2 and us-west-2, 2 December
/// 2026), and for a key attribute with no definition, sent as no definitions
/// and one attribute named twice (eu-west-2, 29 November 2026). The rows
/// marked as going beyond those requests weren't seen. On demand, each fault
/// is reported for itself.
#[test]
fn the_missing_throughput_is_reported_ahead_of_a_later_fault() {
    let db = Database::memory().unwrap();
    let rows = [
        (
            json!({"AttributeDefinitions": [], "KeySchema": doubled_hash_key()}),
            KEY_NOT_DEFINED,
        ),
        // Beyond those requests: a key attribute with no definition among
        // the definitions given.
        (
            json!({"KeySchema": hash_key("other")}),
            "One or more parameter values were invalid: Some index key attributes are not \
             defined in AttributeDefinitions. Keys: [other], AttributeDefinitions: [pk]",
        ),
        // Beyond those requests: one attribute named twice, with its
        // definition given.
        (json!({"KeySchema": doubled_hash_key()}), KEY_NOT_DEFINED),
        (
            json!({"LocalSecondaryIndexes": []}),
            "One or more parameter values were invalid: List of LocalSecondaryIndexes is empty",
        ),
        (
            json!({"GlobalSecondaryIndexes": []}),
            "One or more parameter values were invalid: List of GlobalSecondaryIndexes is empty",
        ),
        (
            json!({"AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "spare", "AttributeType": "S"}
            ]}),
            "One or more parameter values were invalid: Number of attributes in KeySchema does \
             not exactly match number of attributes defined in AttributeDefinitions",
        ),
        (
            json!({"StreamSpecification": {"StreamEnabled": false, "StreamViewType": "NEW_IMAGE"}}),
            "One or more parameter values were invalid: Table is being created with a stream \
             disabled, UpdateViewType should not be specified",
        ),
    ];
    for (extra, message) in rows {
        for billing in [None, Some("PROVISIONED"), Some("PAY_PER_REQUEST")] {
            let mut request = json!({
                "TableName": "Later",
                "KeySchema": hash_key("pk"),
                "AttributeDefinitions": string_attribute("pk")
            });
            if let Some(mode) = billing {
                request["BillingMode"] = json!(mode);
            }
            for (member, value) in extra.as_object().unwrap() {
                request[member] = value.clone();
            }
            let expected = match billing {
                Some("PAY_PER_REQUEST") => message,
                _ => THROUGHPUT_MISSING,
            };
            assert_eq!(
                create(&db, request),
                Err(validation(expected)),
                "{extra} {billing:?}"
            );
        }
    }
    assert!(!exists(&db, "Later"));
}

/// A request whose only fault is that it has neither a billing mode nor a
/// throughput is refused as one naming PROVISIONED is: DynamoDB refused both
/// in the same words (eu-west-2 and us-west-2, 30 November 2026). Neither
/// leaves a table behind.
#[test]
fn a_table_with_neither_a_billing_mode_nor_a_throughput_is_refused() {
    let db = Database::memory().unwrap();
    for billing in [None, Some("PROVISIONED")] {
        let mut request = json!({
            "TableName": "NoThroughput",
            "AttributeDefinitions": string_attribute("pk"),
            "KeySchema": hash_key("pk")
        });
        if let Some(mode) = billing {
            request["BillingMode"] = json!(mode);
        }
        assert_eq!(
            create(&db, request),
            Err(validation(THROUGHPUT_MISSING)),
            "{billing:?}"
        );
        assert!(!exists(&db, "NoThroughput"));
    }

    // Built in code, with every optional member left at its default.
    assert_eq!(
        create_built(
            &db,
            CreateTableRequest {
                billing_mode: None,
                ..built("NoThroughput", "pk")
            }
        ),
        Err(validation(THROUGHPUT_MISSING))
    );
    assert!(!exists(&db, "NoThroughput"));

    // Either way of filling the gap is taken.
    assert!(
        create(
            &db,
            json!({
                "TableName": "OnDemand",
                "AttributeDefinitions": string_attribute("pk"),
                "KeySchema": hash_key("pk"),
                "BillingMode": "PAY_PER_REQUEST"
            }),
        )
        .is_ok()
    );
    assert!(
        create(
            &db,
            json!({
                "TableName": "Provisioned",
                "AttributeDefinitions": string_attribute("pk"),
                "KeySchema": hash_key("pk"),
                "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}
            }),
        )
        .is_ok()
    );
}

/// With no throughput, whether the request names PROVISIONED or no billing
/// mode, a view type or an encryption type outside its enum and more than 50
/// tags are reported ahead of the missing throughput, and the missing
/// throughput ahead of an `OnDemandThroughput` (eu-west-2 and us-west-2, 2
/// December 2026). A reserved or repeated tag key is reported where more than
/// 50 tags are, which wasn't captured. None leaves a table behind.
#[test]
fn a_request_with_no_throughput_reports_its_faults_in_dynamodbs_order() {
    let db = Database::memory().unwrap();
    let rows = [
        (
            json!({"OnDemandThroughput": {"MaxReadRequestUnits": 5}}),
            THROUGHPUT_MISSING,
        ),
        (
            json!({"Tags": (0..51).map(|i| json!({"Key": format!("k{i}"), "Value": "v"})).collect::<Vec<_>>()}),
            "Number of Tags exceed the current limit for the provided ResourceArn",
        ),
        (
            json!({"Tags": [{"Key": "aws:x", "Value": "v"}]}),
            "Tag Key cannot be prefixed with aws:, Key: aws:x",
        ),
        (
            json!({"Tags": [{"Key": "a", "Value": "v"}, {"Key": "a", "Value": "w"}]}),
            "Duplicate Tag Keys provided as input: Duplicate Tag Key found a",
        ),
        (
            json!({"SSESpecification": {"Enabled": true, "SSEType": "BOGUS"}}),
            &format!("1 validation error detected: {SSE_TYPE_OUTSIDE}"),
        ),
        (
            json!({"StreamSpecification": {"StreamEnabled": true, "StreamViewType": "BOGUS"}}),
            &format!("1 validation error detected: {STREAM_VIEW_TYPE_OUTSIDE}"),
        ),
    ];
    for (extra, message) in rows {
        for billing in [None, Some("PROVISIONED")] {
            let mut request = json!({
                "TableName": "Faulty",
                "AttributeDefinitions": string_attribute("pk"),
                "KeySchema": hash_key("pk")
            });
            for (member, value) in extra.as_object().unwrap() {
                request[member] = value.clone();
            }
            if let Some(mode) = billing {
                request["BillingMode"] = json!(mode);
            }
            assert_eq!(
                create(&db, request),
                Err(validation(message)),
                "{extra} {billing:?}"
            );
        }
    }
    assert!(!exists(&db, "Faulty"));
}

/// A throughput built in code is held to the units a client's JSON must give:
/// each present and at least 1, with the same answer. It used to make a table
/// provisioned at 0 and 0.
#[test]
fn a_throughput_built_in_code_needs_both_units_of_at_least_one() {
    let db = Database::memory().unwrap();
    let null = |member: &str| {
        format!(
            "Value null at 'provisionedThroughput.{member}' failed to satisfy constraint: \
             Member must not be null"
        )
    };
    let below = |units: i64, member: &str| {
        format!(
            "Value '{units}' at 'provisionedThroughput.{member}' failed to satisfy \
             constraint: Member must have value greater than or equal to 1"
        )
    };
    let rows = [
        (
            None,
            None,
            format!(
                "2 validation errors detected: {}; {}",
                null("writeCapacityUnits"),
                null("readCapacityUnits")
            ),
        ),
        (
            Some(0),
            Some(0),
            format!(
                "2 validation errors detected: {}; {}",
                below(0, "writeCapacityUnits"),
                below(0, "readCapacityUnits")
            ),
        ),
        (
            Some(5),
            None,
            format!(
                "1 validation error detected: {}",
                null("writeCapacityUnits")
            ),
        ),
        (
            Some(-1),
            Some(5),
            format!(
                "1 validation error detected: {}",
                below(-1, "readCapacityUnits")
            ),
        ),
    ];
    for (read, write, message) in rows {
        for billing in [None, Some("PROVISIONED")] {
            let built = CreateTableRequest {
                billing_mode: billing.map(str::to_string),
                provisioned_throughput: Some(ProvisionedThroughput {
                    read_capacity_units: read,
                    write_capacity_units: write,
                }),
                ..built("Units", "pk")
            };
            assert_eq!(
                create_built(&db, built),
                Err(validation(&message)),
                "{read:?} {write:?} {billing:?}"
            );

            // A client's JSON gets the same answer.
            let mut units = serde_json::Map::new();
            if let Some(read) = read {
                units.insert("ReadCapacityUnits".into(), json!(read));
            }
            if let Some(write) = write {
                units.insert("WriteCapacityUnits".into(), json!(write));
            }
            let mut request = json!({
                "TableName": "Units",
                "AttributeDefinitions": string_attribute("pk"),
                "KeySchema": hash_key("pk"),
                "ProvisionedThroughput": units
            });
            if let Some(mode) = billing {
                request["BillingMode"] = json!(mode);
            }
            assert_eq!(
                create(&db, request),
                Err(validation(&message)),
                "JSON {read:?} {write:?} {billing:?}"
            );
        }
    }
    assert!(!exists(&db, "Units"));
}

/// A GSI's throughput built in code is held to the same units, with the
/// answer a client's JSON gets. It used to make the index at 0 and 0.
#[test]
fn a_gsi_throughput_built_in_code_needs_both_units_of_at_least_one() {
    let db = Database::memory().unwrap();
    let at =
        |member: &str| format!("'globalSecondaryIndexes.1.member.provisionedThroughput.{member}'");
    let rows = [
        (
            json!({}),
            format!(
                "2 validation errors detected: Value null at {} failed to satisfy constraint: \
                 Member must not be null; Value null at {} failed to satisfy constraint: \
                 Member must not be null",
                at("writeCapacityUnits"),
                at("readCapacityUnits")
            ),
        ),
        (
            json!({"ReadCapacityUnits": 0, "WriteCapacityUnits": 0}),
            format!(
                "2 validation errors detected: Value '0' at {} failed to satisfy constraint: \
                 Member must have value greater than or equal to 1; Value '0' at {} failed to \
                 satisfy constraint: Member must have value greater than or equal to 1",
                at("writeCapacityUnits"),
                at("readCapacityUnits")
            ),
        ),
    ];
    for (units, message) in rows {
        let gsi = json!({
            "IndexName": "byPk",
            "KeySchema": hash_key("pk"),
            "Projection": {"ProjectionType": "ALL"},
            "ProvisionedThroughput": units
        });
        let built = CreateTableRequest {
            billing_mode: Some("PROVISIONED".to_string()),
            provisioned_throughput: Some(ProvisionedThroughput {
                read_capacity_units: Some(5),
                write_capacity_units: Some(5),
            }),
            global_secondary_indexes: Some(vec![serde_json::from_value(gsi.clone()).unwrap()]),
            ..built("GsiUnits", "pk")
        };
        assert_eq!(
            create_built(&db, built),
            Err(validation(&message)),
            "{units}"
        );

        // A client's JSON gets the same answer.
        let request = json!({
            "TableName": "GsiUnits",
            "AttributeDefinitions": string_attribute("pk"),
            "KeySchema": hash_key("pk"),
            "BillingMode": "PROVISIONED",
            "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5},
            "GlobalSecondaryIndexes": [gsi]
        });
        assert_eq!(
            create(&db, request),
            Err(validation(&message)),
            "JSON {units}"
        );
    }
    assert!(!exists(&db, "GsiUnits"));
}

// --- A stream view type or an encryption type ----------------------------

const STREAM_VIEW_TYPE_OUTSIDE: &str = "Value 'BOGUS' at 'streamSpecification.streamViewType' \
     failed to satisfy constraint: Member must satisfy enum value set: [OLD_IMAGE, KEYS_ONLY, \
     NEW_AND_OLD_IMAGES, NEW_IMAGE]";

const SSE_TYPE_OUTSIDE: &str = "Value 'BOGUS' at 'sSESpecification.sSEType' failed to satisfy \
     constraint: Member must satisfy enum value set: [AES256, KMS]";

/// An on-demand table keyed on `pk`, with `extra`'s members added.
fn with(name: &str, extra: Value) -> Value {
    let mut request = json!({
        "TableName": name,
        "KeySchema": hash_key("pk"),
        "AttributeDefinitions": string_attribute("pk"),
        "BillingMode": "PAY_PER_REQUEST"
    });
    for (member, value) in extra.as_object().unwrap() {
        request[member] = value.clone();
    }
    request
}

#[test]
fn a_stream_view_type_outside_the_enum_is_refused_whether_the_stream_is_on_or_off() {
    let db = Database::memory().unwrap();
    for enabled in [true, false] {
        assert_eq!(
            create(
                &db,
                with(
                    "Streamed",
                    json!({"StreamSpecification": {"StreamEnabled": enabled, "StreamViewType": "BOGUS"}})
                )
            ),
            Err(validation(&format!(
                "1 validation error detected: {STREAM_VIEW_TYPE_OUTSIDE}"
            ))),
            "StreamEnabled {enabled}"
        );
    }
    assert!(!exists(&db, "Streamed"));

    // A view type it has on a disabled stream keeps its own refusal.
    assert_eq!(
        create(
            &db,
            with(
                "Streamed",
                json!({"StreamSpecification": {"StreamEnabled": false, "StreamViewType": "KEYS_ONLY"}})
            )
        ),
        Err(validation(
            "One or more parameter values were invalid: Table is being created with a stream \
             disabled, UpdateViewType should not be specified"
        ))
    );
}

/// An enabled stream needs a view type. It used to be created with
/// `NEW_AND_OLD_IMAGES`.
#[test]
fn an_enabled_stream_with_no_view_type_is_refused() {
    let db = Database::memory().unwrap();
    assert_eq!(
        create(
            &db,
            with(
                "Streamed",
                json!({"StreamSpecification": {"StreamEnabled": true}})
            )
        ),
        Err(validation(
            "One or more parameter values were invalid: Table is being created with a stream \
             enabled, UpdateViewType is required"
        ))
    );
    assert!(!exists(&db, "Streamed"));

    // An encryption type outside its enum is reported ahead of it, as it is
    // ahead of a view type on a disabled stream.
    assert_eq!(
        create(
            &db,
            with(
                "Streamed",
                json!({
                    "StreamSpecification": {"StreamEnabled": true},
                    "SSESpecification": {"Enabled": true, "SSEType": "BOGUS"}
                })
            )
        ),
        Err(validation(&format!(
            "1 validation error detected: {SSE_TYPE_OUTSIDE}"
        )))
    );
    assert!(!exists(&db, "Streamed"));
}

#[test]
fn an_sse_type_outside_the_enum_is_refused_whatever_enabled_says() {
    let db = Database::memory().unwrap();
    for spec in [
        json!({"Enabled": true, "SSEType": "BOGUS"}),
        json!({"Enabled": false, "SSEType": "BOGUS"}),
        json!({"SSEType": "BOGUS"}),
    ] {
        assert_eq!(
            create(&db, with("Encrypted", json!({"SSESpecification": spec}))),
            Err(validation(&format!(
                "1 validation error detected: {SSE_TYPE_OUTSIDE}"
            ))),
            "{spec}"
        );
    }
    assert!(!exists(&db, "Encrypted"));
}

/// Both are listed in one message, the encryption type first.
#[test]
fn both_outside_their_enums_are_listed_together() {
    let db = Database::memory().unwrap();
    for enabled in [true, false] {
        assert_eq!(
            create(
                &db,
                with(
                    "Both",
                    json!({
                        "StreamSpecification": {"StreamEnabled": enabled, "StreamViewType": "BOGUS"},
                        "SSESpecification": {"Enabled": true, "SSEType": "BOGUS"}
                    })
                )
            ),
            Err(validation(&format!(
                "2 validation errors detected: {SSE_TYPE_OUTSIDE}; {STREAM_VIEW_TYPE_OUTSIDE}"
            ))),
            "StreamEnabled {enabled}"
        );
    }

    let mut request = with(
        "Both",
        json!({"StreamSpecification": {"StreamEnabled": true, "StreamViewType": "BOGUS"}}),
    );
    // With no billing mode and no throughput, the view type is reported
    // ahead of the missing throughput, as DynamoDB did.
    request.as_object_mut().unwrap().remove("BillingMode");
    assert_eq!(
        create(&db, request),
        Err(validation(&format!(
            "1 validation error detected: {STREAM_VIEW_TYPE_OUTSIDE}"
        )))
    );
    assert!(!exists(&db, "Both"));
}

#[test]
fn an_sse_type_it_has_but_doesnt_take_is_refused() {
    let db = Database::memory().unwrap();
    assert_eq!(
        create(
            &db,
            with(
                "Encrypted",
                json!({"SSESpecification": {"Enabled": true, "SSEType": "AES256"}})
            )
        ),
        Err(validation(
            "One or more parameter values were invalid: SSEType AES256 is not supported"
        ))
    );
    assert_eq!(
        create(
            &db,
            with(
                "Encrypted",
                json!({"SSESpecification": {"Enabled": false, "SSEType": "KMS"}})
            )
        ),
        Err(validation(
            "One or more parameter values were invalid: SSEType can not be specified if \
             Enabled is false"
        ))
    );
    assert!(!exists(&db, "Encrypted"));

    // KMS with encryption on is taken.
    assert!(
        create(
            &db,
            with(
                "Encrypted",
                json!({"SSESpecification": {"Enabled": true, "SSEType": "KMS"}})
            )
        )
        .is_ok()
    );
}

/// Not observed: a request with one of these faults and a fault that was
/// already reported, here a table of the name that exists. That fault is
/// still the one reported.
#[test]
fn a_table_that_exists_is_reported_ahead_of_these() {
    let db = Database::memory().unwrap();
    create(&db, with("Taken", json!({}))).unwrap();
    for extra in [
        json!({"StreamSpecification": {"StreamEnabled": true, "StreamViewType": "BOGUS"}}),
        json!({"SSESpecification": {"Enabled": true, "SSEType": "AES256"}}),
        json!({"Tags": [{"Key": "aws:reserved", "Value": "x"}]}),
    ] {
        let (code, _) = create(&db, with("Taken", extra.clone())).unwrap_err();
        assert_eq!(code, "ResourceInUseException", "{extra}");
    }
}

// --- Tags -------------------------------------------------------------------

#[test]
fn tags_are_refused_as_tag_resource_refuses_them() {
    let db = Database::memory().unwrap();
    let numbered = |count: usize| {
        (0..count)
            .map(|n| json!({"Key": format!("k{n}"), "Value": format!("v{n}")}))
            .collect::<Vec<_>>()
    };
    let mut fifty_one_with_a_repeat = numbered(50);
    fifty_one_with_a_repeat.push(json!({"Key": "k0", "Value": "v0"}));
    let mut reserved_and_fifty = vec![json!({"Key": "aws:reserved", "Value": "x"})];
    reserved_and_fifty.extend(numbered(50));
    for (tags, message) in [
        (
            json!([{"Key": "aws:reserved", "Value": "x"}]),
            "Tag Key cannot be prefixed with aws:, Key: aws:reserved",
        ),
        (
            json!([{"Key": "AWS:reserved", "Value": "x"}]),
            "Tag Key cannot be prefixed with aws:, Key: AWS:reserved",
        ),
        (
            json!([{"Key": "ok", "Value": "1"}, {"Key": "aws:reserved", "Value": "x"}]),
            "Tag Key cannot be prefixed with aws:, Key: aws:reserved",
        ),
        (
            json!(numbered(51)),
            "Number of Tags exceed the current limit for the provided ResourceArn",
        ),
        (
            json!(fifty_one_with_a_repeat),
            "Duplicate Tag Keys provided as input: Duplicate Tag Key found k0",
        ),
        (
            json!([
                {"Key": "dup", "Value": "a"},
                {"Key": "dup", "Value": "b"},
                {"Key": "aws:reserved", "Value": "x"}
            ]),
            "Duplicate Tag Keys provided as input: Duplicate Tag Key found dup",
        ),
        (
            json!(reserved_and_fifty),
            "Tag Key cannot be prefixed with aws:, Key: aws:reserved",
        ),
    ] {
        assert_eq!(
            create(&db, with("Tagged", json!({"Tags": tags.clone()}))),
            Err(validation(message)),
            "{tags}"
        );
        assert!(!exists(&db, "Tagged"));
    }

    // With no billing mode and no throughput, the tags are reported ahead of
    // the missing throughput: more than 50 as DynamoDB did, and a reserved
    // key where more than 50 are.
    for (tags, message) in [
        (
            json!(numbered(51)),
            "Number of Tags exceed the current limit for the provided ResourceArn",
        ),
        (
            json!([{"Key": "aws:reserved", "Value": "x"}]),
            "Tag Key cannot be prefixed with aws:, Key: aws:reserved",
        ),
    ] {
        let mut request = with("Tagged", json!({"Tags": tags}));
        request.as_object_mut().unwrap().remove("BillingMode");
        assert_eq!(create(&db, request), Err(validation(message)));
    }
    assert!(!exists(&db, "Tagged"));

    // Fifty are taken.
    assert!(create(&db, with("Tagged", json!({"Tags": numbered(50)}))).is_ok());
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
            (
                with(
                    "Refused",
                    json!({
                        "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "BOGUS"},
                        "SSESpecification": {"Enabled": true, "SSEType": "BOGUS"}
                    }),
                ),
                format!(
                    "2 validation errors detected: {SSE_TYPE_OUTSIDE}; {STREAM_VIEW_TYPE_OUTSIDE}"
                ),
            ),
            (
                with(
                    "Refused",
                    json!({"Tags": [{"Key": "dup", "Value": "a"}, {"Key": "dup", "Value": "b"}]}),
                ),
                "Duplicate Tag Keys provided as input: Duplicate Tag Key found dup".to_string(),
            ),
            (
                with(
                    "Refused",
                    json!({"StreamSpecification": {"StreamEnabled": true}}),
                ),
                "One or more parameter values were invalid: Table is being created with a stream \
                 enabled, UpdateViewType is required"
                    .to_string(),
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
