//! What UpdateTable refuses in a request that changes global secondary
//! indexes, before any index is built or dropped.
//!
//! The answers are DynamoDB's, observed in eu-west-2 on 29 November 2026: one
//! index create or delete per call, counted before the indexes are looked up;
//! throughput for a new index required on a provisioned table and refused on
//! an on-demand one; an INCLUDE projection that names no attributes; an
//! attribute defined twice in the request; a 21st index; an Update or a
//! Delete naming an index the table does not have; a Delete naming a local
//! secondary index; and a Create under a name already in use.
//!
//! Each case names an index of its own, so a case that is wrongly accepted
//! does not change the answer to the next.

use dynoxide::Database;
use dynoxide::actions::update_table::UpdateTableRequest;
use serde_json::{Value, json};

const ON_DEMAND: &str = "OnDemand";
const PROVISIONED: &str = "Provisioned";

const ONE_AT_A_TIME: &str = "Subscriber limit exceeded: Only 1 online index can be created or deleted \
     simultaneously per table";

fn database() -> Database {
    let db = Database::memory().unwrap();
    create(
        &db,
        json!({
            "TableName": ON_DEMAND,
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "BillingMode": "PAY_PER_REQUEST"
        }),
    );
    create(
        &db,
        json!({
            "TableName": PROVISIONED,
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}
        }),
    );
    db
}

fn create(db: &Database, request: Value) {
    db.create_table(serde_json::from_value(request).unwrap())
        .unwrap();
}

fn update(db: &Database, request: Value) -> Result<Value, (String, String)> {
    let request: UpdateTableRequest = serde_json::from_value(request).unwrap();
    db.update_table(request)
        .map(|response| serde_json::to_value(response).unwrap())
        .map_err(|e| {
            let code = e.error_type().rsplit('#').next().unwrap().to_string();
            (code, e.to_string())
        })
}

fn describe(db: &Database, table: &str) -> Value {
    let response = db
        .describe_table(serde_json::from_value(json!({"TableName": table})).unwrap())
        .unwrap();
    serde_json::to_value(response).unwrap()["Table"].clone()
}

fn index_names(db: &Database, table: &str) -> Vec<String> {
    describe(db, table)["GlobalSecondaryIndexes"]
        .as_array()
        .map(|indexes| {
            indexes
                .iter()
                .map(|index| index["IndexName"].as_str().unwrap().to_string())
                .collect()
        })
        .unwrap_or_default()
}

/// A Create action for an index keyed on one string attribute.
fn create_action(index: &str, attribute: &str) -> Value {
    json!({"Create": {
        "IndexName": index,
        "KeySchema": [{"AttributeName": attribute, "KeyType": "HASH"}],
        "Projection": {"ProjectionType": "ALL"}
    }})
}

fn string(attribute: &str) -> Value {
    json!({"AttributeName": attribute, "AttributeType": "S"})
}

fn refused(db: &Database, request: Value, code: &str, message: &str) {
    let shown = request.to_string();
    match update(db, request) {
        Ok(_) => panic!("expected {code}, but the request was accepted: {shown}"),
        Err(answer) => assert_eq!(
            answer,
            (code.to_string(), message.to_string()),
            "for {shown}"
        ),
    }
}

#[test]
fn two_index_creates_in_one_call_are_refused_and_neither_is_made() {
    let db = database();
    refused(
        &db,
        json!({
            "TableName": ON_DEMAND,
            "AttributeDefinitions": [string("gk"), string("gk2")],
            "GlobalSecondaryIndexUpdates": [
                create_action("two-creates-a", "gk"),
                create_action("two-creates-b", "gk2")
            ]
        }),
        "LimitExceededException",
        ONE_AT_A_TIME,
    );
    assert!(index_names(&db, ON_DEMAND).is_empty());
}

#[test]
fn index_changes_are_counted_before_the_indexes_are_looked_up() {
    let db = database();
    // One such delete alone is not found; two in a call never get that far.
    refused(
        &db,
        json!({
            "TableName": ON_DEMAND,
            "GlobalSecondaryIndexUpdates": [
                {"Delete": {"IndexName": "never-existed-a"}},
                {"Delete": {"IndexName": "never-existed-b"}}
            ]
        }),
        "LimitExceededException",
        ONE_AT_A_TIME,
    );
}

#[test]
fn a_create_and_a_delete_in_one_call_are_refused() {
    let db = database();
    refused(
        &db,
        json!({
            "TableName": ON_DEMAND,
            "AttributeDefinitions": [string("gk")],
            "GlobalSecondaryIndexUpdates": [
                create_action("create-and-delete", "gk"),
                {"Delete": {"IndexName": "never-existed-a"}}
            ]
        }),
        "LimitExceededException",
        ONE_AT_A_TIME,
    );
    assert!(index_names(&db, ON_DEMAND).is_empty());
}

#[test]
fn a_new_index_on_a_provisioned_table_needs_its_own_throughput() {
    let db = database();
    let message = "One or more parameter values were invalid: Both ReadCapacityUnits and \
                   WriteCapacityUnits must be specified for index: no-throughput";
    refused(
        &db,
        json!({
            "TableName": PROVISIONED,
            "AttributeDefinitions": [string("gk")],
            "GlobalSecondaryIndexUpdates": [create_action("no-throughput", "gk")]
        }),
        "ValidationException",
        message,
    );
    assert!(index_names(&db, PROVISIONED).is_empty());
}

#[test]
fn a_new_index_on_a_provisioned_table_keeps_the_throughput_it_was_given() {
    let db = database();
    let mut action = create_action("with-throughput", "gk");
    action["Create"]["ProvisionedThroughput"] =
        json!({"ReadCapacityUnits": 3, "WriteCapacityUnits": 2});
    update(
        &db,
        json!({
            "TableName": PROVISIONED,
            "AttributeDefinitions": [string("gk")],
            "GlobalSecondaryIndexUpdates": [action]
        }),
    )
    .unwrap();
    let index = &describe(&db, PROVISIONED)["GlobalSecondaryIndexes"][0];
    assert_eq!(index["IndexName"], "with-throughput");
    assert_eq!(index["ProvisionedThroughput"]["ReadCapacityUnits"], 3);
    assert_eq!(index["ProvisionedThroughput"]["WriteCapacityUnits"], 2);
}

/// An index added by UpdateTable keeps its throughput while the table is
/// provisioned, and is described at 0/0 once the table switches to on demand,
/// as it was before such an index kept its throughput. An index made with
/// the table keeps its throughput through the switch, as it always has. What
/// DynamoDB describes for either after a switch was not captured.
#[test]
fn a_switch_to_on_demand_drops_the_throughput_of_an_index_added_by_update_table_only() {
    let db = database();
    create(
        &db,
        json!({
            "TableName": "Switched",
            "AttributeDefinitions": [string("pk"), string("made-key")],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "GlobalSecondaryIndexes": [{
                "IndexName": "made",
                "KeySchema": [{"AttributeName": "made-key", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"},
                "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}
            }],
            "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}
        }),
    );
    let mut action = create_action("added", "gk");
    action["Create"]["ProvisionedThroughput"] =
        json!({"ReadCapacityUnits": 3, "WriteCapacityUnits": 3});
    update(
        &db,
        json!({
            "TableName": "Switched",
            "AttributeDefinitions": [string("gk")],
            "GlobalSecondaryIndexUpdates": [action]
        }),
    )
    .unwrap();
    // A later change that leaves the indexes alone rewrites their stored
    // definitions too.
    update(
        &db,
        json!({"TableName": "Switched", "DeletionProtectionEnabled": false}),
    )
    .unwrap();

    let throughput = |db: &Database| -> Vec<(String, i64, i64)> {
        describe(db, "Switched")["GlobalSecondaryIndexes"]
            .as_array()
            .unwrap()
            .iter()
            .map(|g| {
                let pt = &g["ProvisionedThroughput"];
                (
                    g["IndexName"].as_str().unwrap().to_string(),
                    pt["ReadCapacityUnits"].as_i64().unwrap(),
                    pt["WriteCapacityUnits"].as_i64().unwrap(),
                )
            })
            .collect()
    };
    let named = |name: &str, read, write| (name.to_string(), read, write);
    assert_eq!(throughput(&db), [named("made", 5, 5), named("added", 3, 3)]);

    update(
        &db,
        json!({"TableName": "Switched", "BillingMode": "PAY_PER_REQUEST"}),
    )
    .unwrap();
    assert_eq!(throughput(&db), [named("made", 5, 5), named("added", 0, 0)]);
}

/// What a new index's capacity unit below 1 is refused with. Not sent to
/// DynamoDB: AWS's API reference gives each unit of a `ProvisionedThroughput`
/// a minimum of 1, and the words are those an Update action's unit gets.
const CREATE_READ_UNITS_BELOW_ONE: &str = "1 validation error detected: Value '0' at \
     'globalSecondaryIndexUpdates.1.member.create.provisionedThroughput.readCapacityUnits' \
     failed to satisfy constraint: Member must have value greater than or equal to 1";

#[test]
fn a_new_index_with_a_capacity_unit_below_one_is_refused() {
    let db = database();
    let mut action = create_action("zero-reads", "gk");
    action["Create"]["ProvisionedThroughput"] =
        json!({"ReadCapacityUnits": 0, "WriteCapacityUnits": 5});
    refused(
        &db,
        json!({
            "TableName": PROVISIONED,
            "AttributeDefinitions": [string("gk")],
            "GlobalSecondaryIndexUpdates": [action]
        }),
        "ValidationException",
        CREATE_READ_UNITS_BELOW_ONE,
    );
    assert!(index_names(&db, PROVISIONED).is_empty());
}

#[test]
fn throughput_for_a_new_index_on_an_on_demand_table_is_refused() {
    let db = database();
    let mut action = create_action("with-throughput", "gk");
    action["Create"]["ProvisionedThroughput"] =
        json!({"ReadCapacityUnits": 1, "WriteCapacityUnits": 1});
    refused(
        &db,
        json!({
            "TableName": ON_DEMAND,
            "AttributeDefinitions": [string("gk")],
            "GlobalSecondaryIndexUpdates": [action]
        }),
        "ValidationException",
        "One or more parameter values were invalid: Neither ReadCapacityUnits nor \
         WriteCapacityUnits can be specified for index: with-throughput when BillingMode is \
         PAY_PER_REQUEST",
    );
    assert!(index_names(&db, ON_DEMAND).is_empty());
}

/// A file holding a table named `NoThroughput` the way a release before
/// CreateTable refused one with neither a billing mode nor a throughput
/// stored it: provisioned, with no throughput.
fn database_with_a_table_made_without_throughput() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("no-throughput.db");
    let path = path.to_str().unwrap();
    {
        let db = Database::new(path).unwrap();
        create(
            &db,
            json!({
                "TableName": "NoThroughput",
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}
            }),
        );
    }
    rusqlite::Connection::open(path)
        .unwrap()
        .execute(
            "UPDATE _tables SET provisioned_throughput = NULL WHERE table_name = 'NoThroughput'",
            [],
        )
        .unwrap();
    let db = Database::new(path).unwrap();
    (dir, db)
}

/// A table an earlier release created with neither a billing mode nor
/// throughput has no capacity to match, so an index added to it needs none.
#[test]
fn a_table_created_without_throughput_takes_a_new_index_without_any() {
    let (_dir, db) = database_with_a_table_made_without_throughput();
    update(
        &db,
        json!({
            "TableName": "NoThroughput",
            "AttributeDefinitions": [string("gk")],
            "GlobalSecondaryIndexUpdates": [create_action("by-gk", "gk")]
        }),
    )
    .unwrap();
    assert_eq!(index_names(&db, "NoThroughput"), ["by-gk"]);
}

/// Such a table also takes a new index whose throughput names one unit only,
/// as it did before an index kept its throughput. Nothing is stored for it:
/// the index is described with neither unit, never with one beside a zero. A
/// throughput naming both units is kept. DynamoDB has no such table, so none
/// of this is its behaviour.
#[test]
fn a_table_created_without_throughput_stores_an_index_throughput_only_when_it_is_whole() {
    let (_dir, db) = database_with_a_table_made_without_throughput();
    let cases = [
        ("read-only", json!({"ReadCapacityUnits": 1}), (0, 0)),
        ("write-only", json!({"WriteCapacityUnits": 1}), (0, 0)),
        ("empty", json!({}), (0, 0)),
        (
            "whole",
            json!({"ReadCapacityUnits": 3, "WriteCapacityUnits": 2}),
            (3, 2),
        ),
    ];
    for (n, (index, throughput, _)) in cases.iter().enumerate() {
        let attribute = format!("g{n}");
        let mut action = create_action(index, &attribute);
        action["Create"]["ProvisionedThroughput"] = throughput.clone();
        update(
            &db,
            json!({
                "TableName": "NoThroughput",
                "AttributeDefinitions": [string(&attribute)],
                "GlobalSecondaryIndexUpdates": [action]
            }),
        )
        .unwrap();
    }
    let table = describe(&db, "NoThroughput");
    for (index, _, (read, write)) in cases {
        let described = table["GlobalSecondaryIndexes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|g| g["IndexName"] == index)
            .unwrap();
        assert_eq!(
            described["ProvisionedThroughput"]["ReadCapacityUnits"], read,
            "{index}"
        );
        assert_eq!(
            described["ProvisionedThroughput"]["WriteCapacityUnits"], write,
            "{index}"
        );
    }
}

#[test]
fn an_include_projection_that_names_no_attributes_is_refused() {
    let db = database();
    let mut action = create_action("include-nothing", "gk");
    action["Create"]["Projection"] = json!({"ProjectionType": "INCLUDE"});
    refused(
        &db,
        json!({
            "TableName": ON_DEMAND,
            "AttributeDefinitions": [string("gk")],
            "GlobalSecondaryIndexUpdates": [action]
        }),
        "ValidationException",
        "One or more parameter values were invalid: ProjectionType is INCLUDE, but \
         NonKeyAttributes is not specified",
    );
}

#[test]
fn a_keys_only_projection_that_names_attributes_is_still_refused() {
    let db = database();
    let mut action = create_action("keys-only-named", "gk");
    action["Create"]["Projection"] =
        json!({"ProjectionType": "KEYS_ONLY", "NonKeyAttributes": ["extra"]});
    refused(
        &db,
        json!({
            "TableName": ON_DEMAND,
            "AttributeDefinitions": [string("gk")],
            "GlobalSecondaryIndexUpdates": [action]
        }),
        "ValidationException",
        "One or more parameter values were invalid: ProjectionType is KEYS_ONLY, but \
         NonKeyAttributes is specified",
    );
}

#[test]
fn an_attribute_defined_twice_is_refused_and_no_index_is_added() {
    let db = database();
    refused(
        &db,
        json!({
            "TableName": ON_DEMAND,
            "AttributeDefinitions": [
                string("gk"),
                {"AttributeName": "gk", "AttributeType": "N"}
            ],
            "GlobalSecondaryIndexUpdates": [create_action("defined-twice", "gk")]
        }),
        "ValidationException",
        "Attribute Name is duplicated: gk",
    );
    let table = describe(&db, ON_DEMAND);
    assert!(table.get("GlobalSecondaryIndexes").is_none());
    assert_eq!(table["AttributeDefinitions"], json!([string("pk")]));
}

/// A definition that clashes with one the table already stores is not a
/// duplicate: the stored type wins and the request is accepted.
#[test]
fn redefining_a_stored_attribute_is_still_accepted_and_keeps_the_stored_type() {
    let db = database();
    update(
        &db,
        json!({
            "TableName": ON_DEMAND,
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "N"},
                string("gk")
            ],
            "GlobalSecondaryIndexUpdates": [create_action("redeclared", "gk")]
        }),
    )
    .unwrap();
    let definitions = describe(&db, ON_DEMAND)["AttributeDefinitions"].clone();
    assert!(definitions.as_array().unwrap().contains(&string("pk")));
}

#[test]
fn an_update_of_an_index_the_table_does_not_have_is_not_found_on_either_billing_mode() {
    let db = database();
    for table in [ON_DEMAND, PROVISIONED] {
        refused(
            &db,
            json!({
                "TableName": table,
                "GlobalSecondaryIndexUpdates": [{"Update": {
                    "IndexName": "never-existed-a",
                    "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}
                }}]
            }),
            "ResourceNotFoundException",
            &format!("Requested resource not found: Index never-existed-a for table {table}"),
        );
    }
}

#[test]
fn a_delete_of_an_index_the_table_does_not_have_names_the_index_and_the_table() {
    let db = database();
    refused(
        &db,
        json!({
            "TableName": ON_DEMAND,
            "GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": "by-nothing"}}]
        }),
        "ResourceNotFoundException",
        "Requested resource not found: Index by-nothing for table OnDemand",
    );
}

#[test]
fn a_delete_naming_a_local_secondary_index_is_refused_and_leaves_both_indexes() {
    let db = database();
    create(
        &db,
        json!({
            "TableName": "Both",
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"}
            ],
            "AttributeDefinitions": [string("pk"), string("sk"), string("shared_attr")],
            "LocalSecondaryIndexes": [{
                "IndexName": "lsi-main",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "shared_attr", "KeyType": "RANGE"}
                ],
                "Projection": {"ProjectionType": "ALL"}
            }],
            "GlobalSecondaryIndexes": [{
                "IndexName": "gsi-main",
                "KeySchema": [{"AttributeName": "shared_attr", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            }],
            "BillingMode": "PAY_PER_REQUEST"
        }),
    );
    refused(
        &db,
        json!({
            "TableName": "Both",
            "GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": "lsi-main"}}]
        }),
        "ValidationException",
        "Cannot delete an index that is not a GlobalSecondaryIndex: lsi-main",
    );
    let table = describe(&db, "Both");
    assert_eq!(table["GlobalSecondaryIndexes"][0]["IndexName"], "gsi-main");
    assert_eq!(table["LocalSecondaryIndexes"][0]["IndexName"], "lsi-main");

    update(
        &db,
        json!({
            "TableName": "Both",
            "GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": "gsi-main"}}]
        }),
    )
    .unwrap();
    assert!(index_names(&db, "Both").is_empty());
}

#[test]
fn a_create_under_a_name_already_in_use_is_refused_and_the_index_is_left_alone() {
    let db = database();
    create(
        &db,
        json!({
            "TableName": "Named",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [string("pk"), string("g1")],
            "GlobalSecondaryIndexes": [{
                "IndexName": "dupname",
                "KeySchema": [{"AttributeName": "g1", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            }],
            "BillingMode": "PAY_PER_REQUEST"
        }),
    );
    refused(
        &db,
        json!({
            "TableName": "Named",
            "AttributeDefinitions": [string("g2")],
            "GlobalSecondaryIndexUpdates": [create_action("dupname", "g2")]
        }),
        "ValidationException",
        "Attempting to create an index which already exists",
    );
    let indexes = describe(&db, "Named")["GlobalSecondaryIndexes"].clone();
    assert_eq!(indexes.as_array().unwrap().len(), 1);
    assert_eq!(indexes[0]["KeySchema"][0]["AttributeName"], "g1");
}

/// A table at the limit of 20 global secondary indexes, each keyed on its own
/// attribute and projecting `projected` attributes.
fn create_with_twenty_indexes(db: &Database, table: &str, projected: &[String]) {
    let mut definitions = vec![string("pk")];
    let mut indexes = Vec::new();
    for i in 0..20 {
        let attribute = format!("gsi{i}pk");
        definitions.push(string(&attribute));
        let projection = if projected.is_empty() {
            json!({"ProjectionType": "KEYS_ONLY"})
        } else {
            json!({"ProjectionType": "INCLUDE", "NonKeyAttributes": projected})
        };
        indexes.push(json!({
            "IndexName": format!("gsi{i}"),
            "KeySchema": [{"AttributeName": attribute, "KeyType": "HASH"}],
            "Projection": projection
        }));
    }
    create(
        db,
        json!({
            "TableName": table,
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": definitions,
            "GlobalSecondaryIndexes": indexes,
            "BillingMode": "PAY_PER_REQUEST"
        }),
    );
}

#[test]
fn a_twenty_first_index_is_refused_and_not_added() {
    let db = database();
    create_with_twenty_indexes(&db, "Full", &[]);
    let mut action = create_action("gsi20", "gsi20pk");
    action["Create"]["Projection"] = json!({"ProjectionType": "KEYS_ONLY"});
    refused(
        &db,
        json!({
            "TableName": "Full",
            "AttributeDefinitions": [string("gsi20pk")],
            "GlobalSecondaryIndexUpdates": [action]
        }),
        "LimitExceededException",
        "Subscriber limit exceeded: Number of global secondary indexes exceeds per-table limit \
         of 20",
    );
    let names = index_names(&db, "Full");
    assert_eq!(names.len(), 20);
    assert!(!names.contains(&"gsi20".to_string()));
}

/// The budget of 100 projected attributes is shared by every index of a
/// table, and a name projected into two indexes counts twice.
#[test]
fn create_table_refuses_more_than_a_hundred_projected_attributes_across_indexes() {
    let db = database();
    let names: Vec<String> = (0..20).map(|i| format!("a{i}")).collect();
    let mut definitions = vec![string("pk")];
    let mut indexes = Vec::new();
    for i in 0..6 {
        definitions.push(string(&format!("g{i}")));
        indexes.push(json!({
            "IndexName": format!("idx{i}"),
            "KeySchema": [{"AttributeName": format!("g{i}"), "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": names}
        }));
    }
    let request = json!({
        "TableName": "OverBudget",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": definitions,
        "GlobalSecondaryIndexes": indexes,
        "BillingMode": "PAY_PER_REQUEST"
    });
    let error = db
        .create_table(serde_json::from_value(request).unwrap())
        .unwrap_err();
    assert!(error.error_type().ends_with("#ValidationException"));
    assert_eq!(
        error.to_string(),
        "One or more parameter values were invalid: Number of projected attributes in all \
         indexes exceeds limit of 100, number of projected attributes:120"
    );
    let tables = db
        .list_tables(serde_json::from_value(json!({})).unwrap())
        .unwrap();
    assert!(!tables.table_names.contains(&"OverBudget".to_string()));
}

#[test]
fn create_table_accepts_exactly_a_hundred_projected_attributes() {
    let db = database();
    let names: Vec<String> = (0..20).map(|i| format!("a{i}")).collect();
    let mut definitions = vec![string("pk")];
    let mut indexes = Vec::new();
    for i in 0..5 {
        definitions.push(string(&format!("g{i}")));
        indexes.push(json!({
            "IndexName": format!("idx{i}"),
            "KeySchema": [{"AttributeName": format!("g{i}"), "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": names}
        }));
    }
    create(
        &db,
        json!({
            "TableName": "OnBudget",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": definitions,
            "GlobalSecondaryIndexes": indexes,
            "BillingMode": "PAY_PER_REQUEST"
        }),
    );
}

/// The same budget, met by an index added later. DynamoDB's answer to this
/// request is not captured; the rule and the message are CreateTable's.
#[test]
fn an_added_index_that_takes_the_table_past_a_hundred_projected_attributes_is_refused() {
    let db = database();
    let names: Vec<String> = (0..20).map(|i| format!("a{i}")).collect();
    let mut definitions = vec![string("pk")];
    let mut indexes = Vec::new();
    for i in 0..5 {
        definitions.push(string(&format!("g{i}")));
        indexes.push(json!({
            "IndexName": format!("idx{i}"),
            "KeySchema": [{"AttributeName": format!("g{i}"), "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": names}
        }));
    }
    create(
        &db,
        json!({
            "TableName": "OnBudget",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": definitions,
            "GlobalSecondaryIndexes": indexes,
            "BillingMode": "PAY_PER_REQUEST"
        }),
    );
    let mut action = create_action("one-more", "gk");
    action["Create"]["Projection"] =
        json!({"ProjectionType": "INCLUDE", "NonKeyAttributes": ["a0"]});
    refused(
        &db,
        json!({
            "TableName": "OnBudget",
            "AttributeDefinitions": [string("gk")],
            "GlobalSecondaryIndexUpdates": [action]
        }),
        "ValidationException",
        "One or more parameter values were invalid: Number of projected attributes in all \
         indexes exceeds limit of 100, number of projected attributes:101",
    );
}

#[test]
fn throughput_sent_with_a_pay_per_request_billing_mode_has_its_own_message() {
    let db = database();
    let five = json!({"ReadCapacityUnits": 5, "WriteCapacityUnits": 5});
    refused(
        &db,
        json!({
            "TableName": ON_DEMAND,
            "BillingMode": "PAY_PER_REQUEST",
            "ProvisionedThroughput": five
        }),
        "ValidationException",
        "One or more parameter values were invalid: ProvisionedThroughput cannot be specified \
         when BillingMode is PAY_PER_REQUEST",
    );
    // Throughput alone, to a table that is already on demand, keeps the
    // message that names the two units.
    refused(
        &db,
        json!({"TableName": ON_DEMAND, "ProvisionedThroughput": five}),
        "ValidationException",
        "One or more parameter values were invalid: Neither ReadCapacityUnits nor \
         WriteCapacityUnits can be specified when BillingMode is PAY_PER_REQUEST",
    );
}

#[test]
fn a_table_with_a_vector_index_cannot_switch_to_provisioned() {
    let db = database();
    create(
        &db,
        json!({
            "TableName": "Vectored",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [string("pk")],
            "BillingMode": "PAY_PER_REQUEST",
            "VectorIndexes": [{
                "IndexName": "idx2",
                "VectorAttribute": {"AttributeName": "emb"},
                "Dimensions": 8,
                "DistanceFunction": "COSINE",
                "Projection": {"ProjectionType": "KEYS_ONLY"}
            }]
        }),
    );
    refused(
        &db,
        json!({
            "TableName": "Vectored",
            "BillingMode": "PROVISIONED",
            "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}
        }),
        "ValidationException",
        "One or more parameter values were invalid: Vector indexes are only supported for \
         PAY_PER_REQUEST tables",
    );
    let table = describe(&db, "Vectored");
    assert_eq!(
        table["BillingModeSummary"]["BillingMode"],
        "PAY_PER_REQUEST"
    );
    assert_eq!(table["VectorIndexes"][0]["IndexName"], "idx2");
}

#[cfg(feature = "http-server")]
mod over_http {
    use super::*;

    async fn start_server() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let db = database();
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
        (status, response.json().await.unwrap())
    }

    #[tokio::test]
    async fn the_same_refusals_reach_a_wire_client() {
        let url = start_server().await;
        let mut with_throughput = create_action("with-throughput", "gk");
        with_throughput["Create"]["ProvisionedThroughput"] =
            json!({"ReadCapacityUnits": 1, "WriteCapacityUnits": 1});
        let mut zero_reads = create_action("zero-reads", "gk");
        zero_reads["Create"]["ProvisionedThroughput"] =
            json!({"ReadCapacityUnits": 0, "WriteCapacityUnits": 5});
        let cases = [
            (
                json!({
                    "TableName": PROVISIONED,
                    "AttributeDefinitions": [string("gk")],
                    "GlobalSecondaryIndexUpdates": [zero_reads]
                }),
                "com.amazon.coral.validate#ValidationException",
                CREATE_READ_UNITS_BELOW_ONE.to_string(),
            ),
            (
                json!({
                    "TableName": ON_DEMAND,
                    "AttributeDefinitions": [string("gk"), string("gk2")],
                    "GlobalSecondaryIndexUpdates": [
                        create_action("two-creates-a", "gk"),
                        create_action("two-creates-b", "gk2")
                    ]
                }),
                "com.amazonaws.dynamodb.v20120810#LimitExceededException",
                ONE_AT_A_TIME.to_string(),
            ),
            (
                json!({
                    "TableName": PROVISIONED,
                    "AttributeDefinitions": [string("gk")],
                    "GlobalSecondaryIndexUpdates": [create_action("no-throughput", "gk")]
                }),
                "com.amazon.coral.validate#ValidationException",
                "One or more parameter values were invalid: Both ReadCapacityUnits and \
                 WriteCapacityUnits must be specified for index: no-throughput"
                    .to_string(),
            ),
            (
                json!({
                    "TableName": ON_DEMAND,
                    "AttributeDefinitions": [string("gk")],
                    "GlobalSecondaryIndexUpdates": [with_throughput]
                }),
                "com.amazon.coral.validate#ValidationException",
                "One or more parameter values were invalid: Neither ReadCapacityUnits nor \
                 WriteCapacityUnits can be specified for index: with-throughput when \
                 BillingMode is PAY_PER_REQUEST"
                    .to_string(),
            ),
            (
                json!({
                    "TableName": ON_DEMAND,
                    "AttributeDefinitions": [
                        string("gk"),
                        {"AttributeName": "gk", "AttributeType": "N"}
                    ],
                    "GlobalSecondaryIndexUpdates": [create_action("defined-twice", "gk")]
                }),
                "com.amazon.coral.validate#ValidationException",
                "Attribute Name is duplicated: gk".to_string(),
            ),
            (
                json!({
                    "TableName": ON_DEMAND,
                    "GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": "by-nothing"}}]
                }),
                "com.amazonaws.dynamodb.v20120810#ResourceNotFoundException",
                "Requested resource not found: Index by-nothing for table OnDemand".to_string(),
            ),
        ];
        for (body, error_type, message) in cases {
            let shown = body.to_string();
            let (status, answer) = send(&url, "UpdateTable", body).await;
            assert_eq!(status, 400, "for {shown}: {answer}");
            assert_eq!(answer["__type"], error_type, "for {shown}");
            assert_eq!(answer["message"], message, "for {shown}");
        }
        let (_, described) = send(&url, "DescribeTable", json!({"TableName": ON_DEMAND})).await;
        assert!(described["Table"].get("GlobalSecondaryIndexes").is_none());
    }
}
