//! What a PartiQL SELECT is charged when its partition key condition names a
//! value that cannot be the key: a boolean, or a number on a string key.
//!
//! Beside closed sort-key ranges written as two comparisons DynamoDB accepts
//! the statement and finds nothing. The value names no partition, so the read
//! covers the whole table and costs what reading the whole table costs,
//! however many ranges there are: on a small on-demand table, 2 read units
//! eventually consistent and 4 under ConsistentRead (captured eu-west-2 and
//! us-east-1, 4 and 5 November 2026).

use dynoxide::Database;
use dynoxide::actions::execute_statement::{ExecuteStatementRequest, ExecuteStatementResponse};
use serde_json::{Value, json};

const RANGES: [&str; 3] = [
    "(sk >= 'a' AND sk <= 'b')",
    "((sk >= 'a' AND sk <= 'b') OR (sk >= 'c' AND sk <= 'd'))",
    "((sk >= 'a' AND sk <= 'b') OR (sk >= 'c' AND sk <= 'd') OR (sk >= 'e' AND sk <= 'f'))",
];

/// `Unkeyable`, keyed on string `pk` and `sk`, with `rows` items of about
/// `bytes` bytes each under `pk = 'k'`.
fn db(billing: Value, rows: usize, bytes: usize) -> Database {
    let mut table = json!({
        "TableName": "Unkeyable",
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"}
        ],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"}
        ]
    });
    for (name, value) in billing.as_object().unwrap() {
        table[name] = value.clone();
    }
    let db = Database::memory().unwrap();
    db.create_table(serde_json::from_value(table).unwrap())
        .unwrap();
    for n in 1..=rows {
        db.put_item(
            serde_json::from_value(json!({"TableName": "Unkeyable", "Item": {
                "pk": {"S": "k"}, "sk": {"S": format!("row-{n}")},
                "payload": {"S": "x".repeat(bytes)}
            }}))
            .unwrap(),
        )
        .unwrap();
    }
    db
}

fn on_demand() -> Value {
    json!({"BillingMode": "PAY_PER_REQUEST"})
}

fn provisioned(read: u64, write: u64) -> Value {
    json!({
        "BillingMode": "PROVISIONED",
        "ProvisionedThroughput": {"ReadCapacityUnits": read, "WriteCapacityUnits": write}
    })
}

fn read(db: &Database, where_clause: &str, consistent: bool) -> ExecuteStatementResponse {
    db.execute_statement(ExecuteStatementRequest {
        statement: format!("SELECT * FROM \"Unkeyable\" WHERE {where_clause}"),
        consistent_read: Some(consistent),
        return_consumed_capacity: Some("TOTAL".into()),
        ..Default::default()
    })
    .unwrap()
}

/// The units a read reports, having returned no items and no token.
fn empty_read_units(db: &Database, where_clause: &str, consistent: bool) -> f64 {
    let page = read(db, where_clause, consistent);
    assert_eq!(page.items.unwrap(), Vec::new(), "{where_clause}");
    assert!(page.next_token.is_none(), "{where_clause}");
    page.consumed_capacity.unwrap().capacity_units
}

#[test]
fn an_unkeyable_partition_key_beside_closed_ranges_costs_a_read_of_the_whole_table() {
    let db = db(on_demand(), 3, 0);
    for literal in ["true", "1"] {
        for ranges in RANGES {
            let clause = format!("pk = {literal} AND {ranges}");
            assert_eq!(empty_read_units(&db, &clause, false), 2.0, "{clause}");
            assert_eq!(empty_read_units(&db, &clause, true), 4.0, "{clause}");
        }
    }
}

/// The figure is the least a read of the whole table costs, not a flat fee: a
/// table that holds more costs more. What each of a larger table's
/// partitions rounds to was not captured for this statement; here the whole
/// table's bytes are rounded once.
#[test]
fn a_larger_table_costs_more_than_the_least_a_whole_table_read_costs() {
    let db = db(on_demand(), 10, 4_000);
    let clause = format!("pk = true AND {}", RANGES[0]);
    let consistent = empty_read_units(&db, &clause, true);
    assert!(consistent > 4.0, "{consistent}");
    assert_eq!(empty_read_units(&db, &clause, false), consistent / 2.0);
}

/// Under a `Limit` the statement is paged as a scan is: each page reads that
/// many rows, finds nothing, and hands back a token until the table is done.
/// Not captured; it follows from the read being a scan.
#[test]
fn under_a_limit_the_read_is_paged_to_the_end_of_the_table_and_finds_nothing() {
    let db = db(on_demand(), 3, 0);
    let mut token = None;
    let mut pages = 0;
    loop {
        let page = db
            .execute_statement(ExecuteStatementRequest {
                statement: format!(
                    "SELECT * FROM \"Unkeyable\" WHERE pk = true AND {}",
                    RANGES[0]
                ),
                limit: Some(1),
                next_token: token,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(page.items.unwrap_or_default(), Vec::new());
        pages += 1;
        assert!(pages <= 4, "the walk did not end");
        token = page.next_token;
        if token.is_none() {
            break;
        }
    }
    assert!(pages >= 3, "{pages} pages for three rows");
}

/// A provisioned table is spread over `ceil(RCU / 3000 + WCU / 1000)`
/// partitions, each costing at least half a unit to read (captured for Scan
/// in eu-west-2 and us-east-1, 6 November 2026). This statement was not run
/// on a provisioned table; it is charged as the scan it is read as.
#[test]
fn a_provisioned_table_costs_at_least_half_a_unit_for_each_of_its_partitions() {
    for (read_units, write_units, eventual) in [
        (5, 5, 0.5),
        (1_500, 500, 0.5),
        (3_000, 1_000, 1.0),
        (4_500, 1_500, 1.5),
        (12_000, 4_000, 4.0),
    ] {
        let db = db(provisioned(read_units, write_units), 3, 0);
        let clause = format!("pk = true AND {}", RANGES[1]);
        assert_eq!(
            empty_read_units(&db, &clause, false),
            eventual,
            "{read_units}/{write_units}"
        );
        assert_eq!(
            empty_read_units(&db, &clause, true),
            eventual * 2.0,
            "{read_units}/{write_units}"
        );
    }
}

/// A provisioned global index is spread over as many partitions as its own
/// capacity gives, and a local index shares its table's (the split was
/// captured for Scan in eu-west-2 and us-east-1, 6 November 2026: a
/// 3000/3000 index on a 5/5 table has four partitions and its table one).
/// This statement was not run on an index; it is charged as the scan of the
/// index it is read as.
#[test]
fn an_index_costs_at_least_half_a_unit_for_each_of_its_own_partitions() {
    let db = db(
        json!({
            "BillingMode": "PROVISIONED",
            "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5},
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"},
                {"AttributeName": "payload", "AttributeType": "S"}
            ],
            "GlobalSecondaryIndexes": [{
                "IndexName": "wide",
                "KeySchema": [
                    {"AttributeName": "payload", "KeyType": "HASH"},
                    {"AttributeName": "sk", "KeyType": "RANGE"}
                ],
                "Projection": {"ProjectionType": "ALL"},
                "ProvisionedThroughput": {"ReadCapacityUnits": 3_000, "WriteCapacityUnits": 3_000}
            }],
            "LocalSecondaryIndexes": [{
                "IndexName": "local",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "payload", "KeyType": "RANGE"}
                ],
                "Projection": {"ProjectionType": "ALL"}
            }]
        }),
        3,
        1,
    );
    for (index, key, sort, eventual) in [
        ("wide", "payload", "sk", 2.0),
        ("local", "pk", "payload", 0.5),
    ] {
        let page = db
            .execute_statement(ExecuteStatementRequest {
                statement: format!(
                    "SELECT * FROM \"Unkeyable\".\"{index}\" WHERE {key} = true AND \
                     {sort} >= 'a' AND {sort} <= 'b'"
                ),
                return_consumed_capacity: Some("TOTAL".into()),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(page.items.unwrap(), Vec::new(), "{index}");
        assert_eq!(
            page.consumed_capacity.unwrap().capacity_units,
            eventual,
            "{index}"
        );
    }
}

/// A partition key that can be the key is still read by key and charged for
/// what it reads.
#[test]
fn a_partition_key_that_can_be_the_key_is_charged_as_it_was() {
    let db = db(on_demand(), 3, 0);
    let page = read(&db, "pk = 'k' AND sk >= 'row-1' AND sk <= 'row-2'", true);
    assert_eq!(page.items.unwrap().len(), 2);
    assert_eq!(page.consumed_capacity.unwrap().capacity_units, 1.0);
}
