//! PartiQL SELECTs that pin the partition key and are still charged as a scan
//! of the whole table, because that is how DynamoDB answers them.
//!
//! Two shapes are captured, in eu-west-2 and us-east-1 on 5, 6 and 13 November
//! 2026, each beside an equality on the partition key:
//!
//! - a sort-key range written as two comparisons, or an OR of two or three of
//!   them, whether the partition key value has rows in the range, has none,
//!   doesn't exist, or can't be the key at all (`true` or `1` on a string key);
//! - two or nine pairs that each OR a sort-key equality with a condition on
//!   another attribute.
//!
//! Each costs what Scan and `SELECT * FROM T` cost DynamoDB on the same table,
//! and that figure rounds each of the table's partitions up to 4 KB by itself.
//! The rows returned are the ones the clause matches. Each test says which of
//! its rows were captured and which extend a captured one.

use dynoxide::Database;
use dynoxide::actions::execute_statement::{ExecuteStatementRequest, ExecuteStatementResponse};
use serde_json::{Value, json};

const TABLE: &str = "Charged";

const RANGES: [&str; 3] = [
    "(sk >= 'a' AND sk <= 'b')",
    "((sk >= 'a' AND sk <= 'b') OR (sk >= 'c' AND sk <= 'd'))",
    "((sk >= 'a' AND sk <= 'b') OR (sk >= 'c' AND sk <= 'd') OR (sk >= 'e' AND sk <= 'f'))",
];

/// `count` pairs, each a sort-key equality ORed with a condition on `x`.
fn pairs(count: usize) -> String {
    (0..count)
        .map(|n| format!("(sk = 's{n}' OR x = {n})"))
        .collect::<Vec<_>>()
        .join(" AND ")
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

/// A table keyed on string `pk` and `sk`, with `extra` merged into its
/// definition, holding `items`.
fn table(extra: Value, items: Vec<Value>) -> Database {
    let mut definition = json!({
        "TableName": TABLE,
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"}
        ],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"}
        ]
    });
    for (name, value) in extra.as_object().unwrap() {
        definition[name] = value.clone();
    }
    let db = Database::memory().unwrap();
    db.create_table(serde_json::from_value(definition).unwrap())
        .unwrap();
    for item in items {
        db.put_item(serde_json::from_value(json!({"TableName": TABLE, "Item": item})).unwrap())
            .unwrap();
    }
    db
}

/// The three tables of the 13 November capture, each with the partition key
/// its pairs were run beside and what a whole read of it cost DynamoDB,
/// eventually consistent.
fn captured_tables() -> Vec<(&'static str, Database, &'static str, f64)> {
    let three = (1..=3)
        .map(|n| json!({"pk": {"S": "k"}, "sk": {"S": format!("row-{n}")}}))
        .collect();
    let six = (1..=6)
        .map(|n| {
            json!({
                "pk": {"S": if n <= 3 { "k" } else { "j" }},
                "sk": {"S": format!("row-{n}")},
                "x": {"N": n.to_string()}
            })
        })
        .collect();
    let hundred = (0..100)
        .map(|i| {
            json!({
                "pk": {"S": format!("p{}", i % 10)},
                "sk": {"S": format!("row-{i:03}")},
                "d": {"S": "x".repeat(1000)}
            })
        })
        .collect();
    vec![
        ("on demand, 3 rows", table(on_demand(), three), "k", 2.0),
        (
            "provisioned 5/5, 6 rows",
            table(provisioned(5, 5), six),
            "k",
            0.5,
        ),
        (
            "on demand, 100 rows of 1 KB",
            table(on_demand(), hundred),
            "p0",
            13.5,
        ),
    ]
}

/// Four small rows under `k`, as the 5 and 6 November captures had them, with
/// `others` more rows each under a partition key of its own, padded by `pad`
/// bytes.
fn scaled(others: usize, pad: usize) -> Database {
    let mut items: Vec<Value> = (1..=4)
        .map(|n| json!({"pk": {"S": "k"}, "sk": {"S": format!("row-{n}")}, "x": {"N": n.to_string()}}))
        .collect();
    for i in 0..others {
        let mut item = json!({
            "pk": {"S": format!("p{i:04}")}, "sk": {"S": "row-1"}, "x": {"N": i.to_string()}
        });
        if pad > 0 {
            item["pad"] = json!({"S": "a".repeat(pad)});
        }
        items.push(item);
    }
    table(on_demand(), items)
}

fn select(
    db: &Database,
    source: &str,
    where_clause: &str,
    consistent: bool,
    limit: Option<usize>,
) -> ExecuteStatementResponse {
    db.execute_statement(ExecuteStatementRequest {
        statement: format!("SELECT * FROM {source} WHERE {where_clause}"),
        consistent_read: Some(consistent),
        return_consumed_capacity: Some("TOTAL".into()),
        limit,
        ..Default::default()
    })
    .unwrap_or_else(|e| panic!("{where_clause}: {e}"))
}

/// How many items a read returned and what it was charged, eventually
/// consistent and then under ConsistentRead. Neither read may hand back a
/// token.
fn read(db: &Database, where_clause: &str) -> (usize, f64, f64) {
    let quoted = format!("\"{TABLE}\"");
    let eventual = select(db, &quoted, where_clause, false, None);
    let consistent = select(db, &quoted, where_clause, true, None);
    assert!(eventual.next_token.is_none(), "{where_clause}");
    assert!(consistent.next_token.is_none(), "{where_clause}");
    let items = eventual.items.unwrap().len();
    assert_eq!(consistent.items.unwrap().len(), items, "{where_clause}");
    (
        items,
        eventual.consumed_capacity.unwrap().capacity_units,
        consistent.consumed_capacity.unwrap().capacity_units,
    )
}

/// Captured on all three tables, 13 November 2026: `true` and `1` beside one,
/// two and three ranges cost the whole read and return nothing.
#[test]
fn a_partition_key_value_that_cannot_be_the_key_beside_ranges_costs_the_whole_table() {
    for (name, db, _, whole) in captured_tables() {
        for literal in ["true", "1"] {
            for ranges in RANGES {
                let clause = format!("pk = {literal} AND {ranges}");
                assert_eq!(
                    read(&db, &clause),
                    (0, whole, whole * 2.0),
                    "{name}: {clause}"
                );
            }
        }
    }
}

/// Captured on all three tables, 13 November 2026, and on a fourth on 5
/// November: two and nine pairs beside a partition key that has rows cost the
/// whole read and return nothing.
#[test]
fn pairs_of_a_sort_key_equality_or_a_filter_cost_the_whole_table() {
    for (name, db, key, whole) in captured_tables() {
        for count in [2, 9] {
            let clause = format!("pk = '{key}' AND {}", pairs(count));
            assert_eq!(
                read(&db, &clause),
                (0, whole, whole * 2.0),
                "{name}: {count} pairs"
            );
        }
    }
}

/// Captured 5 November 2026 on a table of four small rows: the range costs
/// the whole read whether the partition has rows in it, has none or doesn't
/// exist, and returns the rows in it. `BETWEEN`, and one bound beside a
/// filter, are read by key.
#[test]
fn a_two_comparison_range_beside_a_usable_partition_key_costs_the_whole_table() {
    let db = scaled(0, 0);
    const CASES: &[(&str, usize, f64)] = &[
        ("pk = 'k' AND sk >= 'row-1' AND sk <= 'row-2'", 2, 2.0),
        ("pk = 'k' AND sk >= 'zz' AND sk <= 'zzz'", 0, 2.0),
        ("pk = 'nope' AND sk >= 'a' AND sk <= 'b'", 0, 2.0),
        (
            "pk = 'k' AND ((sk >= 'a' AND sk <= 'b') OR (sk >= 'c' AND sk <= 'd'))",
            0,
            2.0,
        ),
        ("pk = 'k' AND sk >= 'row-1' AND x = 1", 1, 0.5),
        ("pk = 'k' AND sk BETWEEN 'row-1' AND 'row-2'", 2, 0.5),
        ("pk = 'k'", 4, 0.5),
    ];
    for (clause, items, eventual) in CASES {
        assert_eq!(
            read(&db, clause),
            (*items, *eventual, eventual * 2.0),
            "{clause}"
        );
    }
}

/// Captured 6 November 2026: on a table of 1,000 rows, 996 of them about
/// 1 KB, the range costs 125.5 and 251, where one rounding of the whole table
/// would give 124.5 and 249. A table of 100 small rows costs what four do.
#[test]
fn the_whole_table_charge_rounds_each_partition_up_by_itself() {
    let range = "pk = 'k' AND sk >= 'row-1' AND sk <= 'row-2'";
    assert_eq!(read(&scaled(96, 0), range), (2, 2.0, 4.0));
    let large = scaled(996, 1000);
    assert_eq!(read(&large, range), (2, 125.5, 251.0));
    assert_eq!(
        read(&large, "pk = 'k' AND sk BETWEEN 'row-1' AND 'row-2'"),
        (2, 0.5, 1.0)
    );
}

/// A SELECT with no key condition is a scan of the whole table and is charged
/// as one, 13.5 and 27 on the 100-row table of the 13 November 2026 capture,
/// as DynamoDB charged it. Scan is still charged on the rows it read, rounded
/// once: 12.5 and 25, where DynamoDB charged it 13.5 and 27 too.
#[test]
fn scan_is_charged_as_it_was_and_a_select_with_no_key_condition_as_a_whole_table() {
    let (_, db, _, _) = captured_tables().pop().unwrap();
    let quoted = format!("\"{TABLE}\"");
    for (consistent, units, selected_units) in [(false, 12.5, 13.5), (true, 25.0, 27.0)] {
        let scanned = db
            .scan(
                serde_json::from_value(json!({
                    "TableName": TABLE,
                    "ConsistentRead": consistent,
                    "ReturnConsumedCapacity": "TOTAL"
                }))
                .unwrap(),
            )
            .unwrap();
        assert_eq!(scanned.count, 100);
        assert_eq!(scanned.consumed_capacity.unwrap().capacity_units, units);

        let selected = db
            .execute_statement(ExecuteStatementRequest {
                statement: format!("SELECT * FROM {quoted}"),
                consistent_read: Some(consistent),
                return_consumed_capacity: Some("TOTAL".into()),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(selected.items.unwrap().len(), 100);
        assert_eq!(
            selected.consumed_capacity.unwrap().capacity_units,
            selected_units
        );
    }
}

/// Not captured: every statement here extends a captured one, and is charged
/// as it is. A strict bound, four ranges, three pairs, a condition on another
/// attribute beside one range, and pairs beside a partition key value that
/// can't be the key.
#[test]
fn shapes_that_extend_a_captured_one_cost_the_whole_table_too() {
    let db = scaled(0, 0);
    let four_ranges = "(sk >= 'a' AND sk <= 'b') OR (sk >= 'c' AND sk <= 'd') OR \
                       (sk >= 'e' AND sk <= 'f') OR (sk >= 'g' AND sk <= 'h')";
    let cases = [
        ("pk = 'k' AND sk > 'row-1' AND sk < 'row-4'".to_string(), 2),
        (format!("pk = 'k' AND ({four_ranges})"), 0),
        (format!("pk = 'k' AND {}", pairs(3)), 0),
        (
            "pk = 'k' AND sk >= 'row-1' AND sk <= 'row-3' AND x = 2".to_string(),
            1,
        ),
        (
            "pk = true AND sk >= 'a' AND sk <= 'b' AND x = 1".to_string(),
            0,
        ),
        (format!("pk = true AND {}", pairs(2)), 0),
    ];
    for (clause, items) in cases {
        assert_eq!(read(&db, &clause), (items, 2.0, 4.0), "{clause}");
    }
}

/// Not captured: with a partition key value that can't be the key, a clause
/// that is not one of the captured shapes is charged as it was before, half a
/// unit for a read that finds nothing.
#[test]
fn other_clauses_beside_an_unusable_partition_key_are_charged_as_they_were() {
    let db = scaled(0, 0);
    for clause in [
        "pk = true AND sk = 'a' AND sk = 'b'",
        "pk = true AND sk > 'a' AND sk > 'b'",
        "pk = true AND sk BETWEEN 'a' AND 'b' AND sk >= 'a'",
        "pk IN [true] AND sk >= 'a' AND sk <= 'b'",
    ] {
        assert_eq!(read(&db, clause), (0, 0.5, 1.0), "{clause}");
    }
}

/// Captured eu-west-2 and us-west-2, 30 November 2026, on a table of three
/// small rows: under a `Limit` an unusable partition key beside a closed range
/// pages as a SELECT of the whole table does, every page empty. The first page
/// costs the whole table and each later page what it read.
#[test]
fn under_a_limit_an_unusable_partition_key_pages_as_the_whole_table() {
    let three = (1..=3)
        .map(|n| json!({"pk": {"S": "k"}, "sk": {"S": format!("row-{n}")}}))
        .collect();
    let db = table(on_demand(), three);
    let quoted = format!("\"{TABLE}\"");
    for literal in ["true", "1"] {
        let clause = format!("pk = {literal} AND {}", RANGES[0]);
        for (limit, expected) in [
            (1, vec![(true, 2.0), (true, 0.5), (true, 0.5), (false, 0.5)]),
            (2, vec![(true, 2.0), (false, 0.5)]),
            (3, vec![(true, 2.0), (false, 0.5)]),
            (4, vec![(false, 2.0)]),
        ] {
            let mut pages = Vec::new();
            let mut token = None;
            for _ in 0..8 {
                let page = db
                    .execute_statement(ExecuteStatementRequest {
                        statement: format!("SELECT * FROM {quoted} WHERE {clause}"),
                        return_consumed_capacity: Some("TOTAL".into()),
                        limit: Some(limit),
                        next_token: token.take(),
                        ..Default::default()
                    })
                    .unwrap();
                assert_eq!(page.items.unwrap(), Vec::new(), "{clause}");
                token = page.next_token;
                pages.push((
                    token.is_some(),
                    page.consumed_capacity.unwrap().capacity_units,
                ));
                if token.is_none() {
                    break;
                }
            }
            assert_eq!(pages, expected, "{clause} under Limit {limit}");
        }
    }
}

/// Not captured: a list or map as the partition key. A statement with one as
/// a parameter is never resumed, so it is read in one page, charged as the
/// whole table, with no `NextToken`, as it was before.
#[test]
fn under_a_limit_a_list_or_map_partition_key_is_read_in_one_page() {
    let three = (1..=3)
        .map(|n| json!({"pk": {"S": "k"}, "sk": {"S": format!("row-{n}")}}))
        .collect();
    let db = table(on_demand(), three);
    let quoted = format!("\"{TABLE}\"");
    for parameter in [json!({"L": [{"S": "k"}]}), json!({"M": {"a": {"S": "k"}}})] {
        let page = db
            .execute_statement(ExecuteStatementRequest {
                statement: format!("SELECT * FROM {quoted} WHERE pk = ? AND {}", RANGES[0]),
                parameters: Some(vec![serde_json::from_value(parameter.clone()).unwrap()]),
                return_consumed_capacity: Some("TOTAL".into()),
                limit: Some(1),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(page.items.unwrap(), Vec::new(), "{parameter}");
        assert_eq!(page.next_token, None, "{parameter}");
        assert_eq!(
            page.consumed_capacity.unwrap().capacity_units,
            2.0,
            "{parameter}"
        );
    }
}

/// Not captured: a page of a walk that takes more than one is charged on
/// what it read, as it was before.
#[test]
fn a_page_of_a_longer_walk_is_charged_on_what_it_read() {
    let db = scaled(0, 0);
    let quoted = format!("\"{TABLE}\"");
    let clause = "pk = 'k' AND sk >= 'row-1' AND sk <= 'row-4'";
    let page = select(&db, &quoted, clause, false, Some(1));
    assert_eq!(page.items.unwrap().len(), 1);
    assert!(page.next_token.is_some());
    assert_eq!(page.consumed_capacity.unwrap().capacity_units, 0.5);
}

/// The partition formula `ceil(RCU / 3000 + WCU / 1000)` was captured for
/// Scan on 6 November 2026, with these five capacities among them. The
/// statement itself was run on a provisioned table at 5/5 only, so the other
/// four rows apply that formula and are not captured. All three rows sit in
/// one partition, and each empty one costs half a unit.
#[test]
fn a_provisioned_table_costs_half_a_unit_for_each_empty_partition() {
    for (read_units, write_units, eventual) in [
        (5, 5, 0.5),
        (1_500, 500, 0.5),
        (3_000, 1_000, 1.0),
        (4_500, 1_500, 1.5),
        (12_000, 4_000, 4.0),
    ] {
        let rows = (1..=3)
            .map(|n| json!({"pk": {"S": "k"}, "sk": {"S": format!("row-{n}")}}))
            .collect();
        let db = table(provisioned(read_units, write_units), rows);
        let clause = format!("pk = true AND {}", RANGES[1]);
        assert_eq!(
            read(&db, &clause),
            (0, eventual, eventual * 2.0),
            "{read_units}/{write_units}"
        );
    }
}

/// Not captured for this statement: a provisioned global index is spread
/// over as many partitions as its own capacity gives, and a local index
/// shares its table's (the split was captured for Scan on 6 November 2026: a
/// 3000/3000 index on a 5/5 table has four partitions and its table one).
#[test]
fn an_index_is_charged_by_its_own_partitions() {
    let rows = (1..=3)
        .map(|n| json!({"pk": {"S": "k"}, "sk": {"S": format!("row-{n}")}, "g": {"S": "x"}}))
        .collect();
    let db = table(
        json!({
            "BillingMode": "PROVISIONED",
            "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5},
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"},
                {"AttributeName": "g", "AttributeType": "S"}
            ],
            "GlobalSecondaryIndexes": [{
                "IndexName": "wide",
                "KeySchema": [
                    {"AttributeName": "g", "KeyType": "HASH"},
                    {"AttributeName": "sk", "KeyType": "RANGE"}
                ],
                "Projection": {"ProjectionType": "ALL"},
                "ProvisionedThroughput": {"ReadCapacityUnits": 3_000, "WriteCapacityUnits": 3_000}
            }],
            "LocalSecondaryIndexes": [{
                "IndexName": "local",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "g", "KeyType": "RANGE"}
                ],
                "Projection": {"ProjectionType": "ALL"}
            }]
        }),
        rows,
    );
    for (index, key, sort, eventual) in [("wide", "g", "sk", 2.0), ("local", "pk", "g", 0.5)] {
        let source = format!("\"{TABLE}\".\"{index}\"");
        let clause = format!("{key} = true AND {sort} >= 'a' AND {sort} <= 'b'");
        let page = select(&db, &source, &clause, false, None);
        assert_eq!(page.items.unwrap(), Vec::new(), "{index}");
        assert_eq!(
            page.consumed_capacity.unwrap().capacity_units,
            eventual,
            "{index}"
        );
    }
}

/// Not captured: a clause whose key conditions are too many to flatten is
/// never charged less than the same clause one pair narrower, which can be.
#[test]
fn a_clause_too_wide_to_flatten_costs_no_less_than_one_a_pair_narrower() {
    let db = scaled(0, 0);
    let families: [&dyn Fn(usize) -> String; 3] = [
        &|n| format!("(sk = 'row-2' OR sk = 'q{n}')"),
        &|_| "(sk < 'row-2' OR sk > 'row-2')".to_string(),
        &|n| format!("(sk <> 'q{n}' OR x = 1)"),
    ];
    for family in families {
        let clause = |count: usize| {
            let pairs: Vec<String> = (0..count).map(family).collect();
            format!("pk = 'k' AND {}", pairs.join(" AND "))
        };
        let (narrow_items, narrow, _) = read(&db, &clause(8));
        let (wide_items, wide, _) = read(&db, &clause(9));
        assert_eq!(wide_items, narrow_items, "{}", clause(2));
        assert!(wide >= narrow, "{}: {wide} under {narrow}", clause(2));
        assert_eq!(read(&db, &clause(10)).1, wide, "{}", clause(2));
    }
}
