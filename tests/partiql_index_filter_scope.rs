//! When a SELECT on an index may filter on an attribute the index does not
//! carry.
//!
//! The filter is refused when the index's partition key is pinned beside it,
//! joined to the rest of the clause by AND. With no key condition the read is a
//! scan of the index, where the attribute reads as absent and matches nothing.
//! A key equality inside each branch of an OR is not a key condition beside the
//! filter either: the statement runs, and the branch that filters on the
//! missing attribute matches nothing, though the table's item holds the value
//! the branch asks for. The branch is tested against the index's copy of the
//! row, where the attribute is absent.
//!
//! Run on DynamoDB in eu-west-2, 2026-11-29, on a local index that projects one
//! attribute and not another. The first three tests hold every statement that
//! was run; the last holds statements taken to follow from them, none of which
//! was.

use dynoxide::Database;
use dynoxide::actions::execute_statement::ExecuteStatementRequest;
use serde_json::json;

const REFUSED: &str = "One or more parameter values were invalid: Secondary index lsi1 does not \
                       project one or more filter attributes: [not_proj_attr]";

/// `Scoped`, keyed on `pk` and `sk`, with a local index `lsi1` on `lsk` that
/// carries `proj_attr` and not `not_proj_attr`. Four rows in partition `P`.
fn db() -> Database {
    let db = Database::memory().unwrap();
    db.create_table(
        serde_json::from_value(json!({
            "TableName": "Scoped",
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"}
            ],
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"},
                {"AttributeName": "lsk", "AttributeType": "N"}
            ],
            "LocalSecondaryIndexes": [{
                "IndexName": "lsi1",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "lsk", "KeyType": "RANGE"}
                ],
                "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": ["proj_attr"]}
            }],
            "BillingMode": "PAY_PER_REQUEST"
        }))
        .unwrap(),
    )
    .unwrap();
    for (sk, lsk, projected, not_projected) in [
        ("s1", "1", "other1", "np-1"),
        ("s2", "2", "other2", "np-2"),
        ("s3", "3", "match3", "np-3"),
        ("s4", "4", "other4", "np-4"),
    ] {
        db.put_item(
            serde_json::from_value(json!({"TableName": "Scoped", "Item": {
                "pk": {"S": "P"}, "sk": {"S": sk}, "lsk": {"N": lsk},
                "proj_attr": {"S": projected}, "not_proj_attr": {"S": not_projected}
            }}))
            .unwrap(),
        )
        .unwrap();
    }
    db
}

/// The sort keys of the rows a statement returned, in order, or its refusal.
fn read(db: &Database, where_clause: &str) -> Result<Vec<String>, String> {
    let response = db
        .execute_statement(ExecuteStatementRequest {
            statement: format!(r#"SELECT * FROM "Scoped"."lsi1" WHERE {where_clause}"#),
            ..Default::default()
        })
        .map_err(|e| e.to_string())?;
    let mut keys: Vec<String> = response
        .items
        .unwrap_or_default()
        .iter()
        .map(|item| match &item["sk"] {
            dynoxide::types::AttributeValue::S(sk) => sk.clone(),
            other => panic!("sk is not a string: {other:?}"),
        })
        .collect();
    keys.sort();
    Ok(keys)
}

#[test]
fn a_scan_of_the_index_reads_an_unprojected_attribute_as_absent() {
    let db = db();
    assert_eq!(read(&db, "proj_attr = 'match3'").unwrap(), ["s3"]);
    assert!(read(&db, "not_proj_attr = 'np-1'").unwrap().is_empty());
}

#[test]
fn a_key_equality_inside_each_or_branch_does_not_refuse_an_unprojected_filter() {
    let db = db();
    assert_eq!(
        read(
            &db,
            "(pk = 'P' AND lsk = 1 AND not_proj_attr = 'np-1') OR \
             (pk = 'P' AND lsk = 3 AND proj_attr = 'match3')"
        )
        .unwrap(),
        ["s3"]
    );
}

#[test]
fn a_key_condition_beside_an_unprojected_filter_refuses_it() {
    let db = db();
    assert_eq!(
        read(&db, "pk = 'P' AND lsk BETWEEN 1 AND 3").unwrap(),
        ["s1", "s2", "s3"]
    );
    assert_eq!(
        read(
            &db,
            "pk = 'P' AND lsk BETWEEN 1 AND 3 AND not_proj_attr = 'np-1'"
        )
        .unwrap_err(),
        REFUSED
    );
}

/// Not captured: each statement extends the captured one, with the index's
/// key pinned only inside the OR branches. The unprojected attribute is
/// absent from the index's copy of every row, so an equality on it matches
/// nothing and a test that an absent attribute passes matches the row.
#[test]
fn other_clauses_with_the_key_only_inside_the_branches_read_the_attribute_as_absent() {
    let db = db();
    let cases: [(&str, &[&str]); 7] = [
        // Both branches filter on what the index lacks.
        (
            "(pk = 'P' AND lsk = 1 AND not_proj_attr = 'np-1') OR \
             (pk = 'P' AND lsk = 3 AND not_proj_attr = 'np-3')",
            &[],
        ),
        // Three branches.
        (
            "(pk = 'P' AND lsk = 1 AND not_proj_attr = 'np-1') OR \
             (pk = 'P' AND lsk = 3 AND proj_attr = 'match3') OR \
             (pk = 'P' AND lsk = 4 AND proj_attr = 'other4')",
            &["s3", "s4"],
        ),
        // A range on the index's sort key inside a branch.
        (
            "(pk = 'P' AND lsk BETWEEN 1 AND 2 AND not_proj_attr = 'np-1') OR \
             (pk = 'P' AND lsk = 3 AND proj_attr = 'match3')",
            &["s3"],
        ),
        // An OR nested in a branch.
        (
            "(pk = 'P' AND lsk = 1 AND (not_proj_attr = 'np-1' OR proj_attr = 'other1')) OR \
             (pk = 'P' AND lsk = 3 AND proj_attr = 'match3')",
            &["s1", "s3"],
        ),
        // Tests an absent attribute passes.
        (
            "(pk = 'P' AND lsk = 1 AND attribute_not_exists(not_proj_attr)) OR \
             (pk = 'P' AND lsk = 3 AND proj_attr = 'match3')",
            &["s1", "s3"],
        ),
        (
            "(pk = 'P' AND lsk = 1 AND not_proj_attr IS MISSING) OR \
             (pk = 'P' AND lsk = 3 AND proj_attr = 'match3')",
            &["s1", "s3"],
        ),
        (
            "(pk = 'P' AND lsk = 1 AND not_proj_attr <> 'zzz') OR \
             (pk = 'P' AND lsk = 3 AND proj_attr = 'match3')",
            &["s1", "s3"],
        ),
    ];
    for (clause, expected) in cases {
        assert_eq!(read(&db, clause).unwrap(), expected, "{clause}");
    }
}
