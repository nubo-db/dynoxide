//! The order a Scan returns rows in, and the segments a parallel Scan splits
//! them into.
//!
//! DynamoDB walks a table in the order of the digest of each item's partition
//! key, `MD5("Outliers" + key bytes)`, then by sort key, and a parallel
//! Scan's segment `s` of `N` holds the digests from `s * floor(H / N)` to the
//! next segment's start, with `H = 2^128 - 1`. The rows below were captured
//! in eu-west-2 and us-east-1 on 2026-11-06. Dynoxide used to walk a table in
//! key order, and split a parallel Scan by the first three hex digits of a
//! shorter digest.

use dynoxide::Database;
use serde_json::{Value, json};

const TABLE: &str = "Ordered";

/// The 46 rows of an on-demand table as a Scan returned them, partition key
/// and sort key.
const SCANNED: &str = "p37|row-1 big|row-1 big|row-2 big|row-3 p08|row-1 p22|row-1 p01|row-1 \
    p06|row-1 p38|row-1 p02|row-1 p19|row-1 p25|row-1 p35|row-1 p17|row-1 p13|row-1 p29|row-1 \
    p21|row-1 p30|row-1 p32|row-1 p16|row-1 p11|row-1 p36|row-1 p23|row-1 p27|row-1 p04|row-1 \
    p18|row-1 p09|row-1 p20|row-1 p34|row-1 p28|row-1 p15|row-1 p24|row-1 p00|row-1 p14|row-1 \
    p26|row-1 p31|row-1 p12|row-1 p33|row-1 p05|row-1 k|row-1 k|row-2 k|row-3 k|row-4 p03|row-1 \
    p07|row-1 p10|row-1";

/// How many of those rows each of four segments returned, in order.
const SEGMENT_SIZES: [usize; 4] = [9, 11, 14, 12];

const INVALID_SEGMENT: &str = "The provided starting key is invalid: Invalid ExclusiveStartKey. \
    Please use ExclusiveStartKey with correct Segment.";

fn request<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

fn captured() -> Vec<(String, String)> {
    SCANNED
        .split_whitespace()
        .map(|key| {
            let (pk, sk) = key.split_once('|').unwrap();
            (pk.to_string(), sk.to_string())
        })
        .collect()
}

/// The table, with the captured rows written in key order, so that a Scan
/// that walked by key would show it.
fn table() -> Database {
    let db = Database::memory().unwrap();
    db.create_table(request(json!({
        "TableName": TABLE,
        "BillingMode": "PAY_PER_REQUEST",
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"}
        ],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"}
        ]
    })))
    .unwrap();
    let mut rows = captured();
    rows.sort();
    for (pk, sk) in rows {
        db.put_item(request(json!({
            "TableName": TABLE,
            "Item": {"pk": {"S": pk}, "sk": {"S": sk}}
        })))
        .unwrap();
    }
    db
}

fn scan(db: &Database, body: Value) -> Value {
    let mut full = json!({"TableName": TABLE});
    for (name, value) in body.as_object().unwrap() {
        full[name] = value.clone();
    }
    serde_json::to_value(db.scan(request(full)).unwrap()).unwrap()
}

fn keys(page: &Value) -> Vec<(String, String)> {
    page["Items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| {
            (
                item["pk"]["S"].as_str().unwrap().to_string(),
                item["sk"]["S"].as_str().unwrap().to_string(),
            )
        })
        .collect()
}

/// Every row of a Scan with `body`, a page at a time.
fn walk(db: &Database, body: Value) -> Vec<(String, String)> {
    let mut rows = Vec::new();
    let mut start: Option<Value> = None;
    loop {
        let mut page_body = body.clone();
        if let Some(key) = start.take() {
            page_body["ExclusiveStartKey"] = key;
        }
        let page = scan(db, page_body);
        rows.extend(keys(&page));
        match page.get("LastEvaluatedKey") {
            Some(key) if !key.is_null() => start = Some(key.clone()),
            _ => return rows,
        }
        assert!(rows.len() <= 100, "the walk never ended");
    }
}

#[test]
fn a_scan_returns_the_rows_in_the_order_dynamodb_returned_them() {
    let db = table();
    assert_eq!(keys(&scan(&db, json!({}))), captured());
    for limit in [1, 5] {
        assert_eq!(
            walk(&db, json!({"Limit": limit})),
            captured(),
            "Limit {limit}"
        );
    }
}

#[test]
fn a_parallel_scan_splits_the_rows_as_dynamodb_split_them() {
    let db = table();
    let mut rows = captured().into_iter();
    for (segment, size) in (0..4).zip(SEGMENT_SIZES) {
        let expected: Vec<_> = rows.by_ref().take(size).collect();
        for limit in [None, Some(2)] {
            let mut body = json!({"Segment": segment, "TotalSegments": 4});
            if let Some(limit) = limit {
                body["Limit"] = json!(limit);
            }
            assert_eq!(
                walk(&db, body),
                expected,
                "segment {segment}, Limit {limit:?}"
            );
        }
    }
}

#[test]
fn a_scan_resumes_in_place_after_the_item_behind_its_start_key_is_deleted() {
    let db = table();
    let rows = captured();
    for body in [
        json!({"Limit": 10}),
        json!({"Limit": 3, "Segment": 2, "TotalSegments": 4}),
    ] {
        let first = scan(&db, body.clone());
        let start = first["LastEvaluatedKey"].clone();
        db.delete_item(request(json!({"TableName": TABLE, "Key": start.clone()})))
            .unwrap();
        let mut resumed = body.clone();
        resumed["ExclusiveStartKey"] = start.clone();
        let next = keys(&scan(&db, resumed));
        let after = rows
            .iter()
            .position(|(pk, sk)| json!({"pk": {"S": pk}, "sk": {"S": sk}}) == start)
            .unwrap();
        assert_eq!(next.first(), rows.get(after + 1), "{body}");
        db.put_item(request(json!({"TableName": TABLE, "Item": start})))
            .unwrap();
    }
}

#[test]
fn a_parallel_scan_refuses_a_start_key_from_another_segment() {
    let db = table();
    let rows = captured();
    let mut first_of = Vec::new();
    let mut at = 0;
    for size in SEGMENT_SIZES {
        first_of.push(rows[at].clone());
        at += size;
    }
    for (segment, (pk, sk)) in first_of.iter().enumerate() {
        let start = json!({"pk": {"S": pk}, "sk": {"S": sk}});
        for other in 0..4 {
            let body = json!({
                "TableName": TABLE, "Segment": other, "TotalSegments": 4,
                "ExclusiveStartKey": start
            });
            let answer = db.scan(request(body.clone()));
            if other == segment {
                assert!(answer.is_ok(), "{body}");
            } else {
                let err = answer.expect_err(&body.to_string());
                assert_eq!(
                    err.to_string(),
                    format!("{INVALID_SEGMENT} TotalSegments: 4 Segment: {other}"),
                    "{body}"
                );
            }
        }
    }
}
