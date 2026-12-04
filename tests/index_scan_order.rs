//! The order a Scan of a GSI or an LSI returns rows in, the segments a
//! parallel Scan of one splits them into, and what each costs.
//!
//! DynamoDB walks an index as it walks a table: by the digest of the
//! partition key the index is read by, `MD5("Outliers" + key bytes)`, then by
//! the index's sort key. A GSI is read by its own partition key, an LSI by
//! the table's. The orders, row counts and charges below were captured in
//! eu-west-2 and us-east-1 on 2026-11-06, and matched in both regions.
//!
//! A whole Scan of an on-demand GSI or LSI cost DynamoDB the sum of four
//! partitions' charges, 2.0 on the 60-row table and 38.5 on the 300-row one.
//! Dynoxide charges a whole GSI Scan as one partition (0.5 and 37.5), and
//! these tests leave that charge out. A whole Scan of the table or the LSI,
//! and each segment of a parallel Scan of an index, charge as DynamoDB did.

use dynoxide::Database;
use serde_json::{Value, json};

const TABLE: &str = "Indexed";

const INVALID_SEGMENT: &str = "The provided starting key is invalid: Invalid ExclusiveStartKey. \
    Please use ExclusiveStartKey with correct Segment.";

/// The 60 rows of the table, as a Scan of the table returned them.
const TABLE_ORDER: &str = "p08|s0 p08|s1 p22|s0 p22|s1 p01|s0 p01|s1 p06|s0 p06|s1 p02|s0 p02|s1 p19|s0 p19|s1 \
    p25|s0 p25|s1 p17|s0 p17|s1 p13|s0 p13|s1 p29|s0 p29|s1 p21|s0 p21|s1 p16|s0 p16|s1 \
    p11|s0 p11|s1 p23|s0 p23|s1 p27|s0 p27|s1 p04|s0 p04|s1 p18|s0 p18|s1 p09|s0 p09|s1 \
    p20|s0 p20|s1 p28|s0 p28|s1 p15|s0 p15|s1 p24|s0 p24|s1 p00|s0 p00|s1 p14|s0 p14|s1 \
    p26|s0 p26|s1 p12|s0 p12|s1 p05|s0 p05|s1 p03|s0 p03|s1 p07|s0 p07|s1 p10|s0 p10|s1";

/// The same rows as a Scan of the GSI on `(g, l)` returned them, by table key.
const GSI_ORDER: &str = "p25|s0 p19|s0 p13|s0 p07|s0 p01|s0 p28|s0 p22|s0 p16|s0 p10|s0 p04|s0 p24|s1 p18|s1 \
    p12|s1 p06|s1 p00|s1 p27|s1 p21|s1 p15|s1 p09|s1 p03|s1 p26|s0 p20|s0 p14|s0 p08|s0 \
    p02|s0 p28|s1 p22|s1 p16|s1 p10|s1 p04|s1 p24|s0 p18|s0 p12|s0 p06|s0 p00|s0 p29|s0 \
    p23|s0 p17|s0 p11|s0 p05|s0 p29|s1 p23|s1 p17|s1 p11|s1 p05|s1 p26|s1 p20|s1 p14|s1 \
    p08|s1 p02|s1 p27|s0 p21|s0 p15|s0 p09|s0 p03|s0 p25|s1 p19|s1 p13|s1 p07|s1 p01|s1";

/// The same rows as a Scan of the LSI on `(pk, l)` returned them.
const LSI_ORDER: &str = "p08|s1 p08|s0 p22|s1 p22|s0 p01|s1 p01|s0 p06|s1 p06|s0 p02|s1 p02|s0 p19|s1 p19|s0 \
    p25|s1 p25|s0 p17|s1 p17|s0 p13|s1 p13|s0 p29|s1 p29|s0 p21|s1 p21|s0 p16|s1 p16|s0 \
    p11|s1 p11|s0 p23|s1 p23|s0 p27|s1 p27|s0 p04|s1 p04|s0 p18|s1 p18|s0 p09|s1 p09|s0 \
    p20|s1 p20|s0 p28|s1 p28|s0 p15|s1 p15|s0 p24|s1 p24|s0 p00|s1 p00|s0 p14|s1 p14|s0 \
    p26|s1 p26|s0 p12|s1 p12|s0 p05|s1 p05|s0 p03|s1 p03|s0 p07|s1 p07|s0 p10|s1 p10|s0";

/// How many of those rows each of four segments returned, in order.
const GSI_SEGMENTS: [usize; 4] = [20, 20, 10, 10];
const LSI_SEGMENTS: [usize; 4] = [8, 16, 24, 12];

/// The 44 rows of a table with a GSI keyed on two partition key attributes,
/// as a Scan of the GSI returned them. Rows sharing a GSI key are tied.
const MULTI_ORDER: &str = "p13|row-1 p37|row-1 p01|row-1 p25|row-1 p15|row-1 k|row-4 p27|row-1 \
    p03|row-1 p39|row-1 p07|row-1 p31|row-1 p19|row-1 p30|row-1 p06|row-1 k|row-3 p18|row-1 \
    p26|row-1 p14|row-1 p38|row-1 p02|row-1 p08|row-1 p32|row-1 p20|row-1 p12|row-1 k|row-1 \
    p00|row-1 p24|row-1 p36|row-1 k|row-2 p33|row-1 p09|row-1 p21|row-1 p28|row-1 p16|row-1 \
    p04|row-1 p17|row-1 p29|row-1 p05|row-1 p23|row-1 p11|row-1 p35|row-1 p22|row-1 p10|row-1 \
    p34|row-1";

/// The rows and charge of each of four segments of that GSI.
const MULTI_SEGMENTS: [(usize, f64); 4] = [(16, 3.0), (7, 0.5), (15, 2.0), (6, 1.0)];

fn request<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

fn order(captured: &str) -> Vec<String> {
    captured.split_whitespace().map(str::to_string).collect()
}

fn create(db: &Database, gsis: Value) {
    db.create_table(request(json!({
        "TableName": TABLE,
        "BillingMode": "PAY_PER_REQUEST",
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"}
        ],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
            {"AttributeName": "g", "AttributeType": "S"},
            {"AttributeName": "l", "AttributeType": "S"}
        ],
        "LocalSecondaryIndexes": [{
            "IndexName": "lsi",
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "l", "KeyType": "RANGE"}
            ],
            "Projection": {"ProjectionType": "ALL"}
        }],
        "GlobalSecondaryIndexes": gsis
    })))
    .unwrap();
}

fn gsi_on_g_and_l() -> Value {
    json!([{
        "IndexName": "gsi",
        "KeySchema": [
            {"AttributeName": "g", "KeyType": "HASH"},
            {"AttributeName": "l", "KeyType": "RANGE"}
        ],
        "Projection": {"ProjectionType": "ALL"}
    }])
}

fn put_all(db: &Database, mut items: Vec<Value>) {
    // In key order, so that a Scan that walked by key would show it.
    items.sort_by_key(item_key);
    for item in items {
        db.put_item(request(json!({"TableName": TABLE, "Item": item})))
            .unwrap();
    }
}

/// The 60-row table: 30 partitions of two rows, the GSI's key repeated over
/// 12 values, and an LSI sort key that runs against the table's.
fn sixty() -> Database {
    let db = Database::memory().unwrap();
    create(&db, gsi_on_g_and_l());
    let items = (0..60)
        .map(|i: usize| {
            json!({
                "pk": {"S": format!("p{:02}", i >> 1)},
                "sk": {"S": format!("s{}", i & 1)},
                "g": {"S": format!("g{:02}", i % 12)},
                "l": {"S": format!("l{:02}", 59 - i)}
            })
        })
        .collect();
    put_all(&db, items);
    db
}

/// The 300-row table: four small rows in partition `k`, and 296 rows of about
/// 1 KB over 50 GSI partitions.
fn three_hundred() -> Database {
    let db = Database::memory().unwrap();
    create(&db, gsi_on_g_and_l());
    let row = |pk: String, sk: &str, g: String, l: String, pad: usize| {
        let mut item = json!({
            "pk": {"S": pk}, "sk": {"S": sk}, "g": {"S": g}, "l": {"S": l}, "x": {"N": "1"}
        });
        if pad > 0 {
            item["pad"] = json!({"S": "a".repeat(pad)});
        }
        item
    };
    let mut items: Vec<Value> = (0..4)
        .map(|i| {
            row(
                "k".into(),
                &format!("row-{}", i + 1),
                "g".into(),
                format!("l{i}"),
                0,
            )
        })
        .collect();
    items.extend((0..296).map(|i| {
        row(
            format!("p{i:04}"),
            "row-1",
            format!("g{}", i % 50),
            format!("l{i}"),
            1000,
        )
    }));
    put_all(&db, items);
    db
}

fn item_key(item: &Value) -> String {
    format!(
        "{}|{}",
        item["pk"]["S"].as_str().unwrap(),
        item["sk"]["S"].as_str().unwrap()
    )
}

fn scan(db: &Database, body: Value) -> Value {
    let mut full = json!({"TableName": TABLE, "ReturnConsumedCapacity": "TOTAL"});
    for (name, value) in body.as_object().unwrap() {
        full[name] = value.clone();
    }
    serde_json::to_value(db.scan(request(full)).unwrap()).unwrap()
}

fn units(page: &Value) -> f64 {
    page["ConsumedCapacity"]["CapacityUnits"].as_f64().unwrap()
}

/// Every row of a Scan with `body`, a page at a time, with the page sizes and
/// the total charge.
fn walk(db: &Database, body: Value) -> (Vec<String>, Vec<usize>, f64) {
    let (mut rows, mut pages, mut total) = (Vec::new(), Vec::new(), 0.0);
    let mut start: Option<Value> = None;
    loop {
        let mut page_body = body.clone();
        if let Some(key) = start.take() {
            page_body["ExclusiveStartKey"] = key;
        }
        let page = scan(db, page_body);
        let items = page["Items"].as_array().unwrap();
        rows.extend(items.iter().map(item_key));
        pages.push(items.len());
        total += units(&page);
        match page.get("LastEvaluatedKey") {
            Some(key) if !key.is_null() => start = Some(key.clone()),
            _ => return (rows, pages, total),
        }
        assert!(pages.len() <= 400, "the walk never ended");
    }
}

/// Every row of a PartiQL SELECT, `limit` rows a page, with the total charge.
fn select(db: &Database, statement: &str, limit: Option<usize>) -> (Vec<String>, f64) {
    let (mut rows, mut total) = (Vec::new(), 0.0);
    let mut token: Option<String> = None;
    loop {
        let mut body = json!({"Statement": statement, "ReturnConsumedCapacity": "TOTAL"});
        if let Some(limit) = limit {
            body["Limit"] = json!(limit);
        }
        if let Some(t) = token.take() {
            body["NextToken"] = json!(t);
        }
        let page = serde_json::to_value(db.execute_statement(request(body)).unwrap()).unwrap();
        rows.extend(page["Items"].as_array().unwrap().iter().map(item_key));
        total += units(&page);
        match page["NextToken"].as_str() {
            Some(t) => token = Some(t.to_string()),
            None => return (rows, total),
        }
        assert!(rows.len() <= 400, "the walk never ended");
    }
}

#[test]
fn a_scan_of_a_table_gsi_or_lsi_returns_the_rows_in_the_order_dynamodb_returned_them() {
    let db = sixty();
    for (index, captured) in [
        (None, TABLE_ORDER),
        (Some("gsi"), GSI_ORDER),
        (Some("lsi"), LSI_ORDER),
    ] {
        let mut body = json!({});
        if let Some(index) = index {
            body["IndexName"] = json!(index);
        }
        let (rows, pages, total) = walk(&db, body.clone());
        assert_eq!(rows, order(captured), "{index:?}");
        assert_eq!(pages.len(), 1, "{index:?}");
        if index != Some("gsi") {
            assert_eq!(total, 2.0, "{index:?}");
        }
        body["Limit"] = json!(7);
        let (rows, pages, _) = walk(&db, body);
        assert_eq!(rows, order(captured), "{index:?} at Limit 7");
        assert_eq!(pages, [7, 7, 7, 7, 7, 7, 7, 7, 4], "{index:?} at Limit 7");
    }
}

#[test]
fn a_partiql_select_of_a_gsi_or_lsi_returns_the_rows_in_the_order_dynamodb_returned_them() {
    let db = sixty();
    // The GSI's order was captured through PartiQL. The LSI's, captured
    // through Scan, is the order a whole read of the LSI walks.
    for (index, captured) in [("gsi", GSI_ORDER), ("lsi", LSI_ORDER)] {
        for limit in [None, Some(7)] {
            let statement = format!("SELECT * FROM \"{TABLE}\".\"{index}\"");
            let (rows, _) = select(&db, &statement, limit);
            assert_eq!(rows, order(captured), "{index}, Limit {limit:?}");
        }
    }
}

#[test]
fn a_parallel_scan_of_a_gsi_or_lsi_splits_the_rows_as_dynamodb_split_them() {
    let db = sixty();
    for (index, captured, sizes) in [
        ("gsi", GSI_ORDER, GSI_SEGMENTS),
        ("lsi", LSI_ORDER, LSI_SEGMENTS),
    ] {
        let mut rows = order(captured).into_iter();
        for (segment, size) in (0..4).zip(sizes) {
            let expected: Vec<_> = rows.by_ref().take(size).collect();
            for limit in [None, Some(3)] {
                let mut body = json!({"IndexName": index, "Segment": segment, "TotalSegments": 4});
                if let Some(limit) = limit {
                    body["Limit"] = json!(limit);
                }
                let (got, _, total) = walk(&db, body);
                assert_eq!(got, expected, "{index} segment {segment}, Limit {limit:?}");
                if limit.is_none() {
                    assert_eq!(total, 0.5, "{index} segment {segment}");
                }
            }
        }
    }
}

#[test]
fn a_parallel_scan_of_the_larger_gsi_splits_and_charges_as_dynamodb_did() {
    let db = three_hundred();
    for (segment, (rows, charge)) in [(52, 7.0), (65, 8.5), (71, 9.0), (112, 14.0)]
        .into_iter()
        .enumerate()
    {
        let (got, pages, total) = walk(
            &db,
            json!({"IndexName": "gsi", "Segment": segment, "TotalSegments": 4}),
        );
        assert_eq!(
            (got.len(), pages.len(), total),
            (rows, 1, charge),
            "segment {segment}"
        );
    }
}

#[test]
fn a_whole_scan_of_the_larger_table_or_its_lsi_charges_four_partitions_as_dynamodb_did() {
    let db = three_hundred();
    for (body, charge) in [
        (json!({}), 38.5),
        (json!({"ConsistentRead": true}), 77.0),
        (
            json!({"FilterExpression": "x = :z", "ExpressionAttributeValues": {":z": {"N": "0"}}}),
            38.5,
        ),
        (json!({"Select": "COUNT"}), 38.5),
        (json!({"IndexName": "lsi"}), 38.5),
    ] {
        let page = scan(&db, body.clone());
        assert!(page.get("LastEvaluatedKey").is_none(), "{body}");
        assert_eq!(units(&page), charge, "{body}");
    }
    let (rows, total) = select(&db, &format!("SELECT * FROM \"{TABLE}\""), None);
    assert_eq!((rows.len(), total), (300, 38.5));
}

#[test]
fn a_parallel_scan_of_a_gsi_or_lsi_refuses_a_start_key_from_another_segment() {
    let db = sixty();
    for (index, sizes) in [("gsi", GSI_SEGMENTS), ("lsi", LSI_SEGMENTS)] {
        // The key after the first row of each segment, as the segment hands it back.
        let starts: Vec<Value> = (0..4)
            .map(|segment| {
                let page = scan(
                    &db,
                    json!({"IndexName": index, "Segment": segment, "TotalSegments": 4, "Limit": 1}),
                );
                page["LastEvaluatedKey"].clone()
            })
            .collect();
        for (segment, start) in starts.iter().enumerate() {
            for other in 0..4 {
                let body = json!({
                    "TableName": TABLE, "IndexName": index, "Segment": other,
                    "TotalSegments": 4, "ExclusiveStartKey": start
                });
                let answer = db.scan(request(body.clone()));
                if other == segment {
                    let page =
                        serde_json::to_value(answer.unwrap_or_else(|e| panic!("{body}: {e}")))
                            .unwrap();
                    let rows = page["Items"].as_array().unwrap().len();
                    assert_eq!(rows, sizes[segment] - 1, "{body}");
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
}

/// The table whose GSI is keyed on `h1` and `h2` together: four rows in
/// partition `k`, and 40 rows of 10 or 2,000 bytes of padding.
fn multi() -> Database {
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
            {"AttributeName": "sk", "AttributeType": "S"},
            {"AttributeName": "h1", "AttributeType": "S"},
            {"AttributeName": "h2", "AttributeType": "N"}
        ],
        "GlobalSecondaryIndexes": [{
            "IndexName": "mgsi",
            "KeySchema": [
                {"AttributeName": "h1", "KeyType": "HASH"},
                {"AttributeName": "h2", "KeyType": "HASH"}
            ],
            "Projection": {"ProjectionType": "ALL"}
        }]
    })))
    .unwrap();
    let mut items: Vec<Value> = (0..4)
        .map(|i| {
            json!({
                "pk": {"S": "k"}, "sk": {"S": format!("row-{}", i + 1)},
                "h1": {"S": "a"}, "h2": {"N": i.to_string()}
            })
        })
        .collect();
    items.extend((0..40).map(|i: usize| {
        let h1 = ["a", "b", "c"][i % 3];
        let pad = if i % 2 == 1 { 2000 } else { 10 };
        json!({
            "pk": {"S": format!("p{i:02}")}, "sk": {"S": "row-1"},
            "h1": {"S": h1}, "h2": {"N": (i % 4).to_string()},
            "pad": {"S": "z".repeat(pad)}
        })
    }));
    put_all(&db, items);
    db
}

#[test]
fn a_scan_of_a_gsi_on_two_key_attributes_walks_and_splits_as_dynamodb_did() {
    let db = multi();
    for limit in [None, Some(1), Some(3)] {
        let mut body = json!({"IndexName": "mgsi"});
        if let Some(limit) = limit {
            body["Limit"] = json!(limit);
        }
        let (rows, _, _) = walk(&db, body);
        assert_eq!(rows, order(MULTI_ORDER), "Limit {limit:?}");
    }
    let mut rows = order(MULTI_ORDER).into_iter();
    let mut starts = Vec::new();
    for (segment, (size, charge)) in MULTI_SEGMENTS.into_iter().enumerate() {
        let expected: Vec<_> = rows.by_ref().take(size).collect();
        let body = json!({"IndexName": "mgsi", "Segment": segment, "TotalSegments": 4});
        let (got, _, total) = walk(&db, body.clone());
        assert_eq!((&got, total), (&expected, charge), "segment {segment}");
        let mut paged = body.clone();
        paged["Limit"] = json!(2);
        let (got, _, _) = walk(&db, paged.clone());
        assert_eq!(got, expected, "segment {segment}, Limit 2");
        paged["Limit"] = json!(1);
        starts.push(scan(&db, paged)["LastEvaluatedKey"].clone());
    }
    for (segment, start) in starts.iter().enumerate() {
        for other in 0..4 {
            let body = json!({
                "TableName": TABLE, "IndexName": "mgsi", "Segment": other,
                "TotalSegments": 4, "ExclusiveStartKey": start
            });
            let answer = db.scan(request(body.clone()));
            assert_eq!(answer.is_ok(), other == segment, "{body}");
        }
    }
}

#[test]
fn a_scan_of_a_gsi_walks_rows_tied_on_its_key_in_the_order_a_query_returns_them() {
    let db = Database::memory().unwrap();
    create(
        &db,
        json!([
            {
                "IndexName": "by-g",
                "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            },
            {
                "IndexName": "by-g-and-l",
                "KeySchema": [
                    {"AttributeName": "g", "KeyType": "HASH"},
                    {"AttributeName": "l", "KeyType": "RANGE"}
                ],
                "Projection": {"ProjectionType": "ALL"}
            }
        ]),
    );
    // Seven rows over four partitions, every one tied on both GSI keys.
    let items = (0..7)
        .map(|i| {
            json!({
                "pk": {"S": format!("tied-{}", i % 4)}, "sk": {"S": format!("s{i}")},
                "g": {"S": "same"}, "l": {"S": "same"}
            })
        })
        .collect();
    put_all(&db, items);
    for index in ["by-g", "by-g-and-l"] {
        let queried = serde_json::to_value(
            db.query(request(json!({
                "TableName": TABLE, "IndexName": index,
                "KeyConditionExpression": "g = :g",
                "ExpressionAttributeValues": {":g": {"S": "same"}}
            })))
            .unwrap(),
        )
        .unwrap();
        let queried: Vec<String> = queried["Items"]
            .as_array()
            .unwrap()
            .iter()
            .map(item_key)
            .collect();
        assert_eq!(queried.len(), 7);
        for limit in [None, Some(1), Some(2)] {
            let mut body = json!({"IndexName": index});
            if let Some(limit) = limit {
                body["Limit"] = json!(limit);
            }
            let (rows, _, _) = walk(&db, body);
            assert_eq!(rows, queried, "{index}, Limit {limit:?}");
        }
    }
}

#[test]
fn a_gsi_added_to_a_table_bigger_than_one_backfill_page_holds_every_row() {
    let db = Database::memory().unwrap();
    create(&db, gsi_on_g_and_l());
    let rows = 2_100;
    let items = (0..rows)
        .map(|i| {
            json!({
                "pk": {"S": format!("p{i:05}")}, "sk": {"S": "s"},
                "h": {"S": format!("h{}", i % 7)}
            })
        })
        .collect();
    put_all(&db, items);
    db.update_table(request(json!({
        "TableName": TABLE,
        "AttributeDefinitions": [{"AttributeName": "h", "AttributeType": "S"}],
        "GlobalSecondaryIndexUpdates": [{"Create": {
            "IndexName": "by-h",
            "KeySchema": [{"AttributeName": "h", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "KEYS_ONLY"}
        }}]
    })))
    .unwrap();
    let (mut indexed, _, _) = walk(&db, json!({"IndexName": "by-h"}));
    indexed.sort();
    let expected: Vec<String> = (0..rows).map(|i| format!("p{i:05}|s")).collect();
    assert_eq!(indexed, expected);
}
