//! A parallel Scan's `ExclusiveStartKey` belongs to the `Segment` it was
//! returned under.
//!
//! Resuming it under another segment of the same `TotalSegments` is refused
//! (captured with two segments on DynamoDB in eu-west-2, 2026-11-29). Dynoxide
//! ran the Scan and returned the other segment's items. The segments here are
//! the ones Dynoxide itself assigns: the keys it hands out resume under their
//! own segment and under no other.

#![cfg(feature = "http-server")]

use dynoxide::Database;
use serde_json::{Value, json};

const ITEMS: usize = 60;

fn request<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

/// Table `Tbl` keyed on `pk`, holding sixty items.
fn db() -> Database {
    let db = Database::memory().unwrap();
    db.create_table(request(json!({
        "TableName": "Tbl",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST"
    })))
    .unwrap();
    for i in 0..ITEMS {
        db.put_item(request(json!({
            "TableName": "Tbl", "Item": {"pk": {"S": format!("item-{i:03}")}}
        })))
        .unwrap();
    }
    db
}

fn wrong_segment(total: u32, segment: u32) -> String {
    format!(
        "The provided starting key is invalid: Invalid ExclusiveStartKey. Please use \
         ExclusiveStartKey with correct Segment. TotalSegments: {total} Segment: {segment}"
    )
}

fn scan(segment: u32, total: u32) -> Value {
    json!({"TableName": "Tbl", "Segment": segment, "TotalSegments": total})
}

fn with(mut body: Value, member: &str, value: Value) -> Value {
    body[member] = value;
    body
}

/// What a Scan through the typed API answers: its items and last key, or the
/// message it is refused with.
fn typed(db: &Database, body: Value) -> Result<(Value, Value), String> {
    match db.scan(request(body)) {
        Ok(response) => {
            let response = serde_json::to_value(response).unwrap();
            Ok((
                response["Items"].clone(),
                response["LastEvaluatedKey"].clone(),
            ))
        }
        Err(err) => {
            assert_eq!(
                err.error_type(),
                "com.amazon.coral.validate#ValidationException",
                "{err:?}"
            );
            Err(err.to_string())
        }
    }
}

#[test]
fn a_start_key_from_another_segment_is_refused() {
    let db = db();
    let mut refused = 0;
    for total in [2, 3, 4] {
        let mut seen = 0;
        for segment in 0..total {
            let (all, last) = typed(&db, scan(segment, total)).unwrap();
            assert!(last.is_null(), "segment {segment} of {total}");
            let all = all.as_array().unwrap().clone();
            seen += all.len();
            if all.is_empty() {
                continue;
            }
            let (first, key) = typed(&db, with(scan(segment, total), "Limit", json!(1))).unwrap();
            assert_eq!(first, json!([all[0]]));
            assert_eq!(key, all[0]);

            // The key resumes its own segment, and no other.
            let resume = |segment| with(scan(segment, total), "ExclusiveStartKey", key.clone());
            let (rest, last) = typed(&db, resume(segment)).unwrap();
            assert_eq!(rest, json!(all[1..]), "segment {segment} of {total}");
            assert!(last.is_null());
            for other in (0..total).filter(|other| *other != segment) {
                assert_eq!(
                    typed(&db, resume(other)),
                    Err(wrong_segment(total, other)),
                    "segment {segment}'s key under segment {other} of {total}"
                );
                refused += 1;
            }
        }
        assert_eq!(seen, ITEMS, "{total} segments");
    }
    // Sixty items leave no segment of two, three or four empty.
    assert_eq!(refused, 2 + 3 * 2 + 4 * 3);
}

#[test]
fn a_start_key_is_taken_by_the_one_segment_of_a_scan_with_a_single_segment() {
    let db = db();
    let (first, key) = typed(&db, with(scan(0, 1), "Limit", json!(1))).unwrap();
    assert_eq!(first.as_array().unwrap().len(), 1);
    let (rest, _) = typed(&db, with(scan(0, 1), "ExclusiveStartKey", key)).unwrap();
    assert_eq!(rest.as_array().unwrap().len(), ITEMS - 1);
}

/// Every item of `table`, read one item a page through each of `total`
/// segments, following each page's own last key.
fn paged_through_segments(db: &Database, table: &str, total: u32) -> Vec<Value> {
    let mut items = Vec::new();
    for segment in 0..total {
        let mut start: Option<Value> = None;
        loop {
            let mut body = json!({
                "TableName": table, "Segment": segment, "TotalSegments": total, "Limit": 1
            });
            if let Some(key) = start.take() {
                body["ExclusiveStartKey"] = key;
            }
            let (page, last) = typed(db, body)
                .unwrap_or_else(|message| panic!("segment {segment} of {total}: {message}"));
            items.extend(page.as_array().unwrap().iter().cloned());
            if last.is_null() {
                break;
            }
            start = Some(last);
        }
    }
    items
}

#[test]
fn a_number_or_binary_key_resumes_under_its_own_segment() {
    // The segment is worked out from the key's value, so a number resumes
    // however it was written when the item was stored.
    let db = Database::memory().unwrap();
    let numbers = [
        "1.50",
        "1e2",
        "250.0",
        "-0.5",
        "0",
        "7",
        "42",
        "3.14159",
        "1E-3",
        "99999999999999999999",
        "12",
        "13",
        "14",
        "15",
        "16",
        "17",
        "18",
        "19",
        "20",
        "21",
    ];
    let blobs = [
        "QUJD", "REVG", "R0hJ", "SktM", "TU5P", "UFFS", "U1RV", "VldY", "WVph", "YmNk", "ZWZn",
        "aGlq", "a2xt", "bm9w", "cXJz", "dHV2", "d3h5", "ejAx", "MjM0", "NTY3",
    ];
    for (table, key_type, keys) in [("Numbers", "N", numbers), ("Blobs", "B", blobs)] {
        db.create_table(request(json!({
            "TableName": table,
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": key_type}],
            "BillingMode": "PAY_PER_REQUEST"
        })))
        .unwrap();
        for key in keys {
            db.put_item(request(
                json!({"TableName": table, "Item": {"pk": {key_type: key}}}),
            ))
            .unwrap();
        }
        let (stored, _) = typed(&db, json!({"TableName": table})).unwrap();
        assert_eq!(stored.as_array().unwrap().len(), keys.len(), "{table}");
        for total in [2, 3, 7] {
            let items = paged_through_segments(&db, table, total);
            assert_eq!(items.len(), keys.len(), "{table} in {total} segments");
        }
    }
}

async fn start_server() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let db = db();
    tokio::spawn(async move {
        dynoxide::server::serve_on(listener, db).await;
    });
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    url
}

/// The status and body a Scan answers with.
async fn send(url: &str, body: &Value) -> (u16, Value) {
    let resp = reqwest::Client::new()
        .post(url)
        .header("x-amz-target", "DynamoDB_20120810.Scan")
        .header("content-type", "application/x-amz-json-1.0")
        .header(
            "authorization",
            "AWS4-HMAC-SHA256 Credential=fakekey/20260101/us-east-1/dynamodb/aws4_request, \
             SignedHeaders=host;x-amz-date;x-amz-target, Signature=fakesig",
        )
        .header("x-amz-date", "20260101T000000Z")
        .body(body.to_string())
        .send()
        .await
        .unwrap();
    let status = resp.status().as_u16();
    (status, resp.json().await.unwrap())
}

#[tokio::test]
async fn a_start_key_from_another_segment_is_refused_over_http() {
    let url = start_server().await;
    let (_, all) = send(&url, &scan(0, 2)).await;
    let all = all["Items"].as_array().unwrap().clone();
    assert!(all.len() > 1, "segment 0 of 2 holds {} items", all.len());
    let (_, page) = send(&url, &with(scan(0, 2), "Limit", json!(1))).await;
    let key = page["LastEvaluatedKey"].clone();
    assert_eq!(key, all[0]);

    let (status, body) = send(&url, &with(scan(1, 2), "ExclusiveStartKey", key.clone())).await;
    assert_eq!(status, 400, "{body}");
    assert_eq!(
        body["__type"],
        "com.amazon.coral.validate#ValidationException"
    );
    assert_eq!(body["message"], wrong_segment(2, 1));

    let (status, body) = send(&url, &with(scan(0, 2), "ExclusiveStartKey", key)).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["Items"], json!(all[1..]));
    assert!(body.get("LastEvaluatedKey").is_none());
}
