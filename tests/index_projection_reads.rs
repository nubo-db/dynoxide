//! Reads of a secondary index that name an attribute the index does not hold.
//!
//! A global secondary index cannot serve such an attribute, so DynamoDB
//! refuses a Query or Scan that asks for one by name, and a Query that filters
//! on one. A Scan filtering on one is accepted and matches nothing. A local
//! secondary index shares its partition with the table, so a Query naming an
//! attribute it does not hold reads each item from the table, and each of
//! those reads is charged to the table rounded up to 4 KB on its own.
//!
//! The refusals were captured on DynamoDB in eu-west-2 on 2026-11-29, and the
//! capacity figures in eu-west-2 and us-west-2 on the same day. Dynoxide used
//! to answer every one of these requests from the index entry alone.

use dynoxide::Database;
use serde_json::{Value, json};

const NOT_PROJECTED: &str = "One or more parameter values were invalid: \
    Global secondary index by-gk does not project [dropped]";
const FILTER_NOT_PROJECTED: &str = "One or more parameter values were invalid: \
    Secondary index by-gk does not project one or more filter attributes: [dropped]";
const LOCAL_FILTER_NOT_PROJECTED: &str = "One or more parameter values were invalid: \
    Secondary index lsi-inc does not project one or more filter attributes: [dropped]";
const VALIDATION: &str = "com.amazon.coral.validate#ValidationException";

fn request<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

/// `base` with every member of `extra` set on it.
fn with(mut base: Value, extra: Value) -> Value {
    for (name, value) in extra.as_object().unwrap() {
        base[name] = value.clone();
    }
    base
}

fn query(db: &Database, body: Value) -> Value {
    serde_json::to_value(db.query(request(body)).unwrap()).unwrap()
}

fn scan(db: &Database, body: Value) -> Value {
    serde_json::to_value(db.scan(request(body)).unwrap()).unwrap()
}

/// The type and message a Query is refused with.
fn query_refusal(db: &Database, body: Value) -> (&'static str, String) {
    let err = db
        .query(request(body.clone()))
        .expect_err(&body.to_string());
    (err.error_type(), err.to_string())
}

/// The type and message a Scan is refused with.
fn scan_refusal(db: &Database, body: Value) -> (&'static str, String) {
    let err = db.scan(request(body.clone())).expect_err(&body.to_string());
    (err.error_type(), err.to_string())
}

// ---------------------------------------------------------------------------
// A global secondary index
// ---------------------------------------------------------------------------

const INCLUDING: &str = "including";

fn including_table() -> Value {
    json!({
        "TableName": INCLUDING, "BillingMode": "PAY_PER_REQUEST",
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "gk", "AttributeType": "S"}
        ],
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "GlobalSecondaryIndexes": [{
            "IndexName": "by-gk",
            "KeySchema": [{"AttributeName": "gk", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": ["kept"]}
        }]
    })
}

fn including_items() -> Vec<Value> {
    (1..=3)
        .map(|n| {
            json!({
                "pk": {"S": format!("item-{n}")}, "gk": {"S": "shared"},
                "kept": {"S": format!("kept-{n}")}, "dropped": {"S": format!("dropped-{n}")}
            })
        })
        .collect()
}

/// A table keyed on `pk` alone, with a global secondary index `by-gk` on `gk`
/// that holds `kept` and not `dropped`, and three items under one index key.
fn including() -> Database {
    let db = Database::memory().unwrap();
    db.create_table(request(including_table())).unwrap();
    for item in including_items() {
        db.put_item(request(json!({"TableName": INCLUDING, "Item": item})))
            .unwrap();
    }
    db
}

/// A Query of `by-gk` for the three items, with `extra` set on it.
fn of_index(extra: Value) -> Value {
    with(
        json!({
            "TableName": INCLUDING, "IndexName": "by-gk",
            "KeyConditionExpression": "gk = :gk",
            "ExpressionAttributeValues": {":gk": {"S": "shared"}}
        }),
        extra,
    )
}

/// The same Query through the legacy `KeyConditions`.
fn of_index_legacy(extra: Value) -> Value {
    with(
        json!({
            "TableName": INCLUDING, "IndexName": "by-gk",
            "KeyConditions": {"gk": {
                "ComparisonOperator": "EQ", "AttributeValueList": [{"S": "shared"}]
            }}
        }),
        extra,
    )
}

/// A Scan of `by-gk`, with `extra` set on it.
fn scan_of_index(extra: Value) -> Value {
    with(json!({"TableName": INCLUDING, "IndexName": "by-gk"}), extra)
}

/// Query projections that name `dropped`, which `by-gk` does not hold.
fn refused_query_projections() -> Vec<(&'static str, Value)> {
    vec![
        (
            "the attribute alone",
            of_index(json!({"ProjectionExpression": "dropped"})),
        ),
        (
            "beside a key the index does hold",
            of_index(json!({"ProjectionExpression": "pk, dropped"})),
        ),
        (
            "through a placeholder",
            of_index(json!({
                "ProjectionExpression": "#d",
                "ExpressionAttributeNames": {"#d": "dropped"}
            })),
        ),
        (
            "a path inside the attribute",
            of_index(json!({"ProjectionExpression": "kept, dropped.part[0]"})),
        ),
        (
            "named twice over",
            of_index(json!({"ProjectionExpression": "dropped.a, dropped.b"})),
        ),
        (
            "with Select SPECIFIC_ATTRIBUTES",
            of_index(json!({"ProjectionExpression": "dropped", "Select": "SPECIFIC_ATTRIBUTES"})),
        ),
        (
            "AttributesToGet",
            of_index_legacy(json!({"AttributesToGet": ["dropped"]})),
        ),
        (
            "AttributesToGet beside a held attribute",
            of_index_legacy(json!({"AttributesToGet": ["kept", "dropped"]})),
        ),
    ]
}

/// Scan projections that name `dropped`. The legacy `AttributesToGet` on a
/// Scan was not captured: it follows the Query's, by extension.
fn refused_scan_projections() -> Vec<(&'static str, Value)> {
    vec![
        (
            "the attribute alone",
            scan_of_index(json!({"ProjectionExpression": "dropped"})),
        ),
        (
            "beside a key the index does hold",
            scan_of_index(json!({"ProjectionExpression": "pk, dropped"})),
        ),
        (
            "with Select SPECIFIC_ATTRIBUTES",
            scan_of_index(
                json!({"ProjectionExpression": "dropped", "Select": "SPECIFIC_ATTRIBUTES"}),
            ),
        ),
        (
            "AttributesToGet",
            scan_of_index(json!({"AttributesToGet": ["dropped"]})),
        ),
    ]
}

#[test]
fn a_global_index_query_refuses_a_projection_naming_an_attribute_it_does_not_hold() {
    let db = including();
    for (case, body) in refused_query_projections() {
        assert_eq!(
            query_refusal(&db, body),
            (VALIDATION, NOT_PROJECTED.to_string()),
            "{case}"
        );
    }
}

#[test]
fn a_global_index_scan_refuses_a_projection_naming_an_attribute_it_does_not_hold() {
    let db = including();
    for (case, body) in refused_scan_projections() {
        assert_eq!(
            scan_refusal(&db, body),
            (VALIDATION, NOT_PROJECTED.to_string()),
            "{case}"
        );
    }
}

#[test]
fn every_attribute_the_index_does_not_hold_is_listed() {
    // Only a refusal naming one attribute was captured for Query and Scan.
    // With two, PartiQL's refusal lists both in an order that follows neither
    // the statement nor the alphabet, and nothing says what decides it. Until
    // a Query naming two is captured, they are listed in the order asked for.
    let db = including();
    let message = "One or more parameter values were invalid: \
        Global secondary index by-gk does not project [unheld, dropped]";
    let projection = json!({"ProjectionExpression": "unheld, kept, dropped"});
    assert_eq!(query_refusal(&db, of_index(projection.clone())).1, message);
    assert_eq!(scan_refusal(&db, scan_of_index(projection)).1, message);
}

#[test]
fn a_global_index_serves_a_projection_of_what_it_holds() {
    let db = including();
    // The index keys and the table keys are always held, and `kept` is
    // included. A placeholder is read as the attribute it stands for.
    let projection = json!({
        "ProjectionExpression": "pk, #g, #k",
        "ExpressionAttributeNames": {"#g": "gk", "#k": "kept"}
    });
    let entry = json!({"pk": {"S": "item-1"}, "gk": {"S": "shared"}, "kept": {"S": "kept-1"}});

    let queried = query(&db, of_index(projection.clone()));
    assert_eq!(queried["Count"], json!(3));
    assert!(queried["Items"].as_array().unwrap().contains(&entry));

    let scanned = scan(&db, scan_of_index(projection));
    assert_eq!(scanned["Count"], json!(3));
    assert!(scanned["Items"].as_array().unwrap().contains(&entry));

    let legacy = query(&db, of_index_legacy(json!({"AttributesToGet": ["kept"]})));
    assert_eq!(legacy["Count"], json!(3));
    assert!(
        legacy["Items"]
            .as_array()
            .unwrap()
            .contains(&json!({"kept": {"S": "kept-1"}}))
    );
}

#[test]
fn the_table_itself_returns_the_attribute_its_index_refused() {
    let db = including();
    let projection = json!({"TableName": INCLUDING, "ProjectionExpression": "pk, dropped"});
    let scanned = scan(&db, projection);
    assert!(
        scanned["Items"]
            .as_array()
            .unwrap()
            .contains(&json!({"pk": {"S": "item-1"}, "dropped": {"S": "dropped-1"}}))
    );
}

#[test]
fn a_global_index_query_refuses_a_filter_on_an_attribute_it_does_not_hold() {
    let db = including();
    let filters = [
        (
            "a comparison",
            json!({
                "FilterExpression": "dropped = :d",
                "ExpressionAttributeValues": {":gk": {"S": "shared"}, ":d": {"S": "dropped-1"}}
            }),
        ),
        (
            "through a placeholder",
            json!({
                "FilterExpression": "#d = :d",
                "ExpressionAttributeNames": {"#d": "dropped"},
                "ExpressionAttributeValues": {":gk": {"S": "shared"}, ":d": {"S": "dropped-1"}}
            }),
        ),
        (
            "a function, beside a held attribute",
            json!({
                "FilterExpression": "kept = :k AND attribute_exists(dropped.part)",
                "ExpressionAttributeValues": {":gk": {"S": "shared"}, ":k": {"S": "kept-1"}}
            }),
        ),
    ];
    for (case, filter) in filters {
        assert_eq!(
            query_refusal(&db, of_index(filter)),
            (VALIDATION, FILTER_NOT_PROJECTED.to_string()),
            "{case}"
        );
    }
}

#[test]
fn a_global_index_query_filters_on_what_the_index_holds() {
    let db = including();
    let on_included = query(
        &db,
        of_index(json!({
            "FilterExpression": "kept = :k",
            "ExpressionAttributeValues": {":gk": {"S": "shared"}, ":k": {"S": "kept-1"}}
        })),
    );
    assert_eq!(
        (&on_included["Count"], &on_included["ScannedCount"]),
        (&json!(1), &json!(3))
    );

    // The table's own key is in every entry, whatever the projection says.
    let on_table_key = query(
        &db,
        of_index(json!({
            "FilterExpression": "pk = :p",
            "ExpressionAttributeValues": {":gk": {"S": "shared"}, ":p": {"S": "item-2"}}
        })),
    );
    assert_eq!(
        (&on_table_key["Count"], &on_table_key["ScannedCount"]),
        (&json!(1), &json!(3))
    );
}

#[test]
fn a_global_index_scan_filtering_on_an_attribute_it_does_not_hold_matches_nothing() {
    let db = including();
    let scanned = scan(
        &db,
        scan_of_index(json!({
            "FilterExpression": "dropped = :d",
            "ExpressionAttributeValues": {":d": {"S": "dropped-1"}}
        })),
    );
    // Every entry is examined, and none holds the attribute.
    assert_eq!(scanned["Items"], json!([]));
    assert_eq!(
        (&scanned["Count"], &scanned["ScannedCount"]),
        (&json!(0), &json!(3))
    );

    // The same filter matches on the table.
    let table = scan(
        &db,
        json!({
            "TableName": INCLUDING,
            "FilterExpression": "dropped = :d",
            "ExpressionAttributeValues": {":d": {"S": "dropped-1"}}
        }),
    );
    assert_eq!(table["Count"], json!(1));
}

// ---------------------------------------------------------------------------
// A local secondary index
// ---------------------------------------------------------------------------

const SIZED: &str = "sized";
/// What each item weighs: one, two and three 4 KB blocks, four when their
/// 15,360 bytes are added up first.
const ITEM_BYTES: [usize; 3] = [1024, 5120, 9216];
/// An item's bytes outside the payload's value: `pk` 2 + 3, `sk` 2 + 1,
/// `gpk` 3 + 2, `lsk` 3 + 1, and 7 for the name `payload`.
const FIXED_BYTES: usize = 24;

fn sized_table() -> Value {
    let local = |name: &str, projection: Value| {
        json!({
            "IndexName": name,
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "lsk", "KeyType": "RANGE"}
            ],
            "Projection": projection
        })
    };
    json!({
        "TableName": SIZED, "BillingMode": "PAY_PER_REQUEST",
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
            {"AttributeName": "gpk", "AttributeType": "S"},
            {"AttributeName": "lsk", "AttributeType": "S"}
        ],
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"}
        ],
        "GlobalSecondaryIndexes": [
            {
                "IndexName": "gsi-all",
                "KeySchema": [{"AttributeName": "gpk", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            },
            {
                "IndexName": "gsi-keys",
                "KeySchema": [{"AttributeName": "gpk", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "KEYS_ONLY"}
            }
        ],
        "LocalSecondaryIndexes": [
            local("lsi-all", json!({"ProjectionType": "ALL"})),
            local("lsi-keys", json!({"ProjectionType": "KEYS_ONLY"})),
            local(
                "lsi-inc",
                json!({"ProjectionType": "INCLUDE", "NonKeyAttributes": ["kept"]}),
            )
        ]
    })
}

fn sized_items() -> Vec<Value> {
    ITEM_BYTES
        .iter()
        .enumerate()
        .map(|(n, bytes)| {
            json!({
                "pk": {"S": "idx"}, "sk": {"S": n.to_string()},
                "gpk": {"S": "g1"}, "lsk": {"S": n.to_string()},
                "payload": {"S": "x".repeat(bytes - FIXED_BYTES)}
            })
        })
        .collect()
}

/// The item the `lsi-inc` reads are about. It is in another partition, so the
/// sized reads never meet it.
fn included_item() -> Value {
    json!({
        "pk": {"S": "inc"}, "sk": {"S": "0"}, "lsk": {"S": "0"},
        "kept": {"S": "kept-value"}, "dropped": {"S": "dropped-value"}
    })
}

/// A table keyed on `pk` and `sk` holding three items of 1,024, 5,120 and
/// 9,216 bytes in one partition and under one global index key. Each kind of
/// index is there twice, once holding everything and once holding only keys;
/// a third local index holds `kept`.
fn sized() -> Database {
    let db = Database::memory().unwrap();
    db.create_table(request(sized_table())).unwrap();
    for item in sized_items().into_iter().chain([included_item()]) {
        db.put_item(request(json!({"TableName": SIZED, "Item": item})))
            .unwrap();
    }
    db
}

/// A strongly consistent Query of the sized partition through a local index,
/// with `extra` set on it.
fn of_local(index: &str, extra: Value) -> Value {
    with(
        json!({
            "TableName": SIZED, "IndexName": index, "ConsistentRead": true,
            "ReturnConsumedCapacity": "INDEXES",
            "KeyConditionExpression": "pk = :p",
            "ExpressionAttributeValues": {":p": {"S": "idx"}}
        }),
        extra,
    )
}

/// What a read of `lsi-keys` is charged: this much to the table, this much to
/// the index, and the two together.
fn charged(table: f64, index: f64) -> Value {
    json!({
        "TableName": SIZED,
        "CapacityUnits": table + index,
        "Table": {"CapacityUnits": table},
        "LocalSecondaryIndexes": {"lsi-keys": {"CapacityUnits": index}}
    })
}

fn payloads() -> Value {
    sized_items()
        .into_iter()
        .map(|item| json!({"payload": item["payload"]}))
        .collect()
}

#[test]
fn a_local_index_answers_alone_when_asked_only_for_what_it_holds() {
    let db = sized();
    let bare = query(&db, of_local("lsi-keys", json!({})));
    assert_eq!(bare["Count"], json!(3));
    assert_eq!(
        bare["Items"][0],
        json!({"pk": {"S": "idx"}, "sk": {"S": "0"}, "lsk": {"S": "0"}})
    );
    assert_eq!(bare["ConsumedCapacity"], charged(0.0, 1.0));

    let projected = query(
        &db,
        of_local("lsi-keys", json!({"ProjectionExpression": "sk"})),
    );
    assert_eq!(projected["Items"][0], json!({"sk": {"S": "0"}}));
    assert_eq!(projected["ConsumedCapacity"], charged(0.0, 1.0));
}

#[test]
fn a_local_index_query_fetches_an_attribute_it_does_not_hold_from_the_table() {
    let db = sized();
    // Each item is read from the table and rounded up on its own: 1 + 2 + 3
    // blocks. The index is still charged for its three small entries.
    let fetched = query(
        &db,
        of_local("lsi-keys", json!({"ProjectionExpression": "payload"})),
    );
    assert_eq!(fetched["Count"], json!(3));
    assert_eq!(fetched["Items"], payloads());
    assert_eq!(fetched["ConsumedCapacity"], charged(6.0, 1.0));

    let through_placeholder = query(
        &db,
        of_local(
            "lsi-keys",
            json!({
                "ProjectionExpression": "sk, #p",
                "ExpressionAttributeNames": {"#p": "payload"}
            }),
        ),
    );
    assert_eq!(
        through_placeholder["Items"][0],
        json!({"sk": {"S": "0"}, "payload": sized_items()[0]["payload"]})
    );
    assert_eq!(through_placeholder["ConsumedCapacity"], charged(6.0, 1.0));
}

#[test]
fn a_local_index_query_fetches_for_the_legacy_attributes_to_get_too() {
    // Not captured: the legacy list follows the expression, as it does on a
    // global index, where both were captured.
    let db = sized();
    let fetched = query(
        &db,
        json!({
            "TableName": SIZED, "IndexName": "lsi-keys", "ConsistentRead": true,
            "ReturnConsumedCapacity": "INDEXES",
            "KeyConditions": {"pk": {
                "ComparisonOperator": "EQ", "AttributeValueList": [{"S": "idx"}]
            }},
            "AttributesToGet": ["payload"]
        }),
    );
    assert_eq!(fetched["Items"], payloads());
    assert_eq!(fetched["ConsumedCapacity"], charged(6.0, 1.0));
}

#[test]
fn every_item_a_local_index_fetches_is_rounded_up_on_its_own() {
    let db = sized();
    let all = json!({"Select": "ALL_ATTRIBUTES"});

    let strong = query(&db, of_local("lsi-keys", all.clone()));
    assert_eq!(strong["Items"], Value::from(sized_items()));
    assert_eq!(strong["ConsumedCapacity"], charged(6.0, 1.0));

    // Half a unit a block when the read is not strongly consistent, on both
    // arms.
    let eventual = query(
        &db,
        of_local(
            "lsi-keys",
            with(all.clone(), json!({"ConsistentRead": false})),
        ),
    );
    assert_eq!(eventual["ConsumedCapacity"], charged(3.0, 0.5));

    let total = query(
        &db,
        of_local(
            "lsi-keys",
            with(all.clone(), json!({"ReturnConsumedCapacity": "TOTAL"})),
        ),
    );
    assert_eq!(
        total["ConsumedCapacity"],
        json!({"TableName": SIZED, "CapacityUnits": 7.0})
    );

    // One item fetched is one item charged: the 1,024-byte one is a block.
    let first = query(&db, of_local("lsi-keys", with(all, json!({"Limit": 1}))));
    assert_eq!(first["Items"], json!([sized_items()[0]]));
    assert_eq!(first["ConsumedCapacity"], charged(1.0, 1.0));
}

#[test]
fn an_index_holding_everything_is_charged_on_the_bytes_added_up() {
    // Nothing is fetched, so nothing is rounded item by item: 15,360 bytes are
    // four blocks on the index, and none on the table.
    let db = sized();
    let all = query(&db, of_local("lsi-all", json!({})));
    assert_eq!(all["Count"], json!(3));
    assert_eq!(
        all["ConsumedCapacity"],
        json!({
            "TableName": SIZED,
            "CapacityUnits": 4.0,
            "Table": {"CapacityUnits": 0.0},
            "LocalSecondaryIndexes": {"lsi-all": {"CapacityUnits": 4.0}}
        })
    );

    let selected = query(
        &db,
        of_local("lsi-all", json!({"Select": "ALL_ATTRIBUTES"})),
    );
    assert_eq!(selected["ConsumedCapacity"], all["ConsumedCapacity"]);
}

/// A strongly consistent Query of `lsi-inc` for the one item in its partition.
fn of_including_local(extra: Value) -> Value {
    with(
        json!({
            "TableName": SIZED, "IndexName": "lsi-inc", "ConsistentRead": true,
            "KeyConditionExpression": "pk = :p",
            "ExpressionAttributeValues": {":p": {"S": "inc"}}
        }),
        extra,
    )
}

#[test]
fn a_local_index_query_refuses_a_filter_on_an_attribute_it_does_not_hold() {
    let db = sized();
    let on_included = query(
        &db,
        of_including_local(json!({
            "FilterExpression": "kept = :k",
            "ExpressionAttributeValues": {":p": {"S": "inc"}, ":k": {"S": "kept-value"}}
        })),
    );
    assert_eq!(
        on_included["Items"],
        json!([{
            "pk": {"S": "inc"}, "sk": {"S": "0"}, "lsk": {"S": "0"},
            "kept": {"S": "kept-value"}
        }])
    );

    assert_eq!(
        query_refusal(
            &db,
            of_including_local(json!({
                "FilterExpression": "dropped = :d",
                "ExpressionAttributeValues": {":p": {"S": "inc"}, ":d": {"S": "dropped-value"}}
            })),
        ),
        (VALIDATION, LOCAL_FILTER_NOT_PROJECTED.to_string())
    );
}

// ---------------------------------------------------------------------------
// Not captured
// ---------------------------------------------------------------------------

/// Requests beside the captured ones that were not sent to DynamoDB, and how
/// each is answered until one is.
#[test]
fn requests_nothing_was_captured_for() {
    let including = including();

    // A legacy QueryFilter on an attribute a global index does not hold is
    // answered as it always was: no entry has the attribute, so none matches.
    let legacy_filter = query(
        &including,
        of_index_legacy(json!({
            "QueryFilter": {"dropped": {
                "ComparisonOperator": "EQ", "AttributeValueList": [{"S": "dropped-1"}]
            }}
        })),
    );
    assert_eq!(
        (&legacy_filter["Count"], &legacy_filter["ScannedCount"]),
        (&json!(0), &json!(3))
    );

    // A filter on an attribute a local index does not hold, on a Query that
    // fetches each item from the table, reads the fetched item. Under Select
    // ALL_ATTRIBUTES it always did. Where the fetch is for a named attribute
    // it is new with the fetch: the filter used to read the entry and match
    // nothing.
    let sized = sized();
    let filter = json!({
        "FilterExpression": "dropped = :d",
        "ExpressionAttributeValues": {":p": {"S": "inc"}, ":d": {"S": "dropped-value"}}
    });
    let fetched_whole = query(
        &sized,
        of_including_local(with(filter.clone(), json!({"Select": "ALL_ATTRIBUTES"}))),
    );
    assert_eq!(fetched_whole["Items"], json!([included_item()]));
    let fetched_by_name = query(
        &sized,
        of_including_local(with(filter, json!({"ProjectionExpression": "dropped"}))),
    );
    assert_eq!(
        fetched_by_name["Items"],
        json!([{"dropped": {"S": "dropped-value"}}])
    );

    // A Scan of a local index naming an attribute it does not hold is
    // answered as it always was, from the entries, with nothing fetched.
    let scanned = scan(
        &sized,
        json!({
            "TableName": SIZED, "IndexName": "lsi-keys",
            "ProjectionExpression": "sk, payload",
            "FilterExpression": "pk = :p",
            "ExpressionAttributeValues": {":p": {"S": "idx"}}
        }),
    );
    assert_eq!(
        scanned["Items"],
        json!([{"sk": {"S": "0"}}, {"sk": {"S": "1"}}, {"sk": {"S": "2"}}])
    );
}

// ---------------------------------------------------------------------------
// Over HTTP
// ---------------------------------------------------------------------------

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

    /// The status and body an operation answers with.
    async fn send(url: &str, operation: &str, body: &Value) -> (u16, Value) {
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

    async fn seed(url: &str, table: Value, items: Vec<Value>) {
        let name = table["TableName"].clone();
        let (status, body) = send(url, "CreateTable", &table).await;
        assert_eq!(status, 200, "{body}");
        for item in items {
            let put = json!({"TableName": name, "Item": item});
            let (status, body) = send(url, "PutItem", &put).await;
            assert_eq!(status, 200, "{body}");
        }
    }

    #[tokio::test]
    async fn a_global_index_read_sent_over_http_is_refused_for_what_it_does_not_hold() {
        let url = start_server().await;
        seed(&url, including_table(), including_items()).await;

        for (case, body) in refused_query_projections() {
            let (status, answer) = send(&url, "Query", &body).await;
            assert_eq!(status, 400, "{case}: {answer}");
            assert_eq!(answer["__type"], VALIDATION, "{case}");
            assert_eq!(answer["message"], NOT_PROJECTED, "{case}");
        }
        for (case, body) in refused_scan_projections() {
            let (status, answer) = send(&url, "Scan", &body).await;
            assert_eq!(status, 400, "{case}: {answer}");
            assert_eq!(answer["__type"], VALIDATION, "{case}");
            assert_eq!(answer["message"], NOT_PROJECTED, "{case}");
        }

        let filter = json!({
            "FilterExpression": "dropped = :d",
            "ExpressionAttributeValues": {":gk": {"S": "shared"}, ":d": {"S": "dropped-1"}}
        });
        let (status, answer) = send(&url, "Query", &of_index(filter)).await;
        assert_eq!(status, 400, "{answer}");
        assert_eq!(answer["__type"], VALIDATION);
        assert_eq!(answer["message"], FILTER_NOT_PROJECTED);

        let scan_filter = scan_of_index(json!({
            "FilterExpression": "dropped = :d",
            "ExpressionAttributeValues": {":d": {"S": "dropped-1"}}
        }));
        let (status, answer) = send(&url, "Scan", &scan_filter).await;
        assert_eq!(status, 200, "{answer}");
        assert_eq!(
            (&answer["Count"], &answer["ScannedCount"]),
            (&json!(0), &json!(3))
        );
    }

    #[tokio::test]
    async fn a_local_index_query_sent_over_http_fetches_from_the_table() {
        let url = start_server().await;
        seed(&url, sized_table(), sized_items()).await;

        let projection = json!({"ProjectionExpression": "payload"});
        let (status, fetched) = send(&url, "Query", &of_local("lsi-keys", projection)).await;
        assert_eq!(status, 200, "{fetched}");
        assert_eq!(fetched["Items"], payloads());
        assert_eq!(fetched["ConsumedCapacity"], charged(6.0, 1.0));

        let all = json!({"Select": "ALL_ATTRIBUTES"});
        let (status, selected) = send(&url, "Query", &of_local("lsi-keys", all)).await;
        assert_eq!(status, 200, "{selected}");
        assert_eq!(selected["Items"], Value::from(sized_items()));
        assert_eq!(selected["ConsumedCapacity"], charged(6.0, 1.0));
    }
}
