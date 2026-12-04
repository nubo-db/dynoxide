//! SearchVectors data-plane tests: scoring per distance function, ranking and
//! tie-breaks, TopK bounds, SearchConditionExpression handling, projection,
//! and the captured error strings.
//!
//! Error strings and score semantics are pinned byte-for-byte to real
//! DynamoDB behaviour captured in eu-west-2 on 2026-08-11, with follow-up
//! captures on 2026-08-12 and 2026-08-13 that were byte-identical in
//! eu-west-2 and us-east-1. Elements are f32 (the index's storage precision)
//! but scores accumulate in f64 and saturate to the f32 range: extremal
//! scores are asserted exactly, intermediate ones within a tolerance that
//! absorbs floating-point rounding.

use dynoxide::actions::search_vectors::{SearchVectorsRequest, SearchVectorsResponse};
use dynoxide::actions::vector_lifecycle::{
    ACTIVE_AFTER_SECS, SEARCHABLE_AFTER_SECS, VectorIndexLifecycle,
};
use dynoxide::storage::Storage;
use dynoxide::storage_backend::ManualClock;
use serde_json::json;

async fn create_table(storage: &Storage, req: serde_json::Value) {
    let req: dynoxide::actions::create_table::CreateTableRequest =
        serde_json::from_value(req).unwrap();
    dynoxide::actions::create_table::execute(storage, req)
        .await
        .unwrap();
}

async fn put_item(storage: &Storage, table: &str, item: serde_json::Value) {
    let req = serde_json::from_value(json!({"TableName": table, "Item": item})).unwrap();
    dynoxide::actions::put_item::execute(storage, req)
        .await
        .unwrap();
}

/// Search against a lifecycle nothing has armed, which is every index
/// provisioned through CreateTable.
async fn search(
    storage: &Storage,
    req: serde_json::Value,
) -> dynoxide::Result<SearchVectorsResponse> {
    search_with(storage, &VectorIndexLifecycle::new(), req).await
}

/// As [`search`], but reading a caller-held lifecycle, so an index added
/// through UpdateTable is still inside its creation window.
async fn search_with(
    storage: &Storage,
    lifecycle: &VectorIndexLifecycle,
    req: serde_json::Value,
) -> dynoxide::Result<SearchVectorsResponse> {
    let req: SearchVectorsRequest = serde_json::from_value(req).unwrap();
    dynoxide::actions::search_vectors::execute(storage, req, lifecycle).await
}

/// Unwrap a request-model rejection raised inside serde deserialisation.
/// The raw serde error carries the internal `VALIDATION:` marker that the
/// server layer strips before anything reaches the wire; strip it here so
/// assertions pin the full client-visible message.
fn request_model_error(result: Result<SearchVectorsRequest, serde_json::Error>) -> String {
    let err = result.unwrap_err().to_string();
    err.strip_prefix("VALIDATION:")
        .expect("request-model rejections carry the VALIDATION: marker")
        .to_string()
}

/// Unwrap a rejection raised inside serde that passes the deserialiser's own
/// text through, which carries the internal `SERIALIZATION_AS_READ:` marker
/// the server layer strips.
fn as_read_error(result: Result<SearchVectorsRequest, serde_json::Error>) -> String {
    let err = result.unwrap_err().to_string();
    err.strip_prefix("SERIALIZATION_AS_READ:")
        .expect("deserialiser rejections carry the SERIALIZATION_AS_READ: marker")
        .to_string()
}

/// The `(pk, score)` pairs of a response, in response order.
fn scores(resp: &SearchVectorsResponse) -> Vec<(String, f64)> {
    resp.search_results
        .iter()
        .map(|r| {
            let pk = match r.item.get("pk") {
                Some(dynoxide::types::AttributeValue::S(s)) => s.clone(),
                other => panic!("expected string pk, got {other:?}"),
            };
            (pk, r.score)
        })
        .collect()
}

fn n_vec(ns: &[&str]) -> serde_json::Value {
    json!(ns.iter().map(|n| json!({"N": n})).collect::<Vec<_>>())
}

/// As [`n_vec`], as the attribute values a request built in Rust carries.
fn n_vec_values(ns: &[&str]) -> Vec<dynoxide::types::AttributeValue> {
    ns.iter()
        .map(|n| dynoxide::types::AttributeValue::N(n.to_string()))
        .collect()
}

/// The epoch second every lifecycle test starts its clock at. An index armed
/// while the clock reads this has its window measured from here.
const ARMED: u64 = 1_700_000_000;

/// Move the clock to where the index reports `ACTIVE` but a search is still
/// refused, and to past the whole window.
///
/// Derived from the thresholds rather than written as a number, so raising or
/// lowering either one fails these assertions loudly instead of quietly
/// re-pointing them at the wrong phase.
fn advance_to_active_not_searchable(clock: &ManualClock) {
    clock.set(ARMED + ACTIVE_AFTER_SECS as u64 + 1);
}

fn advance_past_the_window(clock: &ManualClock) {
    clock.set(ARMED + SEARCHABLE_AFTER_SECS as u64 + 1);
}

/// A table with one index per distance function over the suite's separation
/// fixture: `a` equals the query vector, `d` is a unit-norm mix, `b` is
/// orthogonal, `c` is opposite.
async fn create_distance_fixture(storage: &Storage, table: &str) {
    create_table(
        storage,
        json!({
            "TableName": table,
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST",
            "VectorIndexes": [
                {"IndexName": "cosine", "VectorAttribute": {"AttributeName": "embedding"},
                 "Dimensions": 3, "DistanceFunction": "COSINE",
                 "Projection": {"ProjectionType": "ALL"}},
                {"IndexName": "euclidean", "VectorAttribute": {"AttributeName": "embedding"},
                 "Dimensions": 3, "DistanceFunction": "EUCLIDEAN",
                 "Projection": {"ProjectionType": "ALL"}},
                {"IndexName": "dot", "VectorAttribute": {"AttributeName": "embedding"},
                 "Dimensions": 3, "DistanceFunction": "DOT_PRODUCT",
                 "Projection": {"ProjectionType": "ALL"}}
            ]
        }),
    )
    .await;
    for (pk, v) in [
        ("a", ["1", "0", "0"]),
        ("b", ["0", "1", "0"]),
        ("c", ["-1", "0", "0"]),
        ("d", ["0.6", "0.8", "0"]),
    ] {
        put_item(
            storage,
            table,
            json!({
                "pk": {"S": pk},
                "label": {"S": format!("item-{pk}")},
                "embedding": {"L": n_vec(&v)}
            }),
        )
        .await;
    }
}

/// A table with a schemaless index and a HASH + INLINE_FILTER index, plus a
/// partitioned fixture: tenant t1 holds p1 (category c1), p2 (category c2),
/// and p4 (no category); tenant t2 holds p3 (category c1); p5 has no tenant.
async fn create_schema_fixture(storage: &Storage, table: &str) {
    create_table(
        storage,
        json!({
            "TableName": table,
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "tenant", "AttributeType": "S"},
                {"AttributeName": "category", "AttributeType": "S"}
            ],
            "BillingMode": "PAY_PER_REQUEST",
            "VectorIndexes": [
                {"IndexName": "plain", "VectorAttribute": {"AttributeName": "embedding"},
                 "Dimensions": 3, "DistanceFunction": "COSINE",
                 "Projection": {"ProjectionType": "ALL"}},
                {"IndexName": "schema", "VectorAttribute": {"AttributeName": "embedding"},
                 "Dimensions": 3, "DistanceFunction": "COSINE",
                 "Projection": {"ProjectionType": "ALL"},
                 "SearchSchema": [
                     {"AttributeName": "tenant", "SearchSchemaElementType": "HASH"},
                     {"AttributeName": "category", "SearchSchemaElementType": "INLINE_FILTER"}
                 ]}
            ]
        }),
    )
    .await;
    for (pk, tenant, category) in [
        ("p1", Some("t1"), Some("c1")),
        ("p2", Some("t1"), Some("c2")),
        ("p3", Some("t2"), Some("c1")),
        ("p4", Some("t1"), None),
        ("p5", None, Some("c1")),
    ] {
        let mut item = json!({
            "pk": {"S": pk},
            "embedding": {"L": n_vec(&["1", "0", "0"])}
        });
        if let Some(t) = tenant {
            item["tenant"] = json!({"S": t});
        }
        if let Some(c) = category {
            item["category"] = json!({"S": c});
        }
        put_item(storage, table, item).await;
    }
}

fn assert_close(actual: f64, expected: f64) {
    assert!(
        (actual - expected).abs() < 1e-6,
        "score {actual} not within 1e-6 of {expected}"
    );
}

// ---------------------------------------------------------------------------
// Scoring per distance function
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "current_thread")]
async fn cosine_self_match_scores_exactly_zero_and_ranks_lower_is_better() {
    let storage = Storage::memory().unwrap();
    create_distance_fixture(&storage, "VecCos").await;

    let resp = search(
        &storage,
        json!({
            "TableName": "VecCos", "IndexName": "cosine",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 10
        }),
    )
    .await
    .unwrap();

    let got = scores(&resp);
    let order: Vec<&str> = got.iter().map(|(pk, _)| pk.as_str()).collect();
    assert_eq!(order, ["a", "d", "b", "c"]);
    assert_eq!(got[0].1, 0.0, "self-match must score exactly 0.0");
    assert_close(got[1].1, 0.4);
    assert_eq!(got[2].1, 1.0);
    assert_eq!(got[3].1, 2.0);
}

#[tokio::test(flavor = "current_thread")]
async fn euclidean_self_match_scores_exactly_zero_and_ranks_lower_is_better() {
    let storage = Storage::memory().unwrap();
    create_distance_fixture(&storage, "VecEuc").await;

    let resp = search(
        &storage,
        json!({
            "TableName": "VecEuc", "IndexName": "euclidean",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 10
        }),
    )
    .await
    .unwrap();

    let got = scores(&resp);
    let order: Vec<&str> = got.iter().map(|(pk, _)| pk.as_str()).collect();
    assert_eq!(order, ["a", "d", "b", "c"]);
    assert_eq!(got[0].1, 0.0, "self-match must score exactly 0.0");
    assert_close(got[1].1, 0.8f64.sqrt());
    assert_close(got[2].1, 2.0f64.sqrt());
    assert_eq!(got[3].1, 2.0);
}

#[tokio::test(flavor = "current_thread")]
async fn dot_product_ranks_higher_is_better_and_scores_can_be_negative() {
    let storage = Storage::memory().unwrap();
    create_distance_fixture(&storage, "VecDot").await;

    let resp = search(
        &storage,
        json!({
            "TableName": "VecDot", "IndexName": "dot",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 10
        }),
    )
    .await
    .unwrap();

    let got = scores(&resp);
    let order: Vec<&str> = got.iter().map(|(pk, _)| pk.as_str()).collect();
    assert_eq!(order, ["a", "d", "b", "c"]);
    assert_eq!(got[0].1, 1.0);
    assert_close(got[1].1, 0.6);
    assert_eq!(got[2].1, 0.0);
    assert_eq!(got[3].1, -1.0, "negative dot-product scores are legal");
}

// ---------------------------------------------------------------------------
// Zero vectors under COSINE (captured 2026-08-12: defined as exactly 1.0 with
// a zero-magnitude operand on either side, never NaN)
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "current_thread")]
async fn cosine_zero_vectors_score_exactly_one_on_either_side() {
    let storage = Storage::memory().unwrap();
    create_table(
        &storage,
        json!({
            "TableName": "VecZero",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST",
            "VectorIndexes": [
                {"IndexName": "cosine", "VectorAttribute": {"AttributeName": "embedding"},
                 "Dimensions": 3, "DistanceFunction": "COSINE",
                 "Projection": {"ProjectionType": "ALL"}}
            ]
        }),
    )
    .await;
    put_item(
        &storage,
        "VecZero",
        json!({"pk": {"S": "zero"}, "embedding": {"L": n_vec(&["0", "0", "0"])}}),
    )
    .await;
    put_item(
        &storage,
        "VecZero",
        json!({"pk": {"S": "unit"}, "embedding": {"L": n_vec(&["1", "0", "0"])}}),
    )
    .await;

    // A zero query vector scores every item exactly 1.0, including the
    // stored zero vector.
    let resp = search(
        &storage,
        json!({
            "TableName": "VecZero", "IndexName": "cosine",
            "SearchVector": n_vec(&["0", "0", "0"]), "TopK": 10
        }),
    )
    .await
    .unwrap();
    assert_eq!(resp.search_results.len(), 2);
    for result in &resp.search_results {
        assert_eq!(result.score, 1.0);
    }

    // A valid query scores the stored zero vector exactly 1.0 as well.
    let resp = search(
        &storage,
        json!({
            "TableName": "VecZero", "IndexName": "cosine",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 10
        }),
    )
    .await
    .unwrap();
    let got = scores(&resp);
    assert_eq!(got[0], ("unit".to_string(), 0.0));
    assert_eq!(got[1], ("zero".to_string(), 1.0));
}

// ---------------------------------------------------------------------------
// Tie-breaks: score then base-table primary key, deterministic across calls
// and across how the index was populated (a documented divergence: real
// DynamoDB's equal-score order is non-deterministic, captured 2026-08-12)
// ---------------------------------------------------------------------------

async fn put_identical_vectors_reversed(storage: &Storage, table: &str) {
    for pk in ["c", "b", "a"] {
        put_item(
            storage,
            table,
            json!({"pk": {"S": pk}, "embedding": {"L": n_vec(&["0.5", "0.5", "0"])}}),
        )
        .await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn equal_scores_order_by_primary_key_across_repeated_calls() {
    let storage = Storage::memory().unwrap();
    create_table(
        &storage,
        json!({
            "TableName": "VecTie",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST",
            "VectorIndexes": [
                {"IndexName": "cosine", "VectorAttribute": {"AttributeName": "embedding"},
                 "Dimensions": 3, "DistanceFunction": "COSINE",
                 "Projection": {"ProjectionType": "ALL"}}
            ]
        }),
    )
    .await;
    put_identical_vectors_reversed(&storage, "VecTie").await;

    let req = json!({
        "TableName": "VecTie", "IndexName": "cosine",
        "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 10
    });
    let first = scores(&search(&storage, req.clone()).await.unwrap());
    let order: Vec<&str> = first.iter().map(|(pk, _)| pk.as_str()).collect();
    assert_eq!(
        order,
        ["a", "b", "c"],
        "ties order by primary key regardless of insertion order"
    );
    assert!(first.windows(2).all(|w| w[0].1 == w[1].1));
    for _ in 0..5 {
        assert_eq!(scores(&search(&storage, req.clone()).await.unwrap()), first);
    }
}

#[tokio::test(flavor = "current_thread")]
async fn tie_order_is_identical_between_backfill_and_incremental_builds() {
    // The backfilled index arrives through UpdateTable, so it opens a creation
    // window a search is refused for. The clock is driven rather than waited
    // on, and the comparison is between two searchable indexes.
    let clock = ManualClock::new(ARMED);
    let storage = Storage::memory().unwrap().with_clock(clock.arc());
    let lifecycle = VectorIndexLifecycle::new();

    // Incremental: index exists first, items written through maintenance.
    create_table(
        &storage,
        json!({
            "TableName": "VecInc",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST",
            "VectorIndexes": [
                {"IndexName": "vix", "VectorAttribute": {"AttributeName": "embedding"},
                 "Dimensions": 3, "DistanceFunction": "COSINE",
                 "Projection": {"ProjectionType": "ALL"}}
            ]
        }),
    )
    .await;
    put_identical_vectors_reversed(&storage, "VecInc").await;

    // Backfill: items first, then the index arrives via UpdateTable.
    create_table(
        &storage,
        json!({
            "TableName": "VecBack",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST"
        }),
    )
    .await;
    put_identical_vectors_reversed(&storage, "VecBack").await;
    let update: dynoxide::actions::update_table::UpdateTableRequest =
        serde_json::from_value(json!({
            "TableName": "VecBack",
            "VectorIndexUpdates": [{"Create": {
                "IndexName": "vix", "VectorAttribute": {"AttributeName": "embedding"},
                "Dimensions": 3, "DistanceFunction": "COSINE",
                "Projection": {"ProjectionType": "ALL"}
            }}]
        }))
        .unwrap();
    dynoxide::actions::update_table::execute(&storage, update, &lifecycle)
        .await
        .unwrap();
    advance_past_the_window(&clock);

    let query = |table: &str| {
        json!({
            "TableName": table, "IndexName": "vix",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 10
        })
    };
    let incremental = scores(
        &search_with(&storage, &lifecycle, query("VecInc"))
            .await
            .unwrap(),
    );
    let backfilled = scores(
        &search_with(&storage, &lifecycle, query("VecBack"))
            .await
            .unwrap(),
    );
    assert_eq!(incremental, backfilled);
    let order: Vec<&str> = incremental.iter().map(|(pk, _)| pk.as_str()).collect();
    assert_eq!(order, ["a", "b", "c"]);
}

// ---------------------------------------------------------------------------
// TopK bounds
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "current_thread")]
async fn top_k_above_item_count_returns_everything_ranked() {
    let storage = Storage::memory().unwrap();
    create_distance_fixture(&storage, "VecAll").await;

    let resp = search(
        &storage,
        json!({
            "TableName": "VecAll", "IndexName": "cosine",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 100
        }),
    )
    .await
    .unwrap();
    assert_eq!(resp.search_results.len(), 4);
    // SearchResults is the response's only data key: no pagination surface.
    let body = serde_json::to_string(&resp).unwrap();
    assert!(!body.contains("LastEvaluatedKey"));
    assert!(!body.contains("NextToken"));
}

#[tokio::test(flavor = "current_thread")]
async fn top_k_one_returns_the_best_match() {
    let storage = Storage::memory().unwrap();
    create_distance_fixture(&storage, "VecOne").await;

    let resp = search(
        &storage,
        json!({
            "TableName": "VecOne", "IndexName": "cosine",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 1
        }),
    )
    .await
    .unwrap();
    assert_eq!(scores(&resp), vec![("a".to_string(), 0.0)]);
}

#[test]
fn top_k_zero_rejects_at_the_request_model_layer_enveloped() {
    // The newer validation layer's wording, with no value echo (captured
    // 2026-10-09, six of six regions; it echoed '0' at 'topK' in August).
    let err = request_model_error(serde_json::from_value(json!({
        "TableName": "T", "IndexName": "vix",
        "SearchVector": [{"N": "1"}], "TopK": 0
    })));
    assert_eq!(
        err,
        "1 validation error detected: Value at 'TopK' failed to satisfy constraint: \
         Member must have value greater than or equal to 1"
    );
}

/// A request built in Rust must meet the same IndexName and SearchVector
/// checks as one decoded from a body, and say the same thing about them.
#[tokio::test(flavor = "current_thread")]
async fn a_request_built_in_rust_meets_the_index_name_and_search_vector_checks() {
    let storage = Storage::memory().unwrap();
    let one = [dynoxide::types::AttributeValue::N("1".to_string())];

    // (IndexName, SearchVector length, the member errors the wire gives).
    let short = "Value at 'IndexName' failed to satisfy constraint: \
                 Member must have length greater than or equal to 3";
    let empty = "Value at 'SearchVector' failed to satisfy constraint: \
                 Member must have length greater than or equal to 1";
    let cases: [(&str, usize, String); 4] = [
        ("", 1, format!("1 validation error detected: {short}")),
        ("ab", 1, format!("1 validation error detected: {short}")),
        ("vix", 0, format!("1 validation error detected: {empty}")),
        (
            "ab",
            0,
            format!("2 validation errors detected: {short}; {empty}"),
        ),
    ];

    for (index_name, vector_len, expected) in cases {
        let request = SearchVectorsRequest {
            table_name: "AnyTable".to_string(),
            index_name: index_name.to_string(),
            search_vector: one.iter().take(vector_len).cloned().collect(),
            top_k: 1,
            ..Default::default()
        };
        let in_process = dynoxide::actions::search_vectors::execute(
            &storage,
            request,
            &VectorIndexLifecycle::new(),
        )
        .await
        .expect_err("a member that breaks its constraint is refused")
        .to_string();

        // The same request decoded from a body gives the same text.
        let wire = request_model_error(serde_json::from_value(json!({
            "TableName": "AnyTable", "IndexName": index_name,
            "SearchVector": one.iter().take(vector_len).map(|_| json!({"N": "1"})).collect::<Vec<_>>(),
            "TopK": 1
        })));

        assert_eq!(
            wire, expected,
            "wire answer for {index_name:?}/{vector_len}"
        );
        assert_eq!(
            in_process, expected,
            "in-process answer for {index_name:?}/{vector_len}"
        );
    }
}

/// Every combination of the members that can break a constraint, with and
/// without a malformed table name: the request decoded from a body and the
/// same request built in Rust give the same text, the same errors in the same
/// order.
#[tokio::test(flavor = "current_thread")]
async fn in_process_and_wire_requests_agree_on_every_member_combination() {
    use dynoxide::types::AttributeValue;
    let storage = Storage::memory().unwrap();
    let tables = ["AnyTable", "a"];
    let index_names = ["", "ab", "vix", &"i".repeat(256)];
    let mut compared = 0;
    for table in tables {
        for index_name in index_names {
            for vector_len in [0usize, 1] {
                for top_k in [0i64, 1] {
                    let vector_json: Vec<_> = (0..vector_len).map(|_| json!({"N": "1"})).collect();
                    let wire = serde_json::from_value::<SearchVectorsRequest>(json!({
                        "TableName": table, "IndexName": index_name,
                        "SearchVector": vector_json, "TopK": top_k
                    }));
                    // The one clean combination reaches the index lookup in
                    // both paths; there is nothing to compare.
                    let Err(wire) = wire else { continue };
                    let wire = wire.to_string();
                    let wire = wire.strip_prefix("VALIDATION:").unwrap();

                    let request = SearchVectorsRequest {
                        table_name: table.to_string(),
                        index_name: index_name.to_string(),
                        search_vector: (0..vector_len)
                            .map(|_| AttributeValue::N("1".to_string()))
                            .collect(),
                        top_k,
                        ..Default::default()
                    };
                    let in_process = dynoxide::actions::search_vectors::execute(
                        &storage,
                        request,
                        &VectorIndexLifecycle::new(),
                    )
                    .await
                    .unwrap_err()
                    .to_string();

                    assert_eq!(
                        in_process,
                        wire,
                        "{table:?} / {} chars / vector of {vector_len} / TopK {top_k}",
                        index_name.len()
                    );
                    compared += 1;
                }
            }
        }
    }
    // 2 tables x 4 index names x 2 vector lengths x 2 TopK values, less the
    // one clean request.
    assert_eq!(compared, 31, "every refused combination was compared");
}

/// Member errors win over a malformed table name, as they do on the wire
/// (the table name is only looked at once the members are clean).
#[tokio::test(flavor = "current_thread")]
async fn member_errors_come_before_a_malformed_table_name_in_process() {
    let storage = Storage::memory().unwrap();
    let request = SearchVectorsRequest {
        table_name: "a".to_string(),
        index_name: "ab".to_string(),
        search_vector: vec![dynoxide::types::AttributeValue::N("1".to_string())],
        top_k: 1,
        ..Default::default()
    };
    let err =
        dynoxide::actions::search_vectors::execute(&storage, request, &VectorIndexLifecycle::new())
            .await
            .unwrap_err()
            .to_string();
    assert!(err.contains("'IndexName'"), "{err}");
    assert!(!err.contains("tableName"), "{err}");
}

#[test]
fn unrecognised_return_consumed_capacity_rejects_at_the_request_model_layer() {
    // SearchVectors asks the shared enum helper for the wording Query, Scan
    // and PutItem give, but reports it bare, on its own after the member
    // constraints: this pinned the envelope those operations use until the
    // search endpoint was captured (eu-west-2 and us-east-1, 23 October 2026).
    // The table name has to be valid: a short one is reported first.
    let err = request_model_error(serde_json::from_value(json!({
        "TableName": "AnyTable", "IndexName": "vix",
        "SearchVector": [{"N": "1"}], "TopK": 1,
        "ReturnConsumedCapacity": "INDEX"
    })));
    assert_eq!(
        err,
        "Value 'INDEX' at 'returnConsumedCapacity' failed to satisfy constraint: Member must \
         satisfy enum value set: [INDEXES, TOTAL, NONE]"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn top_k_101_rejects_bare_with_the_value_interpolated() {
    let expected = "Provided TopK value '101' is out of valid range. The value must be \
                    between 1 and 100 inclusive";
    let err = request_model_error(serde_json::from_value(json!({
        "TableName": "VecBig", "IndexName": "cosine",
        "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 101
    })));
    assert_eq!(err, expected);

    // A request built in Rust meets the same check, before the table is
    // looked up.
    let storage = Storage::memory().unwrap();
    let err = dynoxide::actions::search_vectors::execute(
        &storage,
        SearchVectorsRequest {
            table_name: "Absent".to_string(),
            index_name: "cosine".to_string(),
            search_vector: n_vec_values(&["1", "0", "0"]),
            top_k: 101,
            ..Default::default()
        },
        &VectorIndexLifecycle::new(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.to_string(), expected);
}

// ---------------------------------------------------------------------------
// SearchConditionExpression
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "current_thread")]
async fn hash_equality_scopes_the_search_to_one_partition() {
    let storage = Storage::memory().unwrap();
    create_schema_fixture(&storage, "VecScope").await;

    let resp = search(
        &storage,
        json!({
            "TableName": "VecScope", "IndexName": "schema",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 10,
            "SearchConditionExpression": "tenant = :t",
            "ExpressionAttributeValues": {":t": {"S": "t1"}}
        }),
    )
    .await
    .unwrap();
    let mut pks: Vec<String> = scores(&resp).into_iter().map(|(pk, _)| pk).collect();
    pks.sort();
    assert_eq!(pks, ["p1", "p2", "p4"]);

    let resp = search(
        &storage,
        json!({
            "TableName": "VecScope", "IndexName": "schema",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 10,
            "SearchConditionExpression": "tenant = :t",
            "ExpressionAttributeValues": {":t": {"S": "t2"}}
        }),
    )
    .await
    .unwrap();
    let pks: Vec<String> = scores(&resp).into_iter().map(|(pk, _)| pk).collect();
    assert_eq!(pks, ["p3"]);
}

#[tokio::test(flavor = "current_thread")]
async fn missing_condition_on_a_hash_schema_index_rejects() {
    let storage = Storage::memory().unwrap();
    create_schema_fixture(&storage, "VecNoCond").await;

    let err = search(
        &storage,
        json!({
            "TableName": "VecNoCond", "IndexName": "schema",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 1
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(
        err.to_string(),
        "SearchConditionExpression must be provided when SearchSchema has a HASH key"
    );
}

/// The two requests captured in every DynamoDB region that answered on
/// 2026-11-21: `<` on the HASH element, and `<` with a string operand on an
/// INLINE_FILTER element declared as a string. Each has its own message. Until
/// November 2026 one covered both: "Invalid SearchConditionExpression:
/// Invalid comparator used in SearchConditionExpression".
#[tokio::test(flavor = "current_thread")]
async fn non_equality_comparator_rejects_on_hash_and_inline_filter_elements() {
    let storage = Storage::memory().unwrap();
    create_schema_fixture(&storage, "VecComp").await;

    // On the HASH element, ahead of the missing-HASH-condition message.
    let err = search(
        &storage,
        json!({
            "TableName": "VecComp", "IndexName": "schema",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 1,
            "SearchConditionExpression": "tenant < :t",
            "ExpressionAttributeValues": {":t": {"S": "t9"}}
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(
        err.to_string(),
        "SearchConditionExpression must use = on the HASH attribute, not inside OR or NOT; \
         HASH attribute: tenant"
    );

    // A range operator on an INLINE_FILTER element declared as a string.
    let err = search(
        &storage,
        json!({
            "TableName": "VecComp", "IndexName": "schema",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 1,
            "SearchConditionExpression": "tenant = :t AND category < :c",
            "ExpressionAttributeValues": {":t": {"S": "t1"}, ":c": {"S": "c9"}}
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(
        err.to_string(),
        "SearchConditionExpression allows this operator only on Number (N) attributes; \
         operator: <, attribute: category, attribute type: S"
    );
}

const GENERIC_COMPARATOR: &str =
    "Invalid SearchConditionExpression: Invalid comparator used in SearchConditionExpression";
const HASH_MUST_USE_EQUALS: &str = "SearchConditionExpression must use = on the HASH attribute, \
     not inside OR or NOT; HASH attribute: tenant";

/// The SearchSchema of the `schema` index the comparator tests search: the
/// schema fixture's two elements and two more INLINE_FILTER elements, `price`,
/// declared as a number, and `digest`, declared as binary.
fn comparator_search_schema() -> serde_json::Value {
    json!([
        {"AttributeName": "tenant", "SearchSchemaElementType": "HASH"},
        {"AttributeName": "category", "SearchSchemaElementType": "INLINE_FILTER"},
        {"AttributeName": "price", "SearchSchemaElementType": "INLINE_FILTER"},
        {"AttributeName": "digest", "SearchSchemaElementType": "INLINE_FILTER"}
    ])
}

/// A table for the comparator tests, with three indexes: `schema` (see
/// [`comparator_search_schema`]), `filters`, which has `category` as an
/// INLINE_FILTER element and no HASH element, and `by-price`, whose HASH
/// element is `price`, declared as a number. `shade` is in no SearchSchema
/// and has no attribute definition.
async fn create_number_filter_fixture(storage: &Storage, table: &str) {
    let index = |name: &str, schema: serde_json::Value| {
        json!({
            "IndexName": name, "VectorAttribute": {"AttributeName": "embedding"},
            "Dimensions": 3, "DistanceFunction": "COSINE",
            "Projection": {"ProjectionType": "ALL"},
            "SearchSchema": schema
        })
    };
    create_table(
        storage,
        json!({
            "TableName": table,
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "tenant", "AttributeType": "S"},
                {"AttributeName": "category", "AttributeType": "S"},
                {"AttributeName": "price", "AttributeType": "N"},
                {"AttributeName": "digest", "AttributeType": "B"}
            ],
            "BillingMode": "PAY_PER_REQUEST",
            "VectorIndexes": [
                index("schema", comparator_search_schema()),
                index("filters", json!([
                    {"AttributeName": "category", "SearchSchemaElementType": "INLINE_FILTER"}
                ])),
                index("by-price", json!([
                    {"AttributeName": "price", "SearchSchemaElementType": "HASH"},
                    {"AttributeName": "category", "SearchSchemaElementType": "INLINE_FILTER"}
                ]))
            ]
        }),
    )
    .await;
}

/// The request for a search of `index` on `table` with `expression`. The
/// values and names cover every reference the cases below make. `patch` is
/// laid over the request: its ExpressionAttributeValues are added to those,
/// and any other member replaces the request's.
fn comparator_search(
    table: &str,
    index: &str,
    expression: &str,
    patch: &serde_json::Value,
) -> serde_json::Value {
    let mut values = serde_json::Map::new();
    for (name, value) in [
        (":t", json!({"S": "t1"})),
        (":c", json!({"S": "c9"})),
        (":p", json!({"N": "5"})),
    ] {
        if expression.contains(name) {
            values.insert(name.to_string(), value);
        }
    }
    let mut names = serde_json::Map::new();
    for (name, attribute) in [("#h", "tenant"), ("#f", "category")] {
        if expression.contains(name) {
            names.insert(name.to_string(), json!(attribute));
        }
    }
    let mut req = json!({
        "TableName": table, "IndexName": index,
        "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 1,
        "SearchConditionExpression": expression
    });
    for (member, value) in patch.as_object().into_iter().flatten() {
        if member == "ExpressionAttributeValues" {
            values.extend(value.as_object().cloned().unwrap_or_default());
        } else {
            req[member] = value.clone();
        }
    }
    if !values.is_empty() {
        req["ExpressionAttributeValues"] = json!(values);
    }
    if !names.is_empty() {
        req["ExpressionAttributeNames"] = json!(names);
    }
    req
}

/// What the search [`comparator_search`] builds is refused with.
async fn comparator_refusal(
    storage: &Storage,
    table: &str,
    index: &str,
    expression: &str,
    patch: &serde_json::Value,
) -> String {
    search(storage, comparator_search(table, index, expression, patch))
        .await
        .unwrap_err()
        .to_string()
}

/// The HASH wording for every other operator, and on a HASH element declared
/// as a number (captured eu-west-2 and us-west-2, 2026-11-30).
#[tokio::test(flavor = "current_thread")]
async fn the_hash_wording_extends_to_the_other_operators_and_a_number_hash_element() {
    let storage = Storage::memory().unwrap();
    create_number_filter_fixture(&storage, "VecHashOps").await;

    for operator in ["<=", ">", ">=", "<>"] {
        let expression = format!("tenant {operator} :t");
        assert_eq!(
            comparator_refusal(&storage, "VecHashOps", "schema", &expression, &json!({})).await,
            HASH_MUST_USE_EQUALS,
            "{expression}"
        );
    }
    assert_eq!(
        comparator_refusal(&storage, "VecHashOps", "by-price", "price < :p", &json!({})).await,
        "SearchConditionExpression must use = on the HASH attribute, not inside OR or NOT; \
         HASH attribute: price"
    );
}

/// The Number wording for every range operator on an element declared as a
/// string, written as the request wrote it (captured eu-west-2 and us-west-2,
/// 2026-11-30). Inferred, not captured: the same for an element declared as
/// binary, and for a number operand against a string element, where the type
/// reported is the element's declared one.
#[tokio::test(flavor = "current_thread")]
async fn the_number_wording_extends_to_the_other_range_operators_and_declared_types() {
    let storage = Storage::memory().unwrap();
    create_number_filter_fixture(&storage, "VecRangeOps").await;

    let cases = [
        ("tenant = :t AND category <= :c", "<=", "category", "S"),
        ("tenant = :t AND category > :c", ">", "category", "S"),
        ("tenant = :t AND category >= :c", ">=", "category", "S"),
        ("tenant = :t AND category < :p", "<", "category", "S"),
        ("tenant = :t AND digest < :c", "<", "digest", "B"),
    ];
    for (expression, operator, attribute, declared) in cases {
        assert_eq!(
            comparator_refusal(&storage, "VecRangeOps", "schema", expression, &json!({})).await,
            format!(
                "SearchConditionExpression allows this operator only on Number (N) attributes; \
                 operator: {operator}, attribute: {attribute}, attribute type: {declared}"
            ),
            "{expression}"
        );
    }
}

/// The shapes the first captures refused with the generic comparator message
/// each have a message of their own now, given before the table is looked up:
/// the functions other than the existence ones, a nested path, and another
/// attribute's name in an IN list or as a BETWEEN bound (captured eu-west-2
/// and us-west-2, 2 December 2026, for the functions and nested paths; the
/// Developer Guide's filter reference for the names). `attribute_not_exists`
/// is accepted. The faults are reported in written order, so an undefined
/// value before a function is the one named. A BETWEEN or IN whose first
/// operand is a value keeps the generic message.
#[tokio::test(flavor = "current_thread")]
async fn shapes_outside_the_grammar_get_their_own_messages_before_the_table_lookup() {
    let storage = Storage::memory().unwrap();
    create_filters_fixture(&storage, "VecCompRest").await;
    let invalid = |reason: &str| format!("Invalid SearchConditionExpression: {reason}");
    let function = |name: &str| {
        invalid(&format!(
            "The function is not allowed in a search condition; function: {name}"
        ))
    };

    let cases = [
        (
            "VecCompRest",
            "tenant = :t AND contains(category, :c)",
            function("contains"),
        ),
        (
            "VecCompRest",
            "tenant = :t AND attribute_type(category, :c)",
            function("attribute_type"),
        ),
        (
            "VecCompRest",
            "tenant = :t AND size(category) > :p",
            function("size"),
        ),
        (
            "VecCompRest",
            "tenant = :t AND price BETWEEN rating AND :hi",
            invalid(
                "The BETWEEN operator bounds must be expression attribute values (:value), not \
                 attribute names",
            ),
        ),
        (
            "VecCompRest",
            "tenant = :t AND price IN (rating, :p)",
            invalid(
                "The IN operator list must contain only expression attribute values (:value), \
                 not attribute names",
            ),
        ),
        (
            "VecCompRest",
            "tenant = :t AND category.deep < :c",
            invalid("SearchConditionExpression cannot have conditions on nested attributes"),
        ),
        (
            "VecCompRest",
            "tenant = :t AND NOT contains(category, :c)",
            function("contains"),
        ),
        (
            "NoSuchTable",
            "tenant = :t AND contains(category, :c)",
            function("contains"),
        ),
        (
            "VecCompRest",
            "tenant = :t AND category = :undefined AND contains(category, :c)",
            invalid(
                "An expression attribute value used in expression is not defined; attribute \
                 value: :undefined",
            ),
        ),
        (
            "NoSuchTable",
            "tenant = :t AND :p BETWEEN :lo AND :hi",
            GENERIC_COMPARATOR.to_string(),
        ),
        (
            "VecCompRest",
            "tenant = :t AND :p IN (:q)",
            GENERIC_COMPARATOR.to_string(),
        ),
    ];
    for (table, expression, expected) in cases {
        assert_eq!(
            filtered_refusal(&storage, table, "filters", expression).await,
            expected,
            "{expression} on {table}"
        );
    }
    assert_eq!(
        filtered_keys(
            &storage,
            "VecCompRest",
            "filters",
            "tenant = :t AND attribute_not_exists(rating)"
        )
        .await
        .len(),
        filtered_keys(&storage, "VecCompRest", "filters", "tenant = :t")
            .await
            .len()
            - filtered_keys(
                &storage,
                "VecCompRest",
                "filters",
                "tenant = :t AND attribute_exists(rating)"
            )
            .await
            .len()
    );
}

/// The two existence functions, which a search condition allows, are held to
/// the rule every other condition is held to: written in another case they
/// are not those functions, and are refused as an invalid function name,
/// named as written. The four functions a search condition refuses are
/// refused by name in any case, as captured. Inferred from the rule's capture
/// on a Scan filter: the existence functions in another case were not sent to
/// SearchVectors. As on a filter, the name is looked at once everything else
/// has passed, so a table that doesn't exist is answered first.
#[tokio::test(flavor = "current_thread")]
async fn an_existence_function_in_another_case_is_refused_by_name() {
    let storage = Storage::memory().unwrap();
    create_filters_fixture(&storage, "VecFnCase").await;
    let invalid = |reason: &str| format!("Invalid SearchConditionExpression: {reason}");
    for name in [
        "ATTRIBUTE_EXISTS",
        "Attribute_Exists",
        "attribute_EXISTS",
        "ATTRIBUTE_NOT_EXISTS",
        "Attribute_Not_Exists",
    ] {
        let expression = format!("tenant = :t AND {name}(rating)");
        assert_eq!(
            filtered_refusal(&storage, "VecFnCase", "filters", &expression).await,
            invalid(&format!("Invalid function name; function: {name}")),
            "{expression}"
        );
        assert!(
            filtered_refusal(&storage, "NoSuchTable", "filters", &expression)
                .await
                .contains("not found"),
            "{expression}"
        );
    }
    assert_eq!(
        filtered_refusal(
            &storage,
            "VecFnCase",
            "filters",
            "tenant = :t AND BEGINS_WITH(category, :c)"
        )
        .await,
        invalid("The function is not allowed in a search condition; function: begins_with")
    );
    // Written in lower case, both still run.
    for expression in [
        "tenant = :t AND attribute_exists(rating)",
        "tenant = :t AND attribute_not_exists(rating)",
    ] {
        filtered_keys(&storage, "VecFnCase", "filters", expression).await;
    }
}

/// A comparison needs exactly one attribute: two values, or two attributes,
/// each have their own message.
#[tokio::test(flavor = "current_thread")]
async fn a_comparison_without_exactly_one_attribute_names_what_is_wrong() {
    let storage = Storage::memory().unwrap();
    create_filters_fixture(&storage, "VecOneAttr").await;

    let cases = [
        (
            ":p < :lo",
            "Invalid SearchConditionExpression: Invalid condition in \
             SearchConditionExpression: No attribute names used in a condition",
        ),
        (
            "price < rating AND category = :c",
            "Invalid SearchConditionExpression: Invalid condition in \
             SearchConditionExpression: Multiple attribute names used in one condition",
        ),
    ];
    for (expression, message) in cases {
        assert_eq!(
            filtered_refusal(&storage, "VecOneAttr", "nohash", expression).await,
            message,
            "{expression}"
        );
    }
}

/// `begins_with` is refused by name.
#[tokio::test(flavor = "current_thread")]
async fn begins_with_is_refused_by_name() {
    let storage = Storage::memory().unwrap();
    create_filters_fixture(&storage, "VecBeginsWith").await;

    assert_eq!(
        filtered_refusal(
            &storage,
            "VecBeginsWith",
            "filters",
            "tenant = :t AND begins_with(category, :c)"
        )
        .await,
        "Invalid SearchConditionExpression: The function is not allowed in a search \
         condition; function: begins_with"
    );
}

/// OR, NOT, IN, BETWEEN and `attribute_exists` are allowed on filter
/// attributes beside the HASH equality, and on an index without one, and are
/// applied as stated.
#[tokio::test(flavor = "current_thread")]
async fn other_conditions_on_filter_attributes_are_applied() {
    let storage = Storage::memory().unwrap();
    create_filters_fixture(&storage, "VecFilterTerms").await;

    let cases: [(&str, &str, &[&str]); 8] = [
        (
            "filters",
            "tenant = :t AND price BETWEEN :lo AND :hi",
            &["p2", "p3"],
        ),
        (
            "filters",
            "tenant = :t AND (price > :lo OR rating < :r)",
            &["p1", "p2", "p3", "p4"],
        ),
        (
            "filters",
            "tenant = :t AND (price < :lo OR category = :c)",
            &["p1", "p3", "p4"],
        ),
        ("filters", "tenant = :t AND NOT price > :lo", &["p1"]),
        (
            "filters",
            "tenant = :t AND price IN (:p, :q)",
            &["p2", "p3"],
        ),
        (
            "filters",
            "tenant = :t AND attribute_exists(category)",
            &["p1", "p2", "p3", "p4"],
        ),
        (
            "filters",
            "price BETWEEN :lo AND :hi AND tenant = :t AND NOT category = :c",
            &["p2"],
        ),
        ("nohash", "price BETWEEN :lo AND :hi", &["p2", "p3", "p5"]),
    ];
    for (index, expression, expected) in cases {
        assert_eq!(
            filtered_keys(&storage, "VecFilterTerms", index, expression).await,
            expected,
            "{expression} on {index}"
        );
    }
}

/// An item without a filter attribute fails `=` and passes `<>`, whether the
/// condition is joined to the rest by AND or sits inside NOT or OR, so
/// `category <> :c` and `NOT category = :c` keep the same items (captured
/// eu-west-2 and us-west-2, 2 December 2026, on items without the attribute).
#[tokio::test(flavor = "current_thread")]
async fn an_item_without_a_filter_attribute_meets_each_condition_as_written() {
    let storage = Storage::memory().unwrap();
    create_schema_fixture(&storage, "VecAbsent").await;

    let keys = |expression: &'static str| {
        let storage = &storage;
        async move {
            let resp = search(
                storage,
                json!({
                    "TableName": "VecAbsent", "IndexName": "schema",
                    "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 10,
                    "SearchConditionExpression": expression,
                    "ExpressionAttributeValues": {":t": {"S": "t1"}, ":c": {"S": "c1"}}
                }),
            )
            .await
            .unwrap_or_else(|e| panic!("{expression}: {e}"));
            let mut pks: Vec<String> = scores(&resp).into_iter().map(|(pk, _)| pk).collect();
            pks.sort();
            pks
        }
    };
    assert_eq!(keys("tenant = :t AND category <> :c").await, ["p2", "p4"]);
    assert_eq!(
        keys("tenant = :t AND (category <> :c OR category = :c)").await,
        ["p1", "p2", "p4"]
    );
    assert_eq!(
        keys("tenant = :t AND NOT category = :c").await,
        ["p2", "p4"]
    );
    assert_eq!(
        keys("tenant = :t AND (attribute_exists(category) OR category = :c)").await,
        ["p1", "p2"]
    );
}

const HASH_MISSING: &str =
    "SearchConditionExpression must have all HASH attributes in configured SearchSchema";

/// The comparator answers below were captured in eu-west-2 and us-west-2 on
/// 2026-11-30, identical in both regions and on every repeat, on a table of
/// this shape: a hash-only key, and an index `filters` whose SearchSchema has
/// `tenant` (S) as HASH and `category` (S), `price` (N) and `rating` (N) as
/// INLINE_FILTER elements. `nohash` has the three filter elements and no
/// HASH. Four items in tenant t1 and one, p5, in t2 that would pass every
/// range below, so a result holding it has ignored the HASH attribute.
async fn create_filters_fixture(storage: &Storage, table: &str) {
    let index = |name: &str, schema: serde_json::Value| {
        json!({
            "IndexName": name, "VectorAttribute": {"AttributeName": "embedding"},
            "Dimensions": 3, "DistanceFunction": "COSINE",
            "Projection": {"ProjectionType": "ALL"},
            "SearchSchema": schema
        })
    };
    let filter =
        |name: &str| json!({"AttributeName": name, "SearchSchemaElementType": "INLINE_FILTER"});
    create_table(
        storage,
        json!({
            "TableName": table,
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "tenant", "AttributeType": "S"},
                {"AttributeName": "category", "AttributeType": "S"},
                {"AttributeName": "price", "AttributeType": "N"},
                {"AttributeName": "rating", "AttributeType": "N"}
            ],
            "BillingMode": "PAY_PER_REQUEST",
            "VectorIndexes": [
                index("filters", json!([
                    {"AttributeName": "tenant", "SearchSchemaElementType": "HASH"},
                    filter("category"), filter("price"), filter("rating")
                ])),
                index("nohash", json!([filter("category"), filter("price"), filter("rating")]))
            ]
        }),
    )
    .await;
    for (pk, tenant, category, price, rating, embedding) in [
        ("p1", "t1", "c1", "10", "1", ["1", "0", "0"]),
        ("p2", "t1", "c1", "20", "2", ["0", "1", "0"]),
        ("p3", "t1", "c2", "30", "3", ["0", "0", "1"]),
        ("p4", "t1", "c2", "40", "4", ["0.6", "0.8", "0"]),
        ("p5", "t2", "c1", "20", "2", ["1", "0", "0"]),
    ] {
        put_item(
            storage,
            table,
            json!({
                "pk": {"S": pk}, "tenant": {"S": tenant}, "category": {"S": category},
                "price": {"N": price}, "rating": {"N": rating},
                "embedding": {"L": n_vec(&embedding)}
            }),
        )
        .await;
    }
}

/// A search of `index` under `expression`, with every value the cases use.
fn filtered_search(table: &str, index: &str, expression: &str) -> serde_json::Value {
    let mut values = serde_json::Map::new();
    for (name, value) in [
        (":t", json!({"S": "t1"})),
        (":u", json!({"S": "t2"})),
        (":c", json!({"S": "c2"})),
        (":d", json!({"S": "c0"})),
        (":e", json!({"S": "c9"})),
        (":p", json!({"N": "20"})),
        (":q", json!({"N": "30"})),
        (":lo", json!({"N": "15"})),
        (":hi", json!({"N": "35"})),
        (":r", json!({"N": "4"})),
        (":s", json!({"S": "15"})),
        (":n", json!({"N": "1"})),
    ] {
        // A name that is a prefix of another (`:t` in `:tx`) never occurs in
        // these cases, so a substring test is enough.
        if expression.contains(name) {
            values.insert(name.to_string(), value);
        }
    }
    json!({
        "TableName": table, "IndexName": index,
        "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 10,
        "SearchConditionExpression": expression,
        "ExpressionAttributeValues": values
    })
}

async fn filtered_refusal(storage: &Storage, table: &str, index: &str, expression: &str) -> String {
    search(storage, filtered_search(table, index, expression))
        .await
        .unwrap_err()
        .to_string()
}

/// The keys a search returns, sorted.
async fn filtered_keys(
    storage: &Storage,
    table: &str,
    index: &str,
    expression: &str,
) -> Vec<String> {
    let resp = search(storage, filtered_search(table, index, expression))
        .await
        .unwrap_or_else(|e| panic!("{expression}: {e}"));
    let mut pks: Vec<String> = scores(&resp).into_iter().map(|(pk, _)| pk).collect();
    pks.sort();
    pks
}

/// The HASH attribute takes `=` and nothing else, written either way round,
/// beside an equality on it, ahead of a String filter attribute's range in
/// either order, and inside OR, NOT, IN or BETWEEN.
#[tokio::test(flavor = "current_thread")]
async fn the_hash_attribute_refuses_any_other_operator_however_it_is_written() {
    let storage = Storage::memory().unwrap();
    create_filters_fixture(&storage, "VecHashOnly").await;

    for expression in [
        ":t < tenant",
        "tenant = :t AND tenant < :u",
        "tenant < :u AND tenant = :t",
        "tenant < :t AND category < :c",
        "category < :c AND tenant < :t",
        "price > :lo AND tenant <> :t",
        "tenant = :t OR tenant = :u",
        "NOT tenant = :t",
        "tenant IN (:t, :u)",
        "tenant BETWEEN :t AND :u",
    ] {
        assert_eq!(
            filtered_refusal(&storage, "VecHashOnly", "filters", expression).await,
            HASH_MUST_USE_EQUALS,
            "{expression}"
        );
    }
}

/// A condition with no `=` on the HASH attribute is refused for that, whatever
/// else it compares, including a String filter attribute's range. With no
/// condition at all the message is the one captured on 2026-08-11.
#[tokio::test(flavor = "current_thread")]
async fn a_condition_without_the_hash_equality_is_refused_whatever_else_it_compares() {
    let storage = Storage::memory().unwrap();
    create_filters_fixture(&storage, "VecNoHash").await;

    for expression in [
        "category < :c",
        ":c < category",
        "category = :c",
        "price > :lo AND rating < :r",
        "rating < :r AND price > :lo",
    ] {
        assert_eq!(
            filtered_refusal(&storage, "VecNoHash", "filters", expression).await,
            HASH_MISSING,
            "{expression}"
        );
    }
}

/// A range operator on a String filter attribute is refused naming the first
/// such operator in the order written, as written, beside an equality on it
/// and beside a Number attribute's range, in either order. On an index with
/// no HASH element the same message applies. BETWEEN is a range too. `<>` is
/// allowed.
#[tokio::test(flavor = "current_thread")]
async fn a_range_on_a_string_filter_attribute_names_the_first_operator_as_written() {
    let storage = Storage::memory().unwrap();
    create_filters_fixture(&storage, "VecStringRange").await;

    let number_only = |operator: &str| {
        format!(
            "SearchConditionExpression allows this operator only on Number (N) attributes; \
             operator: {operator}, attribute: category, attribute type: S"
        )
    };
    let cases = [
        ("filters", "tenant = :t AND :c < category", "<"),
        (
            "filters",
            "tenant = :t AND category < :c AND category > :d",
            "<",
        ),
        (
            "filters",
            "tenant = :t AND category > :d AND category < :c",
            ">",
        ),
        (
            "filters",
            "tenant = :t AND category <= :c AND category >= :d",
            "<=",
        ),
        (
            "filters",
            "tenant = :t AND category = :c AND category < :e",
            "<",
        ),
        (
            "filters",
            "tenant = :t AND category < :e AND category = :c",
            "<",
        ),
        (
            "filters",
            "tenant = :t AND category < :c AND price > :lo",
            "<",
        ),
        (
            "filters",
            "tenant = :t AND price > :lo AND category < :c",
            "<",
        ),
        ("filters", ":t = tenant AND :c < category", "<"),
        ("nohash", "category < :c AND price > :lo", "<"),
        ("nohash", "price > :lo AND category < :c", "<"),
        ("nohash", ":c < category", "<"),
        (
            "filters",
            "tenant = :t AND category BETWEEN :d AND :c",
            "BETWEEN",
        ),
        (
            "filters",
            "tenant = :t AND price > :lo AND category BETWEEN :d AND :c",
            "BETWEEN",
        ),
    ];
    for (index, expression, operator) in cases {
        assert_eq!(
            filtered_refusal(&storage, "VecStringRange", index, expression).await,
            number_only(operator),
            "{expression} on {index}"
        );
    }
}

/// A Number filter attribute takes range operators freely: two of them, on
/// one attribute or two, in any order, written either way round, and beside
/// an equality on the same attribute. Every comparison applies. `<>` applies
/// on either type.
#[tokio::test(flavor = "current_thread")]
async fn range_comparisons_on_number_filter_attributes_are_applied() {
    let storage = Storage::memory().unwrap();
    create_filters_fixture(&storage, "VecNumberRange").await;

    let cases: [(&str, &str, &[&str]); 13] = [
        (
            "filters",
            "tenant = :t AND price > :lo AND rating < :r",
            &["p2", "p3"],
        ),
        (
            "filters",
            "tenant = :t AND rating < :r AND price > :lo",
            &["p2", "p3"],
        ),
        (
            "filters",
            "price > :lo AND rating < :r AND tenant = :t",
            &["p2", "p3"],
        ),
        (
            "filters",
            "tenant = :t AND price > :lo AND price < :hi",
            &["p2", "p3"],
        ),
        (
            "filters",
            "tenant = :t AND price < :hi AND price > :lo",
            &["p2", "p3"],
        ),
        (
            "filters",
            "tenant = :t AND :lo < price",
            &["p2", "p3", "p4"],
        ),
        ("filters", ":t = tenant AND :p = price", &["p2"]),
        (
            "filters",
            "tenant = :t AND price = :p AND price < :hi",
            &["p2"],
        ),
        (
            "filters",
            "tenant = :t AND price < :hi AND price = :p",
            &["p2"],
        ),
        (
            "filters",
            "tenant = :t AND price >= :p AND price <= :hi",
            &["p2", "p3"],
        ),
        (
            "filters",
            "tenant = :t AND price <> :p",
            &["p1", "p3", "p4"],
        ),
        ("filters", "tenant = :t AND category <> :c", &["p1", "p2"]),
        ("nohash", "price > :lo AND rating < :r", &["p2", "p3", "p5"]),
    ];
    for (index, expression, expected) in cases {
        assert_eq!(
            filtered_keys(&storage, "VecNumberRange", index, expression).await,
            expected,
            "{expression} on {index}"
        );
    }
}

/// A value whose type is not the attribute's declared one is refused on a
/// filter attribute too, under `=` and under a range operator.
#[tokio::test(flavor = "current_thread")]
async fn a_filter_value_of_the_wrong_type_is_refused() {
    let storage = Storage::memory().unwrap();
    create_filters_fixture(&storage, "VecFilterType").await;

    assert_eq!(
        filtered_refusal(
            &storage,
            "VecFilterType",
            "filters",
            "tenant = :t AND price > :s"
        )
        .await,
        "Type of 'price' attribute in SearchConditionExpression (S) does not match type in \
         search schema (N)"
    );
    assert_eq!(
        filtered_refusal(
            &storage,
            "VecFilterType",
            "filters",
            "tenant = :t AND category = :n"
        )
        .await,
        "Type of 'category' attribute in SearchConditionExpression (N) does not match type in \
         search schema (S)"
    );
}

/// An attribute outside the SearchSchema is refused for that beside a valid
/// HASH equality, whatever its operator.
#[tokio::test(flavor = "current_thread")]
async fn a_range_on_an_attribute_outside_the_search_schema_is_refused_for_that() {
    let storage = Storage::memory().unwrap();
    create_filters_fixture(&storage, "VecOutsideRange").await;

    assert_eq!(
        filtered_refusal(
            &storage,
            "VecOutsideRange",
            "filters",
            "tenant = :t AND nosuch < :c"
        )
        .await,
        "SearchConditionExpression must not contain any attributes that is not in \
         SearchSchema. Invalid attribute: nosuch"
    );
}

/// The table, then the index, are settled before any comparator rule, and
/// the vector's dimension before the rules too.
#[tokio::test(flavor = "current_thread")]
async fn a_missing_table_or_index_is_reported_before_the_condition() {
    let storage = Storage::memory().unwrap();
    create_filters_fixture(&storage, "VecMissing").await;

    let broken = [
        "category < :c",
        "tenant < :t",
        "tenant = :t AND tenant < :u",
        "tenant = :t AND category < :c",
        ":c < category",
        "tenant = :t AND nosuch < :c",
        // No capture pairs these with a missing table or index. The index
        // answers them, so they follow the captured shapes above.
        "tenant = :t OR tenant = :u",
        "tenant = :t AND category BETWEEN :d AND :c",
        // Two `=` on one attribute are no longer refused before the table is
        // looked up, as they were on 23 October 2026: the missing table or
        // index is reported first (captured eu-west-2 and us-west-2,
        // 2 December 2026).
        "tenant = :t AND tenant = :u",
        "tenant = :t AND category = :c AND category = :d",
        "tenant = :t AND category = :c AND category = :c",
    ];
    for expression in broken {
        assert_eq!(
            filtered_refusal(&storage, "NoSuchTable", "filters", expression).await,
            "Requested resource not found",
            "{expression}"
        );
        assert_eq!(
            filtered_refusal(&storage, "VecMissing", "no-such-index", expression).await,
            "The table does not have the specified index: no-such-index",
            "{expression}"
        );
    }

    let mut req = filtered_search("VecMissing", "filters", "tenant < :t");
    req["SearchVector"] = n_vec(&["1", "0"]);
    assert_eq!(
        search(&storage, req).await.unwrap_err().to_string(),
        "Input search vector dimension 2 does not match vector index dimension 3"
    );
}

/// A request built in Rust, without serde, meets the same rules and the same
/// evaluation as one decoded from a body.
#[tokio::test(flavor = "current_thread")]
async fn a_request_built_in_rust_meets_the_same_comparator_rules() {
    use dynoxide::types::AttributeValue;
    use std::collections::HashMap;

    let storage = Storage::memory().unwrap();
    create_filters_fixture(&storage, "VecTyped").await;

    let request = |expression: &str, values: &[(&str, AttributeValue)]| SearchVectorsRequest {
        table_name: "VecTyped".to_string(),
        index_name: "filters".to_string(),
        search_vector: n_vec_values(&["1", "0", "0"]),
        top_k: 10,
        search_condition_expression: Some(expression.to_string()),
        expression_attribute_values: Some(
            values
                .iter()
                .map(|(k, v)| (k.to_string(), v.clone()))
                .collect::<HashMap<_, _>>(),
        ),
        ..Default::default()
    };
    let lifecycle = VectorIndexLifecycle::new();

    let t1 = AttributeValue::S("t1".to_string());
    let resp = dynoxide::actions::search_vectors::execute(
        &storage,
        request(
            "tenant = :t AND :lo < price",
            &[
                (":t", t1.clone()),
                (":lo", AttributeValue::N("15".to_string())),
            ],
        ),
        &lifecycle,
    )
    .await
    .unwrap();
    let mut pks: Vec<String> = scores(&resp).into_iter().map(|(pk, _)| pk).collect();
    pks.sort();
    assert_eq!(pks, ["p2", "p3", "p4"]);

    let err = dynoxide::actions::search_vectors::execute(
        &storage,
        request(":t < tenant", &[(":t", t1)]),
        &lifecycle,
    )
    .await
    .unwrap_err();
    assert_eq!(err.to_string(), HASH_MUST_USE_EQUALS);
}

/// Faults the handler finds before it has the index are reported ahead of the
/// comparator rules: an unused value (captured on a missing table and index,
/// 2026-11-30), a nested path, an undefined value and a faulty
/// ProjectionExpression. A second `=` on a filter attribute is no such fault
/// (captured eu-west-2 and us-west-2, 2 December 2026), so the HASH rule
/// answers that request.
#[tokio::test(flavor = "current_thread")]
async fn a_comparison_the_index_refuses_gives_way_to_a_fault_found_before_the_index() {
    let storage = Storage::memory().unwrap();
    create_number_filter_fixture(&storage, "VecHeld").await;

    let cases = [
        (
            "tenant = :t AND category < :c",
            json!({"ExpressionAttributeValues": {":unused": {"S": "x"}}}),
            "Value provided in ExpressionAttributeValues unused in expressions: keys: {:unused}",
        ),
        (
            "tenant < :t AND category = :c AND category = :c",
            json!({}),
            HASH_MUST_USE_EQUALS,
        ),
        (
            "tenant < :t AND category.part = :c",
            json!({}),
            "Invalid SearchConditionExpression: SearchConditionExpression cannot have conditions \
             on nested attributes",
        ),
        (
            "tenant < :t AND category = :undefined",
            json!({}),
            "Invalid SearchConditionExpression: An expression attribute value used in expression \
             is not defined; attribute value: :undefined",
        ),
        (
            "tenant < :undefined",
            json!({}),
            "Invalid SearchConditionExpression: An expression attribute value used in expression \
             is not defined; attribute value: :undefined",
        ),
        (
            "tenant < :t",
            json!({"ProjectionExpression": ""}),
            "Invalid ProjectionExpression: The expression can not be empty;",
        ),
    ];
    for (expression, patch, expected) in cases {
        assert_eq!(
            comparator_refusal(&storage, "VecHeld", "schema", expression, &patch).await,
            expected,
            "{expression} with {patch}"
        );
    }
}

/// Inside an index's build window every comparator rule gives way to the
/// build-window refusal, which comes with the index. Once the window has
/// passed the rule's own message is given.
#[tokio::test(flavor = "current_thread")]
async fn a_comparison_the_index_refuses_gives_way_to_the_build_window() {
    let clock = ManualClock::new(ARMED);
    let storage = Storage::memory().unwrap().with_clock(clock.arc());
    let lifecycle = VectorIndexLifecycle::new();
    create_table(
        &storage,
        json!({
            "TableName": "VecBuilding",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST"
        }),
    )
    .await;
    let update: dynoxide::actions::update_table::UpdateTableRequest =
        serde_json::from_value(json!({
            "TableName": "VecBuilding",
            "AttributeDefinitions": [
                {"AttributeName": "tenant", "AttributeType": "S"},
                {"AttributeName": "category", "AttributeType": "S"},
                {"AttributeName": "price", "AttributeType": "N"},
                {"AttributeName": "digest", "AttributeType": "B"}
            ],
            "VectorIndexUpdates": [{"Create": {
                "IndexName": "schema", "VectorAttribute": {"AttributeName": "embedding"},
                "Dimensions": 3, "DistanceFunction": "COSINE",
                "Projection": {"ProjectionType": "ALL"},
                "SearchSchema": comparator_search_schema()
            }}]
        }))
        .unwrap();
    dynoxide::actions::update_table::execute(&storage, update, &lifecycle)
        .await
        .unwrap();

    let refusal = |expression: &'static str| {
        let req = comparator_search("VecBuilding", "schema", expression, &json!({}));
        let (storage, lifecycle) = (&storage, &lifecycle);
        async move {
            search_with(storage, lifecycle, req)
                .await
                .unwrap_err()
                .to_string()
        }
    };
    for expression in [
        "tenant < :t",
        "tenant = :t AND category < :c",
        "category < :c",
    ] {
        assert_eq!(
            refusal(expression).await,
            "Cannot search backfilling vector index: schema",
            "{expression}"
        );
    }

    advance_past_the_window(&clock);
    assert_eq!(refusal("tenant < :t").await, HASH_MUST_USE_EQUALS);
    assert_eq!(refusal("category < :c").await, HASH_MISSING);
}

#[tokio::test(flavor = "current_thread")]
async fn condition_attribute_outside_the_search_schema_rejects() {
    let storage = Storage::memory().unwrap();
    create_schema_fixture(&storage, "VecOutside").await;

    // The message preserves AWS's own grammar exactly as captured.
    let err = search(
        &storage,
        json!({
            "TableName": "VecOutside", "IndexName": "plain",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 1,
            "SearchConditionExpression": "tenant = :t",
            "ExpressionAttributeValues": {":t": {"S": "t1"}}
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(
        err.to_string(),
        "SearchConditionExpression must not contain any attributes that is not in \
         SearchSchema. Invalid attribute: tenant"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn inline_filter_equality_narrows_and_absent_attributes_exclude() {
    let storage = Storage::memory().unwrap();
    create_schema_fixture(&storage, "VecFilter").await;

    // Only p1 carries tenant t1 with category c1; p4 (t1, category absent)
    // is excluded by the filter.
    let resp = search(
        &storage,
        json!({
            "TableName": "VecFilter", "IndexName": "schema",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 10,
            "SearchConditionExpression": "tenant = :t AND category = :c",
            "ExpressionAttributeValues": {":t": {"S": "t1"}, ":c": {"S": "c1"}}
        }),
    )
    .await
    .unwrap();
    let pks: Vec<String> = scores(&resp).into_iter().map(|(pk, _)| pk).collect();
    assert_eq!(pks, ["p1"]);
}

// ---------------------------------------------------------------------------
// Query-vector validation
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "current_thread")]
async fn dimension_mismatch_rejects_with_both_dimensions_interpolated() {
    let storage = Storage::memory().unwrap();
    create_distance_fixture(&storage, "VecDims").await;

    let err = search(
        &storage,
        json!({
            "TableName": "VecDims", "IndexName": "cosine",
            "SearchVector": n_vec(&["1", "0"]), "TopK": 1
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(
        err.to_string(),
        "Input search vector dimension 2 does not match vector index dimension 3"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn invalid_search_vector_elements_reject_with_the_captured_string() {
    let expected = "Search vector contains invalid values. All values in the search vector \
                    must be a 32-bit floating-point number attribute";

    // An out-of-f32-range element (captured 2026-08-12). The vector is checked
    // before the table is looked up (captured eu-west-2 and us-east-1, 23
    // October 2026), so a decoded request never reaches it.
    let err = request_model_error(serde_json::from_value(json!({
        "TableName": "VecBad", "IndexName": "cosine",
        "SearchVector": [{"N": "1E+39"}, {"N": "0"}, {"N": "0"}], "TopK": 1
    })));
    assert_eq!(err, expected);

    // An L-wrapped vector (captured 2026-08-11): the element check fires
    // before the dimension check even though the count also mismatches.
    let err = request_model_error(serde_json::from_value(json!({
        "TableName": "VecBad", "IndexName": "cosine",
        "SearchVector": [{"L": n_vec(&["1", "0", "0"])}], "TopK": 1
    })));
    assert_eq!(err, expected);

    // A request built in Rust meets the same check, before the table is
    // looked up.
    let storage = Storage::memory().unwrap();
    for search_vector in [
        n_vec_values(&["1E+39", "0", "0"]),
        vec![dynoxide::types::AttributeValue::S("1".to_string())],
    ] {
        let err = dynoxide::actions::search_vectors::execute(
            &storage,
            SearchVectorsRequest {
                table_name: "Absent".to_string(),
                index_name: "cosine".to_string(),
                search_vector,
                top_k: 1,
                ..Default::default()
            },
            &VectorIndexLifecycle::new(),
        )
        .await
        .unwrap_err();
        assert_eq!(err.to_string(), expected);
    }
}

// ---------------------------------------------------------------------------
// Projection: the vector attribute is excluded by default and returned only
// when requested AND projected (captured)
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "current_thread")]
async fn vector_attribute_is_absent_by_default_and_projected_on_request() {
    let storage = Storage::memory().unwrap();
    create_distance_fixture(&storage, "VecProj").await;

    // Default: item keys only, no embedding.
    let resp = search(
        &storage,
        json!({
            "TableName": "VecProj", "IndexName": "cosine",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 1
        }),
    )
    .await
    .unwrap();
    let item = &resp.search_results[0].item;
    let mut keys: Vec<&str> = item.keys().map(|k| k.as_str()).collect();
    keys.sort();
    assert_eq!(keys, ["label", "pk"]);

    // Requested and projected (ALL): the index hands back its own f32 copy,
    // serialised shortest-decimal, so "1" comes back as "1.0".
    let resp = search(
        &storage,
        json!({
            "TableName": "VecProj", "IndexName": "cosine",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 1,
            "ProjectionExpression": "pk, embedding"
        }),
    )
    .await
    .unwrap();
    let item = &resp.search_results[0].item;
    let embedding = match item.get("embedding") {
        Some(dynoxide::types::AttributeValue::L(l)) => l,
        other => panic!("expected projected embedding list, got {other:?}"),
    };
    let ns: Vec<&str> = embedding
        .iter()
        .map(|v| match v {
            dynoxide::types::AttributeValue::N(n) => n.as_str(),
            other => panic!("expected N element, got {other:?}"),
        })
        .collect();
    assert_eq!(ns, ["1.0", "0.0", "0.0"]);
}

/// A ProjectionExpression naming the vector returns it from a KEYS_ONLY or
/// INCLUDE index that doesn't project it, as the index's f32 copy (captured
/// eu-west-2 and us-west-2, 2026-11-30, at 128, 256 and 1,024 dimensions).
#[tokio::test(flavor = "current_thread")]
async fn a_projection_naming_the_vector_returns_it_whatever_the_index_projects() {
    let storage = Storage::memory().unwrap();
    create_table(
        &storage,
        json!({
            "TableName": "VecKeys",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST",
            "VectorIndexes": [
                {"IndexName": "keysonly", "VectorAttribute": {"AttributeName": "embedding"},
                 "Dimensions": 3, "DistanceFunction": "COSINE",
                 "Projection": {"ProjectionType": "KEYS_ONLY"}},
                {"IndexName": "with-vec", "VectorAttribute": {"AttributeName": "embedding"},
                 "Dimensions": 3, "DistanceFunction": "COSINE",
                 "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": ["embedding"]}},
                {"IndexName": "other", "VectorAttribute": {"AttributeName": "embedding"},
                 "Dimensions": 3, "DistanceFunction": "COSINE",
                 "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": ["note"]}}
            ]
        }),
    )
    .await;
    put_item(
        &storage,
        "VecKeys",
        json!({
            "pk": {"S": "a"}, "note": {"S": "n"},
            "embedding": {"L": n_vec(&["1", "0.1", "0"])}
        }),
    )
    .await;

    // Neither KEYS_ONLY nor an INCLUDE of something else projects the vector,
    // and both return it when asked.
    for index in ["keysonly", "other"] {
        let resp = search(
            &storage,
            json!({
                "TableName": "VecKeys", "IndexName": index,
                "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 1,
                "ProjectionExpression": "pk, embedding"
            }),
        )
        .await
        .unwrap();
        let item = &resp.search_results[0].item;
        assert_eq!(item.len(), 2, "{index}: {item:?}");
        let ns: Vec<&str> = match item.get("embedding") {
            Some(dynoxide::types::AttributeValue::L(values)) => values
                .iter()
                .map(|v| match v {
                    dynoxide::types::AttributeValue::N(n) => n.as_str(),
                    other => panic!("{index}: {other:?}"),
                })
                .collect(),
            other => panic!("{index}: {other:?}"),
        };
        assert_eq!(ns, ["1.0", "0.1", "0.0"], "{index}");

        // Without the projection it stays out, as on every index.
        let resp = search(
            &storage,
            json!({
                "TableName": "VecKeys", "IndexName": index,
                "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 1
            }),
        )
        .await
        .unwrap();
        assert!(
            !resp.search_results[0].item.contains_key("embedding"),
            "{index}"
        );
    }

    // INCLUDE naming the vector attribute: requested and projected.
    let resp = search(
        &storage,
        json!({
            "TableName": "VecKeys", "IndexName": "with-vec",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 1,
            "ProjectionExpression": "pk, embedding"
        }),
    )
    .await
    .unwrap();
    assert!(resp.search_results[0].item.contains_key("embedding"));
}

// ---------------------------------------------------------------------------
// Nonexistent table and index
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "current_thread")]
async fn nonexistent_table_answers_resource_not_found() {
    let storage = Storage::memory().unwrap();

    // The conformance suite's data-plane probe depends on this shape: a real
    // ResourceNotFoundException, not an unsupported-operation fault.
    let err = search(
        &storage,
        json!({
            "TableName": "NoSuchTable", "IndexName": "no-such-index",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 1
        }),
    )
    .await
    .unwrap_err();
    assert!(matches!(
        err,
        dynoxide::DynoxideError::ResourceNotFoundException(_)
    ));
    assert_eq!(err.to_string(), "Requested resource not found");
}

#[tokio::test(flavor = "current_thread")]
async fn nonexistent_index_answers_the_captured_message() {
    let storage = Storage::memory().unwrap();
    create_distance_fixture(&storage, "VecNoIx").await;

    let err = search(
        &storage,
        json!({
            "TableName": "VecNoIx", "IndexName": "absent",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 1
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(
        err.to_string(),
        "The table does not have the specified index: absent"
    );
}

// ---------------------------------------------------------------------------
// Expression attribute bookkeeping follows the Query family (uncaptured for
// this operation)
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "current_thread")]
async fn expression_attribute_values_without_expressions_reject() {
    let storage = Storage::memory().unwrap();
    create_distance_fixture(&storage, "VecEav").await;

    let err = search(
        &storage,
        json!({
            "TableName": "VecEav", "IndexName": "cosine",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 1,
            "ExpressionAttributeValues": {":t": {"S": "t1"}}
        }),
    )
    .await
    .unwrap_err();
    // Bare, with nothing after it (captured eu-west-2 and us-east-1, 23
    // October 2026).
    assert_eq!(
        err.to_string(),
        "ExpressionAttributeValues can only be specified when using expressions"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn unused_expression_attribute_values_reject() {
    let storage = Storage::memory().unwrap();
    create_schema_fixture(&storage, "VecUnused").await;

    let err = search(
        &storage,
        json!({
            "TableName": "VecUnused", "IndexName": "schema",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 1,
            "SearchConditionExpression": "tenant = :t",
            "ExpressionAttributeValues": {":t": {"S": "t1"}, ":spare": {"S": "x"}}
        }),
    )
    .await
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("Value provided in ExpressionAttributeValues unused in expressions"),
        "got: {err}"
    );
}

// ---------------------------------------------------------------------------
// Scoring precision: f64 accumulation saturated to the f32 range (captured
// 2026-08-13, byte-identical in eu-west-2 and us-east-1)
// ---------------------------------------------------------------------------

/// A table with one two-dimensional index named `vix` using the given
/// distance function.
async fn create_two_dim_fixture(storage: &Storage, table: &str, distance: &str) {
    create_table(
        storage,
        json!({
            "TableName": table,
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST",
            "VectorIndexes": [
                {"IndexName": "vix", "VectorAttribute": {"AttributeName": "embedding"},
                 "Dimensions": 2, "DistanceFunction": distance,
                 "Projection": {"ProjectionType": "ALL"}}
            ]
        }),
    )
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn dot_product_overflowing_products_cancel_to_exactly_zero() {
    let storage = Storage::memory().unwrap();
    create_two_dim_fixture(&storage, "VecDotOvf", "DOT_PRODUCT").await;
    put_item(
        &storage,
        "VecDotOvf",
        json!({"pk": {"S": "a"}, "embedding": {"L": n_vec(&["3.4e38", "-3.4e38"])}}),
    )
    .await;

    // Each product overflows f32 but the f64 accumulation cancels them
    // exactly; a naive f32 sum would report NaN (captured 2026-08-13).
    let resp = search(
        &storage,
        json!({
            "TableName": "VecDotOvf", "IndexName": "vix",
            "SearchVector": n_vec(&["3.4e38", "3.4e38"]), "TopK": 1
        }),
    )
    .await
    .unwrap();
    assert_eq!(scores(&resp), vec![("a".to_string(), 0.0)]);
}

#[tokio::test(flavor = "current_thread")]
async fn euclidean_overflowing_distance_saturates_to_f32_max() {
    let storage = Storage::memory().unwrap();
    create_two_dim_fixture(&storage, "VecEucOvf", "EUCLIDEAN").await;
    put_item(
        &storage,
        "VecEucOvf",
        json!({"pk": {"S": "a"}, "embedding": {"L": n_vec(&["-3.4e38", "0"])}}),
    )
    .await;

    // The difference overflows the f32 range, so the final score saturates
    // to exactly f32::MAX rather than reporting infinity (captured
    // 2026-08-13: exactly 3.4028234663852886e+38).
    let resp = search(
        &storage,
        json!({
            "TableName": "VecEucOvf", "IndexName": "vix",
            "SearchVector": n_vec(&["3.4e38", "0"]), "TopK": 1
        }),
    )
    .await
    .unwrap();
    let got = scores(&resp);
    assert_eq!(got, vec![("a".to_string(), f64::from(f32::MAX))]);
    assert_eq!(got[0].1, 3.4028234663852886e38);
}

#[tokio::test(flavor = "current_thread")]
async fn cosine_underflowing_self_match_scores_exactly_zero() {
    let storage = Storage::memory().unwrap();
    create_two_dim_fixture(&storage, "VecCosUdf", "COSINE").await;
    put_item(
        &storage,
        "VecCosUdf",
        json!({"pk": {"S": "tiny"}, "embedding": {"L": n_vec(&["1e-23", "0"])}}),
    )
    .await;

    // The f32 square of 1e-23 flushes to zero, but the f64 accumulation
    // keeps the magnitude nonzero, so the self-match scores 0.0 instead of
    // wrongly tripping the zero-magnitude branch's 1.0 (captured
    // 2026-08-13). The true-zero-vector case stays pinned at 1.0 by
    // cosine_zero_vectors_score_exactly_one_on_either_side.
    let resp = search(
        &storage,
        json!({
            "TableName": "VecCosUdf", "IndexName": "vix",
            "SearchVector": n_vec(&["1e-23", "0"]), "TopK": 1
        }),
    )
    .await
    .unwrap();
    assert_eq!(scores(&resp), vec![("tiny".to_string(), 0.0)]);
}

// ---------------------------------------------------------------------------
// HASH operand validation (captured 2026-08-13, byte-identical in eu-west-2
// and us-east-1) and the remaining uncaptured match-nothing shapes
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "current_thread")]
async fn empty_string_hash_operand_rejects_with_the_key_suffix() {
    let storage = Storage::memory().unwrap();
    create_schema_fixture(&storage, "VecEmptyKey").await;

    // A "Key:" suffix, distinct from the write path's IndexName/IndexKey
    // form (captured 2026-08-13).
    let err = search(
        &storage,
        json!({
            "TableName": "VecEmptyKey", "IndexName": "schema",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 1,
            "SearchConditionExpression": "tenant = :t",
            "ExpressionAttributeValues": {":t": {"S": ""}}
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(
        err.to_string(),
        "One or more parameter values are not valid. The AttributeValue for a key attribute \
         cannot contain an empty string value. Key: tenant"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn type_mismatched_hash_operand_rejects_with_both_types() {
    let storage = Storage::memory().unwrap();
    create_schema_fixture(&storage, "VecTypeMis").await;

    // Captured for an N operand against the declared S (2026-08-13); the
    // BOOL, L, and M letters are uncaptured within the captured format.
    for (operand, letter) in [
        (json!({"N": "1"}), "N"),
        (json!({"BOOL": true}), "BOOL"),
        (json!({"L": [{"S": "t1"}]}), "L"),
        (json!({"M": {"v": {"S": "t1"}}}), "M"),
    ] {
        let err = search(
            &storage,
            json!({
                "TableName": "VecTypeMis", "IndexName": "schema",
                "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 1,
                "SearchConditionExpression": "tenant = :t",
                "ExpressionAttributeValues": {":t": operand}
            }),
        )
        .await
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            format!(
                "Type of 'tenant' attribute in SearchConditionExpression ({letter}) does not \
                 match type in search schema (S)"
            )
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn contradictory_hash_equalities_are_refused_with_the_hash_message() {
    let storage = Storage::memory().unwrap();
    create_schema_fixture(&storage, "VecContra").await;

    // Two equalities on the HASH attribute are refused whatever their values,
    // so this never reaches the scoped load. Matching nothing was the earlier
    // reading and the 2026-08-19 capture retired it. The HASH attribute has a
    // message of its own (captured eu-west-2 and us-west-2, 30 November and
    // 2 December 2026).
    let err = search(
        &storage,
        json!({
            "TableName": "VecContra", "IndexName": "schema",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 10,
            "SearchConditionExpression": "tenant = :a AND tenant = :b",
            "ExpressionAttributeValues": {":a": {"S": "t1"}, ":b": {"S": "t2"}}
        }),
    )
    .await
    .expect_err("one condition on the HASH attribute");
    assert_eq!(
        err.to_string(),
        "SearchConditionExpression must contain only one condition on the HASH attribute; to \
         search more than one HASH value, make one SearchVectors call for each value"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn nested_path_conjunct_is_refused() {
    let storage = Storage::memory().unwrap();
    create_schema_fixture(&storage, "VecNested").await;

    // A nested path is refused rather than quietly matching nothing, so a
    // malformed search cannot be mistaken for an empty one. Matching nothing
    // was the earlier reading and the 2026-08-19 capture retired it.
    let err = search(
        &storage,
        json!({
            "TableName": "VecNested", "IndexName": "schema",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 10,
            "SearchConditionExpression": "tenant = :t AND category.child = :c",
            "ExpressionAttributeValues": {":t": {"S": "t1"}, ":c": {"S": "c1"}}
        }),
    )
    .await
    .expect_err("a nested condition is refused");
    assert_eq!(
        err.to_string(),
        "Invalid SearchConditionExpression: SearchConditionExpression cannot have \
         conditions on nested attributes"
    );
}

// ---------------------------------------------------------------------------
// Expression reference errors carry the operation's prefix
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "current_thread")]
async fn undefined_expression_attribute_value_rejects_with_the_prefix() {
    let storage = Storage::memory().unwrap();
    create_schema_fixture(&storage, "VecNoVal").await;

    let err = search(
        &storage,
        json!({
            "TableName": "VecNoVal", "IndexName": "schema",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 1,
            "SearchConditionExpression": "tenant = :t AND category = :c",
            "ExpressionAttributeValues": {":t": {"S": "t1"}}
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(
        err.to_string(),
        "Invalid SearchConditionExpression: An expression attribute value used in expression \
         is not defined; attribute value: :c"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn reserved_word_in_condition_rejects_with_the_captured_prefix() {
    let storage = Storage::memory().unwrap();
    create_schema_fixture(&storage, "VecReserved").await;

    // Captured 2026-08-13: the reserved-word rejection carries the
    // operation's prefix through the shared condition machinery.
    let err = search(
        &storage,
        json!({
            "TableName": "VecReserved", "IndexName": "schema",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 1,
            "SearchConditionExpression": "bucket = :t",
            "ExpressionAttributeValues": {":t": {"S": "t1"}}
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(
        err.to_string(),
        "Invalid SearchConditionExpression: Attribute name is a reserved keyword; \
         reserved keyword: bucket"
    );
}

// ---------------------------------------------------------------------------
// Numeric spelling normalisation (HASH scope captured 2026-08-13; the
// INLINE_FILTER side goes through the condition machinery's numeric equality)
// ---------------------------------------------------------------------------

/// A table whose index keys its SearchSchema HASH on an N-typed attribute:
/// g1 sits in partition 1, g2 in partition 2.
async fn create_numeric_hash_fixture(storage: &Storage, table: &str) {
    create_table(
        storage,
        json!({
            "TableName": table,
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "grp", "AttributeType": "N"}
            ],
            "BillingMode": "PAY_PER_REQUEST",
            "VectorIndexes": [
                {"IndexName": "schema", "VectorAttribute": {"AttributeName": "embedding"},
                 "Dimensions": 3, "DistanceFunction": "COSINE",
                 "Projection": {"ProjectionType": "ALL"},
                 "SearchSchema": [
                     {"AttributeName": "grp", "SearchSchemaElementType": "HASH"}
                 ]}
            ]
        }),
    )
    .await;
    for (pk, grp) in [("g1", "1"), ("g2", "2")] {
        put_item(
            storage,
            table,
            json!({
                "pk": {"S": pk},
                "grp": {"N": grp},
                "embedding": {"L": n_vec(&["1", "0", "0"])}
            }),
        )
        .await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn numeric_hash_operand_spelling_normalises() {
    let storage = Storage::memory().unwrap();
    create_numeric_hash_fixture(&storage, "VecNumHash").await;

    // {N: "1.0"} matches stored {N: "1"}: the key-string encoding
    // normalises numeric spellings on both sides (captured 2026-08-13).
    let resp = search(
        &storage,
        json!({
            "TableName": "VecNumHash", "IndexName": "schema",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 10,
            "SearchConditionExpression": "grp = :g",
            "ExpressionAttributeValues": {":g": {"N": "1.0"}}
        }),
    )
    .await
    .unwrap();
    let pks: Vec<String> = scores(&resp).into_iter().map(|(pk, _)| pk).collect();
    assert_eq!(pks, ["g1"]);
}

/// A table whose index declares an INLINE_FILTER-only SearchSchema on an
/// N-typed attribute, with no HASH element: a sits at tier 1, b at tier 2,
/// c carries no tier.
async fn create_inline_filter_fixture(storage: &Storage, table: &str) {
    create_table(
        storage,
        json!({
            "TableName": table,
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "tier", "AttributeType": "N"}
            ],
            "BillingMode": "PAY_PER_REQUEST",
            "VectorIndexes": [
                {"IndexName": "filtered", "VectorAttribute": {"AttributeName": "embedding"},
                 "Dimensions": 3, "DistanceFunction": "COSINE",
                 "Projection": {"ProjectionType": "ALL"},
                 "SearchSchema": [
                     {"AttributeName": "tier", "SearchSchemaElementType": "INLINE_FILTER"}
                 ]}
            ]
        }),
    )
    .await;
    for (pk, tier) in [("a", Some("1")), ("b", Some("2")), ("c", None)] {
        let mut item = json!({
            "pk": {"S": pk},
            "embedding": {"L": n_vec(&["1", "0", "0"])}
        });
        if let Some(t) = tier {
            item["tier"] = json!({"N": t});
        }
        put_item(storage, table, item).await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn inline_filter_numeric_equality_normalises_spelling() {
    let storage = Storage::memory().unwrap();
    create_inline_filter_fixture(&storage, "VecIfNum").await;

    // {N: "1.0"} matches stored {N: "1"} through the condition machinery's
    // numeric equality.
    let resp = search(
        &storage,
        json!({
            "TableName": "VecIfNum", "IndexName": "filtered",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 10,
            "SearchConditionExpression": "tier = :r",
            "ExpressionAttributeValues": {":r": {"N": "1.0"}}
        }),
    )
    .await
    .unwrap();
    let pks: Vec<String> = scores(&resp).into_iter().map(|(pk, _)| pk).collect();
    assert_eq!(pks, ["a"]);
}

#[tokio::test(flavor = "current_thread")]
async fn hashless_schema_accepts_a_condition_without_requiring_one() {
    let storage = Storage::memory().unwrap();
    create_inline_filter_fixture(&storage, "VecIfOnly").await;

    // No HASH element, so no mandatory-condition rejection: a search without
    // any condition returns everything, and a filter condition narrows.
    let resp = search(
        &storage,
        json!({
            "TableName": "VecIfOnly", "IndexName": "filtered",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 10
        }),
    )
    .await
    .unwrap();
    assert_eq!(resp.search_results.len(), 3);

    let resp = search(
        &storage,
        json!({
            "TableName": "VecIfOnly", "IndexName": "filtered",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 10,
            "SearchConditionExpression": "tier = :r",
            "ExpressionAttributeValues": {":r": {"N": "2"}}
        }),
    )
    .await
    .unwrap();
    let pks: Vec<String> = scores(&resp).into_iter().map(|(pk, _)| pk).collect();
    assert_eq!(pks, ["b"]);
}

// ---------------------------------------------------------------------------
// Condition shapes: name aliasing, multi-filter AND chains, parentheses
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "current_thread")]
async fn expression_attribute_names_alias_resolves_to_the_hash_attribute() {
    let storage = Storage::memory().unwrap();
    create_schema_fixture(&storage, "VecAlias").await;

    let resp = search(
        &storage,
        json!({
            "TableName": "VecAlias", "IndexName": "schema",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 10,
            "SearchConditionExpression": "#t = :v",
            "ExpressionAttributeNames": {"#t": "tenant"},
            "ExpressionAttributeValues": {":v": {"S": "t1"}}
        }),
    )
    .await
    .unwrap();
    let mut pks: Vec<String> = scores(&resp).into_iter().map(|(pk, _)| pk).collect();
    pks.sort();
    assert_eq!(pks, ["p1", "p2", "p4"]);
}

/// A table whose index chains a HASH element with two INLINE_FILTER elements.
async fn create_multi_filter_fixture(storage: &Storage, table: &str) {
    create_table(
        storage,
        json!({
            "TableName": table,
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "tenant", "AttributeType": "S"},
                {"AttributeName": "category", "AttributeType": "S"},
                {"AttributeName": "tier", "AttributeType": "N"}
            ],
            "BillingMode": "PAY_PER_REQUEST",
            "VectorIndexes": [
                {"IndexName": "schema", "VectorAttribute": {"AttributeName": "embedding"},
                 "Dimensions": 3, "DistanceFunction": "COSINE",
                 "Projection": {"ProjectionType": "ALL"},
                 "SearchSchema": [
                     {"AttributeName": "tenant", "SearchSchemaElementType": "HASH"},
                     {"AttributeName": "category", "SearchSchemaElementType": "INLINE_FILTER"},
                     {"AttributeName": "tier", "SearchSchemaElementType": "INLINE_FILTER"}
                 ]}
            ]
        }),
    )
    .await;
    for (pk, tenant, category, tier) in [
        ("m1", "t1", "c1", "1"),
        ("m2", "t1", "c1", "2"),
        ("m3", "t1", "c2", "1"),
        ("m4", "t2", "c1", "1"),
    ] {
        put_item(
            storage,
            table,
            json!({
                "pk": {"S": pk},
                "tenant": {"S": tenant},
                "category": {"S": category},
                "tier": {"N": tier},
                "embedding": {"L": n_vec(&["1", "0", "0"])}
            }),
        )
        .await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn multi_inline_filter_and_chain_narrows_to_the_intersection() {
    let storage = Storage::memory().unwrap();
    create_multi_filter_fixture(&storage, "VecMulti").await;

    let resp = search(
        &storage,
        json!({
            "TableName": "VecMulti", "IndexName": "schema",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 10,
            "SearchConditionExpression": "tenant = :t AND category = :c AND tier = :r",
            "ExpressionAttributeValues": {
                ":t": {"S": "t1"}, ":c": {"S": "c1"}, ":r": {"N": "1"}
            }
        }),
    )
    .await
    .unwrap();
    let pks: Vec<String> = scores(&resp).into_iter().map(|(pk, _)| pk).collect();
    assert_eq!(pks, ["m1"]);
}

#[tokio::test(flavor = "current_thread")]
async fn parenthesised_and_shape_is_accepted() {
    let storage = Storage::memory().unwrap();
    create_schema_fixture(&storage, "VecParen").await;

    let resp = search(
        &storage,
        json!({
            "TableName": "VecParen", "IndexName": "schema",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 10,
            "SearchConditionExpression": "(tenant = :t AND category = :c)",
            "ExpressionAttributeValues": {":t": {"S": "t1"}, ":c": {"S": "c1"}}
        }),
    )
    .await
    .unwrap();
    let pks: Vec<String> = scores(&resp).into_iter().map(|(pk, _)| pk).collect();
    assert_eq!(pks, ["p1"]);
}

// ---------------------------------------------------------------------------
// Request-model constraints (captured 2026-08-13, byte-identical in
// eu-west-2 and us-east-1: the no-echo forms)
// ---------------------------------------------------------------------------

#[test]
fn short_index_name_rejects_without_a_value_echo() {
    // "Value at", not "Value '<x>' at" (captured 2026-08-13).
    let err = request_model_error(serde_json::from_value(json!({
        "TableName": "T", "IndexName": "ab",
        "SearchVector": [{"N": "1"}], "TopK": 1
    })));
    assert_eq!(
        err,
        "1 validation error detected: Value at 'IndexName' failed to satisfy constraint: \
         Member must have length greater than or equal to 3"
    );
}

#[test]
fn overlong_index_name_rejects_with_the_upper_bound() {
    // The 255 upper bound mirrors the CreateTable family; its wording for
    // this operation is uncaptured beyond the captured no-echo form.
    let err = request_model_error(serde_json::from_value(json!({
        "TableName": "T", "IndexName": "x".repeat(256),
        "SearchVector": [{"N": "1"}], "TopK": 1
    })));
    assert_eq!(
        err,
        "1 validation error detected: Value at 'IndexName' failed to satisfy constraint: \
         Member must have length less than or equal to 255"
    );
}

#[test]
fn empty_search_vector_rejects_without_a_value_echo() {
    let err = request_model_error(serde_json::from_value(json!({
        "TableName": "T", "IndexName": "vix",
        "SearchVector": [], "TopK": 1
    })));
    assert_eq!(
        err,
        "1 validation error detected: Value at 'SearchVector' failed to satisfy constraint: \
         Member must have length greater than or equal to 1"
    );
}

// ---------------------------------------------------------------------------
// TopK shapes that never reach the request model: the i32 field rejects them
// inside serde (captured 2026-08-13 over the wire, where serde_json's
// position suffix is naturally present; `from_value` has no position, so
// these pin the captured message minus the tail)
// ---------------------------------------------------------------------------

#[test]
fn top_k_fractional_rejects_inside_serde_with_the_captured_message_shape() {
    let err = as_read_error(serde_json::from_value::<SearchVectorsRequest>(json!({
        "TableName": "T", "IndexName": "vix",
        "SearchVector": [{"N": "1"}], "TopK": 3.5
    })));
    assert_eq!(err, "invalid type: floating point `3.5`, expected i32");
}

#[test]
fn top_k_out_of_range_floats_reject_without_echoing_saturated_sentinels() {
    for (v, spelled) in [(1e300, "1e+300"), (-1e300, "-1e+300")] {
        let err = as_read_error(serde_json::from_value::<SearchVectorsRequest>(json!({
            "TableName": "T", "IndexName": "vix",
            "SearchVector": [{"N": "1"}], "TopK": v
        })));
        assert_eq!(
            err,
            format!("invalid type: floating point `{spelled}`, expected i32"),
            "no saturated i64/i32 sentinel may leak into the message"
        );
    }
}

// ---------------------------------------------------------------------------
// Response surface and index maintenance end to end
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "current_thread")]
async fn empty_table_search_returns_an_empty_search_results_array() {
    let storage = Storage::memory().unwrap();
    create_two_dim_fixture(&storage, "VecNone", "COSINE").await;

    let resp = search(
        &storage,
        json!({
            "TableName": "VecNone", "IndexName": "vix",
            "SearchVector": n_vec(&["1", "0"]), "TopK": 10
        }),
    )
    .await
    .unwrap();
    assert_eq!(
        serde_json::to_string(&resp).unwrap(),
        r#"{"SearchResults":[]}"#
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_nested_path_in_the_condition_is_rejected_not_silently_empty() {
    // Captured eu-west-2, 2026-08-19: a condition on a nested attribute is
    // refused outright, and the same message covers a HASH element and an
    // INLINE_FILTER one. Answering with an empty result set instead would let
    // a malformed search look like a search that matched nothing.
    let storage = Storage::memory().unwrap();
    create_schema_fixture(&storage, "VecNest").await;

    // Both expressions share one body, so the first leaves #c and :c unused:
    // the nested refusal still comes first (captured eu-west-2 and us-east-1,
    // 23 October 2026).
    for expr in ["#t.deep = :t", "#t = :t AND #c.deep = :c"] {
        let err = search(
            &storage,
            json!({
                "TableName": "VecNest", "IndexName": "schema",
                "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 5,
                "SearchConditionExpression": expr,
                "ExpressionAttributeNames": {"#t": "tenant", "#c": "category"},
                "ExpressionAttributeValues": {":t": {"S": "t1"}, ":c": {"S": "c1"}}
            }),
        )
        .await
        .expect_err("a nested condition is refused");
        assert_eq!(
            err.to_string(),
            "Invalid SearchConditionExpression: SearchConditionExpression cannot have \
             conditions on nested attributes",
            "expression: {expr}"
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn two_conditions_on_the_hash_attribute_are_refused_and_on_a_filter_attribute_applied() {
    // DynamoDB allows one condition on the HASH attribute: two that
    // contradict, two that agree, and a third with a type error among them
    // all give the same message, however they are ordered, so an engine that
    // tries to reconcile two scope values is modelling something the wire
    // never accepts (captured eu-west-2, 2026-08-19, under the message all
    // attributes shared then; the HASH message captured eu-west-2 and
    // us-west-2, 30 November and 2 December 2026). Two `=` on a filter
    // attribute are accepted and both applied (captured eu-west-2 and
    // us-west-2, 2 December 2026).
    let storage = Storage::memory().unwrap();
    create_schema_fixture(&storage, "VecDup").await;

    let cases = [
        (
            json!({":a": {"S": "x"}, ":b": {"S": "y"}}),
            "#t = :a AND #t = :b",
        ),
        (json!({":a": {"S": "t1"}}), "#t = :a AND #t = :a"),
        (
            json!({":a": {"S": "x"}, ":b": {"S": "y"}, ":c": {"N": "1"}}),
            "#t = :a AND #t = :b AND #t = :c",
        ),
        (
            json!({":a": {"S": "x"}, ":b": {"S": "y"}, ":c": {"N": "1"}}),
            "#t = :c AND #t = :a AND #t = :b",
        ),
    ];
    for (values, expr) in cases {
        let err = search(
            &storage,
            json!({
                "TableName": "VecDup", "IndexName": "schema",
                "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 5,
                "SearchConditionExpression": expr,
                "ExpressionAttributeNames": {"#t": "tenant"},
                "ExpressionAttributeValues": values
            }),
        )
        .await
        .expect_err("one condition on the HASH attribute");
        assert_eq!(
            err.to_string(),
            "SearchConditionExpression must contain only one condition on the HASH attribute; \
             to search more than one HASH value, make one SearchVectors call for each value",
            "expression: {expr}"
        );
    }

    for (expr, expected) in [
        ("#t = :a AND category = :b AND category = :b", &["p1"][..]),
        ("category = :a AND #t = :a AND category = :b", &[][..]),
    ] {
        let resp = search(
            &storage,
            json!({
                "TableName": "VecDup", "IndexName": "schema",
                "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 5,
                "SearchConditionExpression": expr,
                "ExpressionAttributeNames": {"#t": "tenant"},
                "ExpressionAttributeValues": {":a": {"S": "t1"}, ":b": {"S": "c1"}}
            }),
        )
        .await
        .unwrap_or_else(|e| panic!("{expr}: {e}"));
        let mut pks: Vec<String> = scores(&resp).into_iter().map(|(pk, _)| pk).collect();
        pks.sort();
        assert_eq!(pks, expected, "expression: {expr}");
    }
}

#[tokio::test(flavor = "current_thread")]
async fn consumed_capacity_reports_request_bytes_alone_under_total_and_indexes() {
    // Captured 2026-08-11, eu-west-2: a search reports VectorSearchRequestBytes
    // and nothing else. No CapacityUnits, no TableName, no Table arm, and the
    // two modes read identically. 1024.0 is the billable floor, which the
    // capture's three-dimensional fixture also reported.
    let storage = Storage::memory().unwrap();
    create_distance_fixture(&storage, "VecCap").await;

    for rcc in ["INDEXES", "TOTAL"] {
        let resp = search(
            &storage,
            json!({
                "TableName": "VecCap", "IndexName": "cosine",
                "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 1,
                "ReturnConsumedCapacity": rcc
            }),
        )
        .await
        .unwrap();
        let body = serde_json::to_value(&resp).unwrap();
        assert_eq!(
            body["ConsumedCapacity"],
            json!({"VectorSearchRequestBytes": 1024.0}),
            "capacity shape under {rcc}"
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn consumed_capacity_is_absent_under_none_and_when_unasked() {
    let storage = Storage::memory().unwrap();
    create_distance_fixture(&storage, "VecCap2").await;

    for rcc in [Some("NONE"), None] {
        let mut req = json!({
            "TableName": "VecCap2", "IndexName": "cosine",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 1
        });
        if let Some(mode) = rcc {
            req["ReturnConsumedCapacity"] = json!(mode);
        }
        let resp = search(&storage, req).await.unwrap();
        let body = serde_json::to_string(&resp).unwrap();
        assert!(
            !body.contains("ConsumedCapacity"),
            "unexpected capacity under {rcc:?}: {body}"
        );
    }
}

/// A one-index table whose entries each add 575 bytes to a search's figure:
/// 66 for the result, 6 for `pk` and 503 for the 500-byte blob. Two of them
/// clear the 1KB floor, so a capacity assertion over two or more results can
/// tell one sizing model from another. `entries` is how many the index holds.
async fn create_above_floor_fixture(storage: &Storage, table: &str, entries: usize) {
    create_table(
        storage,
        json!({
            "TableName": table,
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST",
            "VectorIndexes": [
                {"IndexName": "vix", "VectorAttribute": {"AttributeName": "embedding"},
                 "Dimensions": 3, "DistanceFunction": "COSINE",
                 "Projection": {"ProjectionType": "ALL"}}
            ]
        }),
    )
    .await;
    for i in 0..entries {
        put_item(
            storage,
            table,
            json!({
                "pk": {"S": format!("k{i:03}")},
                "blob": {"S": "x".repeat(500)},
                "embedding": {"L": n_vec(&["1", "0", "0"])}
            }),
        )
        .await;
    }
}

/// The figure a search reports when asked for capacity.
async fn search_bytes(storage: &Storage, table: &str, index: &str, req: serde_json::Value) -> f64 {
    let mut req = req;
    req["TableName"] = json!(table);
    req["IndexName"] = json!(index);
    req["ReturnConsumedCapacity"] = json!("TOTAL");
    let resp = search(storage, req).await.unwrap();
    serde_json::to_value(&resp).unwrap()["ConsumedCapacity"]["VectorSearchRequestBytes"]
        .as_f64()
        .expect("a search asked for capacity reports it")
}

/// A 128-dimension vector: 1.0, then `second`, then zeros.
fn wide_vec(second: &str) -> serde_json::Value {
    let mut elements = vec!["0.0".to_string(); 128];
    elements[0] = "1.0".to_string();
    elements[1] = second.to_string();
    json!(elements.iter().map(|n| json!({"N": n})).collect::<Vec<_>>())
}

/// 25 items, `v0` to `v24`, each holding a 4-dimension vector indexed by
/// `idx-small` and a 128-dimension one indexed by `idx-big`.
async fn create_two_width_fixture(storage: &Storage, table: &str) {
    create_table(
        storage,
        json!({
            "TableName": table,
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST",
            "VectorIndexes": [
                {"IndexName": "idx-small", "VectorAttribute": {"AttributeName": "emb_small"},
                 "Dimensions": 4, "DistanceFunction": "COSINE",
                 "Projection": {"ProjectionType": "ALL"}},
                {"IndexName": "idx-big", "VectorAttribute": {"AttributeName": "emb_big"},
                 "Dimensions": 128, "DistanceFunction": "COSINE",
                 "Projection": {"ProjectionType": "ALL"}}
            ]
        }),
    )
    .await;
    for i in 0..25 {
        put_item(
            storage,
            table,
            json!({
                "pk": {"S": format!("v{i}")},
                "emb_small": {"L": n_vec(&["1.0", "0.0", "0.0", "0.0"])},
                "emb_big": {"L": wide_vec(&format!("{}", f64::from(i) * 0.001))}
            }),
        )
        .await;
    }
}

/// What DynamoDB's figure was seen to do in eu-west-2 on 2026-11-29, over 25
/// items each holding a 4-dimension and a 128-dimension vector, one index on
/// each:
///
/// - A TopK of 1 on the 4-dimension index reports exactly 1024.0, the floor,
///   under TOTAL and under INDEXES. The figure is not a sum over the entries
///   the index holds: 25 of these come to several times the floor.
/// - On the 128-dimension index a TopK of 25 reports more than a TopK of 1.
///
/// DynamoDB also reported more for a ProjectionExpression that returns the
/// vector attribute than for one that does not, at a TopK of 1:
/// `search_capacity_counts_the_vector_only_when_a_result_carries_it` pins that.
#[tokio::test(flavor = "current_thread")]
async fn search_capacity_sits_on_the_floor_for_one_small_result_and_grows_with_top_k() {
    let storage = Storage::memory().unwrap();
    create_two_width_fixture(&storage, "VecScale").await;
    let small = n_vec(&["1.0", "0.0", "0.0", "0.0"]);

    for rcc in ["TOTAL", "INDEXES"] {
        let resp = search(
            &storage,
            json!({
                "TableName": "VecScale", "IndexName": "idx-small",
                "SearchVector": small, "TopK": 1, "ReturnConsumedCapacity": rcc
            }),
        )
        .await
        .unwrap();
        assert_eq!(resp.search_results.len(), 1);
        assert_eq!(
            serde_json::to_value(&resp).unwrap()["ConsumedCapacity"],
            json!({"VectorSearchRequestBytes": 1024.0}),
            "one small result under {rcc}"
        );
    }

    let query_big = wide_vec("0.0");
    let top_1 = search_bytes(
        &storage,
        "VecScale",
        "idx-big",
        json!({"SearchVector": query_big, "TopK": 1}),
    )
    .await;
    let top_25 = search_bytes(
        &storage,
        "VecScale",
        "idx-big",
        json!({"SearchVector": query_big, "TopK": 25}),
    )
    .await;
    assert!(
        top_25 > top_1,
        "TopK 25 reported {top_25}, not more than TopK 1's {top_1}"
    );
}

/// Each result adds 66 bytes and its stored entry: here `pk` (4 bytes, plus 2)
/// and `blob` (500 bytes, plus 3), 575 in all. The terms are DynamoDB's,
/// captured exactly in eu-west-2 and us-west-2 on 2026-11-30. The absolute
/// figures also carry the fixed part, 28 bytes per dimension, which is
/// Dynoxide's choice: DynamoDB's moves between 18 and 32 bytes per dimension
/// from one search to the next. One result plus 84 is under the floor; a TopK
/// past the three entries held returns, and counts, three.
#[tokio::test(flavor = "current_thread")]
async fn search_capacity_adds_each_results_stored_entry() {
    let storage = Storage::memory().unwrap();
    create_above_floor_fixture(&storage, "VecAbove", 3).await;

    let mut seen = Vec::new();
    for top_k in [1, 2, 3, 10] {
        seen.push(
            search_bytes(
                &storage,
                "VecAbove",
                "vix",
                json!({"SearchVector": n_vec(&["1", "0", "0"]), "TopK": top_k}),
            )
            .await,
        );
    }
    assert_eq!(seen, [1024.0, 1234.0, 1809.0, 1809.0]);
    assert_eq!(seen[2] - seen[1], 66.0 + 6.0 + 503.0);
}

/// The figure does not move with how many entries the index holds: 5 to 100
/// items added nothing in the 2026-11-30 captures. Two results are asked for
/// so the figure clears the floor: on the floor the assertion would hold for
/// any model.
#[tokio::test(flavor = "current_thread")]
async fn search_capacity_does_not_grow_with_the_number_of_entries_held() {
    let storage = Storage::memory().unwrap();
    create_above_floor_fixture(&storage, "VecHeld3", 3).await;
    create_above_floor_fixture(&storage, "VecHeld6", 6).await;

    let mut figures = Vec::new();
    for table in ["VecHeld3", "VecHeld6"] {
        figures.push(
            search_bytes(
                &storage,
                table,
                "vix",
                json!({"SearchVector": n_vec(&["1", "0", "0"]), "TopK": 2}),
            )
            .await,
        );
    }
    assert_eq!(figures, [1234.0, 1234.0]);
}

/// A ProjectionExpression that leaves stored attributes out doesn't lower the
/// figure, and one that returns the vector adds `4 x Dimensions + 1` for each
/// result carrying it: 513 at 128 dimensions (captured eu-west-2 and
/// us-west-2, 2026-11-30, and the direction in eu-west-2 on 2026-11-29). With
/// no ProjectionExpression the vector is neither returned nor counted.
#[tokio::test(flavor = "current_thread")]
async fn search_capacity_counts_the_vector_only_when_a_result_carries_it() {
    let storage = Storage::memory().unwrap();
    create_two_width_fixture(&storage, "VecProjected").await;

    for top_k in [1, 25] {
        let mut figures = Vec::new();
        for projection in [None, Some("pk"), Some("pk, emb_big")] {
            let mut req = json!({"SearchVector": wide_vec("0.0"), "TopK": top_k});
            if let Some(projection) = projection {
                req["ProjectionExpression"] = json!(projection);
            }
            figures.push(search_bytes(&storage, "VecProjected", "idx-big", req).await);
        }
        assert_eq!(figures[0], figures[1], "TopK {top_k}");
        assert_eq!(
            figures[2] - figures[1],
            513.0 * f64::from(top_k),
            "TopK {top_k}"
        );
    }
}

/// A KEYS_ONLY index returns the vector when a ProjectionExpression names it,
/// and counts it as any index does: 513 at 128 dimensions (captured
/// eu-west-2 and us-west-2, 2026-11-30).
#[tokio::test(flavor = "current_thread")]
async fn search_capacity_counts_the_vector_a_keys_only_index_returns() {
    let storage = Storage::memory().unwrap();
    create_table(
        &storage,
        json!({
            "TableName": "VecKeysOnly",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST",
            "VectorIndexes": [
                {"IndexName": "keys", "VectorAttribute": {"AttributeName": "embedding"},
                 "Dimensions": 128, "DistanceFunction": "COSINE",
                 "Projection": {"ProjectionType": "KEYS_ONLY"}}
            ]
        }),
    )
    .await;
    put_item(
        &storage,
        "VecKeysOnly",
        json!({"pk": {"S": "only"}, "embedding": {"L": wide_vec("0.0")}}),
    )
    .await;

    let mut figures = Vec::new();
    for projection in ["pk", "pk, embedding"] {
        figures.push(
            search_bytes(
                &storage,
                "VecKeysOnly",
                "keys",
                json!({
                    "SearchVector": wide_vec("0.0"), "TopK": 1,
                    "ProjectionExpression": projection
                }),
            )
            .await,
        );
    }
    // 28 x 128 for the fixed part, 66 for the result and 6 for `pk`.
    assert_eq!(figures, [3656.0, 3656.0 + 513.0]);
}

/// A stored value costs its size plus 2, or plus 3 once it is 200 bytes or
/// more, whatever the attribute is called (captured eu-west-2 and us-west-2,
/// 2026-11-30, for names of 1 to 100 characters and values of 1, 200, 300,
/// 1,000 and 1,200 bytes). The fixed part is the same for every search of
/// one index, so two searches differ by what their results hold.
#[tokio::test(flavor = "current_thread")]
async fn search_capacity_counts_a_stored_value_by_its_size_not_its_name() {
    let storage = Storage::memory().unwrap();
    create_table(
        &storage,
        json!({
            "TableName": "VecValues",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST",
            "VectorIndexes": [
                {"IndexName": "vix", "VectorAttribute": {"AttributeName": "embedding"},
                 "Dimensions": 3, "DistanceFunction": "COSINE",
                 "Projection": {"ProjectionType": "ALL"}}
            ]
        }),
    )
    .await;
    // Each item is alone in its direction and carries a 1,000-byte blob, so
    // one result clears the floor and the figure is a measured one. The keys
    // are all four bytes long.
    let cases = [
        ("kctl", json!({}), ["1", "0", "0"]),
        ("kone", json!({"x": {"S": "a"}}), ["0", "1", "0"]),
        (
            "klng",
            json!({"a_much_longer_attribute_name": {"S": "a"}}),
            ["0", "0", "1"],
        ),
        (
            "k200",
            json!({"y": {"S": "y".repeat(200)}}),
            ["-1", "0", "0"],
        ),
    ];
    for (pk, extra, direction) in &cases {
        let mut item = json!({
            "pk": {"S": pk},
            "blob": {"S": "b".repeat(1000)},
            "embedding": {"L": n_vec(direction)}
        });
        for (name, value) in extra.as_object().unwrap() {
            item[name] = value.clone();
        }
        put_item(&storage, "VecValues", item).await;
    }
    let mut extra = Vec::new();
    for (_, _, direction) in &cases {
        let figure = search_bytes(
            &storage,
            "VecValues",
            "vix",
            json!({"SearchVector": n_vec(direction), "TopK": 1}),
        )
        .await;
        extra.push(figure);
    }
    let base = extra[0];
    assert_eq!(base, 84.0 + 66.0 + 6.0 + 1003.0);
    let extra: Vec<f64> = extra.iter().map(|figure| figure - base).collect();
    assert_eq!(extra, [0.0, 3.0, 3.0, 203.0]);
}

/// A search that returns nothing reports the fixed part alone, which on a
/// 3-dimension index is under the floor, so 1024.0. DynamoDB reported 1024 for
/// a filtered search of a 3-dimension index that returned nothing (eu-west-2
/// and us-west-2, 2026-11-30).
#[tokio::test(flavor = "current_thread")]
async fn search_capacity_is_the_floor_when_nothing_is_returned() {
    let storage = Storage::memory().unwrap();
    create_schema_fixture(&storage, "VecEmpty").await;

    for rcc in ["TOTAL", "INDEXES"] {
        let resp = search(
            &storage,
            json!({
                "TableName": "VecEmpty", "IndexName": "schema",
                "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 5,
                "SearchConditionExpression": "tenant = :t",
                "ExpressionAttributeValues": {":t": {"S": "nobody"}},
                "ReturnConsumedCapacity": rcc
            }),
        )
        .await
        .unwrap();
        assert!(resp.search_results.is_empty());
        assert_eq!(
            serde_json::to_value(&resp).unwrap()["ConsumedCapacity"],
            json!({"VectorSearchRequestBytes": 1024.0}),
            "no results under {rcc}"
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn remove_update_deindexes_the_item_end_to_end() {
    let storage = Storage::memory().unwrap();
    create_distance_fixture(&storage, "VecRemove").await;

    let update: dynoxide::actions::update_item::UpdateItemRequest = serde_json::from_value(json!({
        "TableName": "VecRemove",
        "Key": {"pk": {"S": "a"}},
        "UpdateExpression": "REMOVE embedding"
    }))
    .unwrap();
    dynoxide::actions::update_item::execute(&storage, update)
        .await
        .unwrap();

    let resp = search(
        &storage,
        json!({
            "TableName": "VecRemove", "IndexName": "cosine",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 10
        }),
    )
    .await
    .unwrap();
    let mut pks: Vec<String> = scores(&resp).into_iter().map(|(pk, _)| pk).collect();
    pks.sort();
    assert_eq!(pks, ["b", "c", "d"], "the de-indexed item must not score");
}

#[tokio::test(flavor = "current_thread")]
async fn four_thousand_ninety_six_dimension_vectors_search() {
    let storage = Storage::memory().unwrap();
    create_table(
        &storage,
        json!({
            "TableName": "VecWide",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST",
            "VectorIndexes": [
                {"IndexName": "vix", "VectorAttribute": {"AttributeName": "embedding"},
                 "Dimensions": 4096, "DistanceFunction": "COSINE",
                 "Projection": {"ProjectionType": "ALL"}}
            ]
        }),
    )
    .await;

    // Unit basis vectors: e0 self-matches the query, e1 is orthogonal.
    let basis = |one_at: usize| -> serde_json::Value {
        json!(
            (0..4096)
                .map(|i| json!({"N": if i == one_at { "1" } else { "0" }}))
                .collect::<Vec<_>>()
        )
    };
    for (pk, at) in [("a", 0), ("b", 1)] {
        put_item(
            &storage,
            "VecWide",
            json!({"pk": {"S": pk}, "embedding": {"L": basis(at)}}),
        )
        .await;
    }

    let resp = search(
        &storage,
        json!({
            "TableName": "VecWide", "IndexName": "vix",
            "SearchVector": basis(0), "TopK": 10
        }),
    )
    .await
    .unwrap();
    assert_eq!(
        scores(&resp),
        vec![("a".to_string(), 0.0), ("b".to_string(), 1.0)]
    );
}

// ---------------------------------------------------------------------------
// The creation window an UpdateTable index opens
//
// An index added to a live table refuses a search for the whole of its
// creation window, and keeps refusing for a period after DescribeTable reports
// it ACTIVE (captured eu-west-2, 2026-08-11). The clock is driven rather than
// waited on.
// ---------------------------------------------------------------------------

/// A table seeded with five items and an index added afterwards, so the index
/// is inside its creation window when this returns.
async fn table_with_an_index_added_afterwards(
    storage: &Storage,
    lifecycle: &VectorIndexLifecycle,
    table: &str,
) {
    create_table(
        storage,
        json!({
            "TableName": table,
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST"
        }),
    )
    .await;
    for i in 0..5 {
        put_item(
            storage,
            table,
            json!({
                "pk": {"S": format!("item-{i}")},
                "embedding": {"L": n_vec(&[&i.to_string(), "1", "0"])}
            }),
        )
        .await;
    }
    let update: dynoxide::actions::update_table::UpdateTableRequest =
        serde_json::from_value(json!({
            "TableName": table,
            "VectorIndexUpdates": [{"Create": {
                "IndexName": "vix", "VectorAttribute": {"AttributeName": "embedding"},
                "Dimensions": 3, "DistanceFunction": "COSINE",
                "Projection": {"ProjectionType": "ALL"}
            }}]
        }))
        .unwrap();
    dynoxide::actions::update_table::execute(storage, update, lifecycle)
        .await
        .unwrap();
}

fn query(table: &str) -> serde_json::Value {
    json!({
        "TableName": table, "IndexName": "vix",
        "SearchVector": n_vec(&["1", "1", "0"]), "TopK": 5
    })
}

#[tokio::test(flavor = "current_thread")]
async fn a_search_refuses_for_the_whole_creation_window_then_returns_every_item() {
    let clock = ManualClock::new(ARMED);
    let storage = Storage::memory().unwrap().with_clock(clock.arc());
    let lifecycle = VectorIndexLifecycle::new();
    table_with_an_index_added_afterwards(&storage, &lifecycle, "VecWindow").await;

    // While the index reports CREATING.
    let err = search_with(&storage, &lifecycle, query("VecWindow"))
        .await
        .unwrap_err();
    assert!(
        matches!(err, dynoxide::DynoxideError::ValidationException(_)),
        "expected a ValidationException, got {err:?}"
    );
    assert_eq!(
        err.to_string(),
        "Cannot search backfilling vector index: vix"
    );

    // And after it reports ACTIVE, which is the trap a poll-until-ACTIVE
    // readiness check falls into on AWS.
    advance_to_active_not_searchable(&clock);
    let err = search_with(&storage, &lifecycle, query("VecWindow"))
        .await
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "Cannot search backfilling vector index: vix"
    );

    // The first search that succeeds carries every seeded item, never a
    // partial view.
    advance_past_the_window(&clock);
    let resp = search_with(&storage, &lifecycle, query("VecWindow"))
        .await
        .unwrap();
    assert_eq!(scores(&resp).len(), 5);
}

#[tokio::test(flavor = "current_thread")]
async fn an_index_that_does_not_exist_still_answers_its_own_message() {
    let clock = ManualClock::new(ARMED);
    let storage = Storage::memory().unwrap().with_clock(clock.arc());
    let lifecycle = VectorIndexLifecycle::new();
    table_with_an_index_added_afterwards(&storage, &lifecycle, "VecMissing").await;

    let err = search_with(
        &storage,
        &lifecycle,
        json!({
            "TableName": "VecMissing", "IndexName": "absent",
            "SearchVector": n_vec(&["1", "1", "0"]), "TopK": 5
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(
        err.to_string(),
        "The table does not have the specified index: absent"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn an_index_created_with_its_table_is_searchable_immediately() {
    let storage = Storage::memory().unwrap();
    let lifecycle = VectorIndexLifecycle::new();
    create_distance_fixture(&storage, "VecNow").await;

    let resp = search_with(
        &storage,
        &lifecycle,
        json!({
            "TableName": "VecNow", "IndexName": "cosine",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 4
        }),
    )
    .await
    .unwrap();
    assert_eq!(scores(&resp).len(), 4);
}

/// Where the refusal sits relative to the vector and SearchSchema checks is
/// uncaptured, so this pins the choice rather than a captured behaviour: the
/// refusal comes first, matching the operation's other resource-state answers
/// rather than its input validation.
#[tokio::test(flavor = "current_thread")]
async fn a_malformed_search_against_a_creating_index_reports_the_refusal_first() {
    let clock = ManualClock::new(ARMED);
    let storage = Storage::memory().unwrap().with_clock(clock.arc());
    let lifecycle = VectorIndexLifecycle::new();
    table_with_an_index_added_afterwards(&storage, &lifecycle, "VecMalformed").await;

    let err = search_with(
        &storage,
        &lifecycle,
        json!({
            "TableName": "VecMalformed", "IndexName": "vix",
            "SearchVector": n_vec(&["1", "0"]), "TopK": 5
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(
        err.to_string(),
        "Cannot search backfilling vector index: vix"
    );

    // Past the window the same request reports the dimension mismatch, so the
    // refusal is masking that answer rather than replacing it.
    advance_past_the_window(&clock);
    let err = search_with(
        &storage,
        &lifecycle,
        json!({
            "TableName": "VecMalformed", "IndexName": "vix",
            "SearchVector": n_vec(&["1", "0"]), "TopK": 5
        }),
    )
    .await
    .unwrap_err();
    assert!(
        err.to_string().contains("dimension"),
        "expected the dimension mismatch, got {err}"
    );
}

/// What each type of stored value costs a result, against an item with the
/// key alone, as captured in eu-west-2 and us-west-2 on 2026-11-30: a string,
/// number or binary its size plus 2, `BOOL` 2, `NULL` 1, a two-member string
/// set 8, a two-element list 12 and a one-entry map 7.
#[tokio::test(flavor = "current_thread")]
async fn search_capacity_counts_each_type_of_stored_value() {
    let storage = Storage::memory().unwrap();
    create_table(
        &storage,
        json!({
            "TableName": "VecTypes",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST",
            "VectorIndexes": [
                {"IndexName": "vix", "VectorAttribute": {"AttributeName": "embedding"},
                 "Dimensions": 3, "DistanceFunction": "COSINE",
                 "Projection": {"ProjectionType": "ALL"}}
            ]
        }),
    )
    .await;
    // Every key is four bytes and every item carries a 1,200-byte blob, so one
    // result clears the floor. Each item is alone in its direction.
    let cases = [
        ("kctl", json!(null), ["1", "0", "0"], 0.0),
        ("ks10", json!({"S": "abcdefghij"}), ["0", "1", "0"], 12.0),
        ("kn01", json!({"N": "5"}), ["0", "0", "1"], 4.0),
        (
            "kn38",
            json!({"N": "12345678901234567890123456789012345678"}),
            ["-1", "0", "0"],
            22.0,
        ),
        ("kbin", json!({"B": "AQIDBAUGBwg="}), ["0", "-1", "0"], 10.0),
        ("kboo", json!({"BOOL": true}), ["0", "0", "-1"], 2.0),
        ("knul", json!({"NULL": true}), ["1", "1", "0"], 1.0),
        (
            "klst",
            json!({"L": [{"S": "ab"}, {"N": "1"}]}),
            ["1", "-1", "0"],
            12.0,
        ),
        (
            "kmap",
            json!({"M": {"k": {"S": "v"}}}),
            ["-1", "1", "0"],
            7.0,
        ),
        ("kss2", json!({"SS": ["ab", "cd"]}), ["0", "1", "1"], 8.0),
    ];
    for (pk, value, direction, _) in &cases {
        let mut item = json!({
            "pk": {"S": pk},
            "blob": {"S": "b".repeat(1200)},
            "embedding": {"L": n_vec(direction)}
        });
        if !value.is_null() {
            item["x"] = value.clone();
        }
        put_item(&storage, "VecTypes", item).await;
    }
    let mut seen = Vec::new();
    for (pk, _, direction, _) in &cases {
        let figure = search_bytes(
            &storage,
            "VecTypes",
            "vix",
            json!({"SearchVector": n_vec(direction), "TopK": 1}),
        )
        .await;
        seen.push((*pk, figure));
    }
    let base = seen[0].1;
    let extra: Vec<(&str, f64)> = seen.iter().map(|(pk, f)| (*pk, f - base)).collect();
    let want: Vec<(&str, f64)> = cases.iter().map(|(pk, _, _, cost)| (*pk, *cost)).collect();
    assert_eq!(extra, want);
}

// ---------------------------------------------------------------------------
// The filter grammar launched on 20 November 2026: operators, limits, the
// messages and the order faults are reported in
// ---------------------------------------------------------------------------

/// The table the 2 December 2026 captures searched in eu-west-2 and
/// us-west-2, with the same indexes and items:
///
/// - `fil`: HASH `tenant` (S); INLINE_FILTER `category` (S), `price` (N) and
///   `bdata` (B).
/// - `nohash`: the three INLINE_FILTER attributes and no HASH.
/// - `noschema`: no SearchSchema.
/// - `numhash`: HASH `hnum` (N); INLINE_FILTER `price`.
///
/// p4 has no `category` and no `bdata`, p6 no `price`. p5's price and two of
/// the `hnum` values are numbers that round to the same double as 20. p7 is
/// the one item outside tenant t1: c1, 10 and 0x01.
async fn create_grammar_fixture(storage: &Storage, table: &str) {
    let index = |name: &str, schema: Option<serde_json::Value>| {
        let mut index = json!({
            "IndexName": name, "VectorAttribute": {"AttributeName": "embedding"},
            "Dimensions": 3, "DistanceFunction": "COSINE",
            "Projection": {"ProjectionType": "ALL"}
        });
        if let Some(schema) = schema {
            index["SearchSchema"] = schema;
        }
        index
    };
    let element =
        |name: &str, kind: &str| json!({"AttributeName": name, "SearchSchemaElementType": kind});
    let filters = [
        element("category", "INLINE_FILTER"),
        element("price", "INLINE_FILTER"),
        element("bdata", "INLINE_FILTER"),
    ];
    let mut fil = vec![element("tenant", "HASH")];
    fil.extend(filters.iter().cloned());
    create_table(
        storage,
        json!({
            "TableName": table,
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "tenant", "AttributeType": "S"},
                {"AttributeName": "category", "AttributeType": "S"},
                {"AttributeName": "price", "AttributeType": "N"},
                {"AttributeName": "bdata", "AttributeType": "B"},
                {"AttributeName": "hnum", "AttributeType": "N"}
            ],
            "BillingMode": "PAY_PER_REQUEST",
            "VectorIndexes": [
                index("fil", Some(json!(fil))),
                index("nohash", Some(json!(filters))),
                index("noschema", None),
                index("numhash", Some(json!([
                    element("hnum", "HASH"), element("price", "INLINE_FILTER")
                ])))
            ]
        }),
    )
    .await;
    type Row<'a> = (
        &'a str,
        &'a str,
        Option<&'a str>,
        Option<&'a str>,
        Option<&'a str>,
        &'a str,
    );
    let items: [Row; 7] = [
        ("p1", "t1", Some("c1"), Some("10"), Some("AQ=="), "20"),
        (
            "p2",
            "t1",
            Some("c1"),
            Some("20"),
            Some("Ag=="),
            "20.000000000000001",
        ),
        (
            "p3",
            "t1",
            Some("c2"),
            Some("30"),
            Some("AQ=="),
            "19.999999999999999",
        ),
        ("p4", "t1", None, Some("40"), None, "21"),
        (
            "p5",
            "t1",
            Some("c2"),
            Some("20.000000000000001"),
            Some("Aw=="),
            "22",
        ),
        ("p6", "t1", Some("c3"), None, Some("Ag=="), "22"),
        ("p7", "t2", Some("c1"), Some("10"), Some("AQ=="), "22"),
    ];
    for (pk, tenant, category, price, bdata, hnum) in items {
        let mut item = json!({
            "pk": {"S": pk}, "tenant": {"S": tenant}, "hnum": {"N": hnum},
            "embedding": {"L": n_vec(&["1", "0.5", "0.25"])}
        });
        if let Some(category) = category {
            item["category"] = json!({"S": category});
        }
        if let Some(price) = price {
            item["price"] = json!({"N": price});
        }
        if let Some(bdata) = bdata {
            item["bdata"] = json!({"B": bdata});
        }
        put_item(storage, table, item).await;
    }
}

/// A search of `index` on `table` under `expression`, with these values and
/// names when there are any.
fn grammar_search(
    table: &str,
    index: &str,
    expression: &str,
    values: &serde_json::Value,
    names: &serde_json::Value,
) -> serde_json::Value {
    let mut req = json!({
        "TableName": table, "IndexName": index,
        "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 10,
        "SearchConditionExpression": expression
    });
    if values.as_object().is_some_and(|v| !v.is_empty()) {
        req["ExpressionAttributeValues"] = values.clone();
    }
    if names.as_object().is_some_and(|n| !n.is_empty()) {
        req["ExpressionAttributeNames"] = names.clone();
    }
    req
}

/// The keys a search of the grammar fixture returns, sorted.
async fn grammar_keys(
    storage: &Storage,
    index: &str,
    expression: &str,
    values: &serde_json::Value,
) -> Vec<String> {
    let req = grammar_search("VecGrammar", index, expression, values, &json!({}));
    let resp = search(storage, req)
        .await
        .unwrap_or_else(|e| panic!("{expression} on {index}: {e}"));
    let mut pks: Vec<String> = scores(&resp).into_iter().map(|(pk, _)| pk).collect();
    pks.sort();
    pks
}

/// What a search is refused with.
async fn refusal(storage: &Storage, req: serde_json::Value) -> String {
    let shown = req["SearchConditionExpression"].to_string();
    match search(storage, req).await {
        Ok(_) => panic!("{shown} was accepted"),
        Err(e) => e.to_string(),
    }
}

/// What a search of `index` on `table` under `expression` is refused with.
async fn grammar_refusal(
    storage: &Storage,
    table: &str,
    index: &str,
    expression: &str,
    values: &serde_json::Value,
) -> String {
    refusal(
        storage,
        grammar_search(table, index, expression, values, &json!({})),
    )
    .await
}

/// The values the grammar cases name, each added only when the expression
/// uses it: `:t` is tenant t1, the rest as the cases need them.
fn grammar_values(expression: &str) -> serde_json::Value {
    let mut values = serde_json::Map::new();
    for (name, value) in [
        (":t", json!({"S": "t1"})),
        (":u", json!({"S": "t2"})),
        (":s1", json!({"S": "c1"})),
        (":s3", json!({"S": "c3"})),
        (":n10", json!({"N": "10"})),
        (":n15", json!({"N": "15"})),
        (":n20", json!({"N": "20"})),
        (":n30", json!({"N": "30"})),
        (":n35", json!({"N": "35"})),
        (":b1", json!({"B": "AQ=="})),
        (":b3", json!({"B": "Aw=="})),
    ] {
        // No name here is a prefix of another that a case uses with it.
        if expression.contains(name) {
            values.insert(name.to_string(), value);
        }
    }
    json!(values)
}

/// Every operator on each type of INLINE_FILTER attribute, beside the HASH
/// equality on `fil` and alone on `nohash`, which can add p7. `<>`, NOT and
/// `attribute_not_exists` match an item without the attribute, and `=`, IN,
/// the ranges and BETWEEN don't (captured eu-west-2 and us-west-2, 2 December
/// 2026, identical in both regions and on repeats).
#[tokio::test(flavor = "current_thread")]
async fn each_filter_operator_answers_as_captured_on_items_with_and_without_the_attribute() {
    let storage = Storage::memory().unwrap();
    create_grammar_fixture(&storage, "VecGrammar").await;

    // The condition, the t1 items it returns, and whether p7 joins them on
    // `nohash`.
    let cases: [(&str, &[&str], bool); 28] = [
        ("category = :s1", &["p1", "p2"], true),
        ("category <> :s1", &["p3", "p4", "p5", "p6"], false),
        ("NOT category = :s1", &["p3", "p4", "p5", "p6"], false),
        ("category IN (:s1)", &["p1", "p2"], true),
        ("category IN (:s1, :s3)", &["p1", "p2", "p6"], true),
        ("price = :n20", &["p2", "p5"], false),
        ("price <> :n20", &["p1", "p3", "p4", "p6"], true),
        ("NOT price = :n20", &["p1", "p3", "p4", "p6"], true),
        ("price IN (:n20)", &["p2", "p5"], false),
        ("price IN (:n10, :n30)", &["p1", "p3"], true),
        ("price < :n20", &["p1"], true),
        ("price <= :n20", &["p1", "p2", "p5"], true),
        ("price > :n20", &["p3", "p4"], false),
        ("price >= :n20", &["p2", "p3", "p4", "p5"], false),
        ("price BETWEEN :n10 AND :n20", &["p1", "p2", "p5"], true),
        ("bdata = :b1", &["p1", "p3"], true),
        ("bdata <> :b1", &["p2", "p4", "p5", "p6"], false),
        ("NOT bdata = :b1", &["p2", "p4", "p5", "p6"], false),
        ("bdata IN (:b1, :b3)", &["p1", "p3", "p5"], true),
        (
            "attribute_exists(category)",
            &["p1", "p2", "p3", "p5", "p6"],
            true,
        ),
        (
            "attribute_exists(price)",
            &["p1", "p2", "p3", "p4", "p5"],
            true,
        ),
        (
            "attribute_exists(bdata)",
            &["p1", "p2", "p3", "p5", "p6"],
            true,
        ),
        ("attribute_not_exists(category)", &["p4"], false),
        ("attribute_not_exists(price)", &["p6"], false),
        ("attribute_not_exists(bdata)", &["p4"], false),
        (
            "(category = :s1 OR category = :s3)",
            &["p1", "p2", "p6"],
            true,
        ),
        ("(price < :n15 OR price > :n35)", &["p1", "p4"], true),
        ("(bdata = :b1 OR bdata = :b3)", &["p1", "p3", "p5"], true),
    ];
    for (expression, t1, p7) in cases {
        let on_fil = format!("tenant = :t AND {expression}");
        assert_eq!(
            grammar_keys(&storage, "fil", &on_fil, &grammar_values(&on_fil)).await,
            t1,
            "{on_fil}"
        );
        let mut on_nohash: Vec<&str> = t1.to_vec();
        if p7 {
            on_nohash.push("p7");
        }
        assert_eq!(
            grammar_keys(&storage, "nohash", expression, &grammar_values(expression)).await,
            on_nohash,
            "{expression} on nohash"
        );
    }
}

/// NOT around a group mixing filter conditions is evaluated as written, an
/// item without the attribute failing its condition inside the group, so
/// `<>` and NOT around `=` keep the same items wherever they stand (captured
/// eu-west-2 and us-west-2, 2 December 2026, for the first four; the
/// Developer Guide's filter reference for the last two).
#[tokio::test(flavor = "current_thread")]
async fn not_around_a_group_is_evaluated_as_written() {
    let storage = Storage::memory().unwrap();
    create_grammar_fixture(&storage, "VecGrammar").await;

    let cases: [(&str, &[&str]); 6] = [
        (
            "NOT (category = :s1 AND price > :n15)",
            &["p1", "p3", "p4", "p5", "p6"],
        ),
        ("NOT (category = :s1 OR price > :n15)", &["p6"]),
        (
            "((category = :s1 AND price > :n15) OR bdata = :b3)",
            &["p2", "p5"],
        ),
        ("NOT NOT category = :s1", &["p1", "p2"]),
        (
            "(category <> :s1 OR price = :n10)",
            &["p1", "p3", "p4", "p5", "p6"],
        ),
        (
            "(NOT (category = :s1) OR price = :n10)",
            &["p1", "p3", "p4", "p5", "p6"],
        ),
    ];
    for (expression, expected) in cases {
        let on_fil = format!("tenant = :t AND {expression}");
        assert_eq!(
            grammar_keys(&storage, "fil", &on_fil, &grammar_values(&on_fil)).await,
            expected,
            "{on_fil}"
        );
    }
}

/// Numbers on a filter attribute compare as doubles, so 20,
/// 20.000000000000001 and 19.999999999999999 are one value there, and BETWEEN
/// 20 AND 20 takes all three (captured eu-west-2 and us-west-2, 2 December
/// 2026; the Developer Guide's filter reference). A Scan's or a Query's
/// FilterExpression over the same stored values still compares them exactly.
#[tokio::test(flavor = "current_thread")]
async fn number_filter_values_compare_as_doubles_while_scan_and_query_compare_exactly() {
    let storage = Storage::memory().unwrap();
    create_inline_filter_fixture(&storage, "VecDoubles").await;
    for (pk, tier) in [("d", "19.999999999999999"), ("e", "20.000000000000001")] {
        put_item(
            &storage,
            "VecDoubles",
            json!({
                "pk": {"S": pk}, "tier": {"N": tier},
                "embedding": {"L": n_vec(&["1", "0", "0"])}
            }),
        )
        .await;
    }
    put_item(
        &storage,
        "VecDoubles",
        json!({"pk": {"S": "f"}, "tier": {"N": "20"}, "embedding": {"L": n_vec(&["1", "0", "0"])}}),
    )
    .await;

    let searched = |expression: &'static str, value: &'static str| {
        let storage = &storage;
        async move {
            let resp = search(
                storage,
                json!({
                    "TableName": "VecDoubles", "IndexName": "filtered",
                    "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 10,
                    "SearchConditionExpression": expression,
                    "ExpressionAttributeValues": {":p": {"N": value}, ":q": {"N": "20"}}
                }),
            )
            .await
            .unwrap_or_else(|e| panic!("{expression}: {e}"));
            let mut pks: Vec<String> = scores(&resp).into_iter().map(|(pk, _)| pk).collect();
            pks.sort();
            pks
        }
    };
    assert_eq!(
        searched("tier = :p AND tier = :q", "20").await,
        ["d", "e", "f"]
    );
    assert_eq!(
        searched("tier = :p AND tier = :q", "20.000000000000001").await,
        ["d", "e", "f"]
    );
    assert_eq!(
        searched("tier = :p AND tier = :q", "19.999999999999999").await,
        ["d", "e", "f"]
    );
    assert_eq!(
        searched("tier > :p AND tier = :q", "19").await,
        ["d", "e", "f"]
    );
    assert_eq!(
        searched("tier > :p AND tier >= :q", "20").await,
        Vec::<String>::new()
    );
    assert_eq!(
        searched("tier BETWEEN :p AND :q", "20").await,
        ["d", "e", "f"]
    );

    let scanned = |value: &'static str| {
        let storage = &storage;
        async move {
            let req: dynoxide::actions::scan::ScanRequest = serde_json::from_value(json!({
                "TableName": "VecDoubles",
                "FilterExpression": "tier = :p",
                "ExpressionAttributeValues": {":p": {"N": value}}
            }))
            .unwrap();
            let resp = dynoxide::actions::scan::execute(storage, req)
                .await
                .unwrap();
            let mut pks: Vec<String> = resp
                .items
                .unwrap_or_default()
                .iter()
                .filter_map(|item| match item.get("pk") {
                    Some(dynoxide::types::AttributeValue::S(pk)) => Some(pk.clone()),
                    _ => None,
                })
                .collect();
            pks.sort();
            pks
        }
    };
    assert_eq!(scanned("20").await, ["f"]);
    assert_eq!(scanned("20.000000000000001").await, ["e"]);
    assert_eq!(scanned("19.999999999999999").await, ["d"]);

    for (pk, value, matches) in [
        ("d", "20", 0),
        ("e", "20", 0),
        ("f", "20.000000000000001", 0),
        ("f", "20", 1),
    ] {
        let req: dynoxide::actions::query::QueryRequest = serde_json::from_value(json!({
            "TableName": "VecDoubles",
            "KeyConditionExpression": "pk = :k",
            "FilterExpression": "tier = :p",
            "ExpressionAttributeValues": {":k": {"S": pk}, ":p": {"N": value}}
        }))
        .unwrap();
        let resp = dynoxide::actions::query::execute(&storage, req)
            .await
            .unwrap();
        assert_eq!(
            resp.items.unwrap_or_default().len(),
            matches,
            "{pk} against {value}"
        );
    }
}

/// The HASH `=` on a Number attribute matches the number exactly, not as a
/// double: `2E1` and `20.0` find the item stored as 20, and
/// 20.000000000000001 finds only its own (captured eu-west-2 and us-west-2,
/// 2 December 2026).
#[tokio::test(flavor = "current_thread")]
async fn a_number_hash_value_matches_exactly_not_as_a_double() {
    let storage = Storage::memory().unwrap();
    create_grammar_fixture(&storage, "VecGrammar").await;

    for (value, expected) in [
        ("20", ["p1"]),
        ("20.000000000000001", ["p2"]),
        ("19.999999999999999", ["p3"]),
        ("2E1", ["p1"]),
        ("20.0", ["p1"]),
    ] {
        assert_eq!(
            grammar_keys(
                &storage,
                "numhash",
                "hnum = :h",
                &json!({":h": {"N": value}})
            )
            .await,
            expected,
            "{value}"
        );
    }
}

/// Two `=` on one filter attribute are both applied: one value twice, with
/// two placeholders or one, returns the items that match it, and two values
/// return nothing (captured eu-west-2 and us-west-2, 2 December 2026, and for
/// two values on 30 November 2026).
#[tokio::test(flavor = "current_thread")]
async fn two_equalities_on_one_filter_attribute_are_both_applied() {
    let storage = Storage::memory().unwrap();
    create_grammar_fixture(&storage, "VecGrammar").await;

    let cases: [(&str, &str, &[&str]); 6] = [
        (
            "fil",
            "tenant = :t AND category = :s1 AND category = :s1",
            &["p1", "p2"],
        ),
        (
            "fil",
            "tenant = :t AND category = :s1 AND category = :c1",
            &["p1", "p2"],
        ),
        (
            "fil",
            "tenant = :t AND price = :n20 AND price = :p20",
            &["p2", "p5"],
        ),
        ("fil", "tenant = :t AND price = :n20 AND price = :n30", &[]),
        (
            "fil",
            "tenant = :t AND category = :s1 AND category = :s3",
            &[],
        ),
        (
            "nohash",
            "category = :s1 AND category = :c1",
            &["p1", "p2", "p7"],
        ),
    ];
    for (index, expression, expected) in cases {
        let mut values = grammar_values(expression);
        if expression.contains(":c1") {
            values[":c1"] = json!({"S": "c1"});
        }
        if expression.contains(":p20") {
            values[":p20"] = json!({"N": "20"});
        }
        assert_eq!(
            grammar_keys(&storage, index, expression, &values).await,
            expected,
            "{expression} on {index}"
        );
    }
}

/// Every refusal the 2 December 2026 captures received, word for word
/// (eu-west-2 and us-west-2, identical in both regions and on repeats). The
/// expression checks report the first fault in the order it is written;
/// unused names and values come after a syntax error or a function; the
/// partition key checks come before the attribute checks, and `must use =`
/// before a second `=` on the HASH attribute however they are written; and
/// the attribute checks report the first faulty condition as written,
/// whichever kind each fault is.
#[tokio::test(flavor = "current_thread")]
async fn each_captured_refusal_is_answered_word_for_word() {
    let storage = Storage::memory().unwrap();
    create_grammar_fixture(&storage, "VecGrammar").await;

    let invalid = |reason: &str| format!("Invalid SearchConditionExpression: {reason}");
    let must_use_equals = "SearchConditionExpression must use = on the HASH attribute, not \
                           inside OR or NOT; HASH attribute: tenant";
    let number_only = |operator: &str, attribute: &str, declared: &str| {
        format!(
            "SearchConditionExpression allows this operator only on Number (N) attributes; \
             operator: {operator}, attribute: {attribute}, attribute type: {declared}"
        )
    };
    let wrong_type = |attribute: &str, given: &str, declared: &str| {
        format!(
            "Type of '{attribute}' attribute in SearchConditionExpression ({given}) does not \
             match type in search schema ({declared})"
        )
    };
    let not_in_schema = |attribute: &str| {
        format!(
            "SearchConditionExpression must not contain any attributes that is not in \
             SearchSchema. Invalid attribute: {attribute}"
        )
    };
    let not_distinct = |operator: &str| {
        invalid(&format!(
            "The first operand must be distinct from the remaining operands for this operator \
             or function; operator: {operator}, first operand: [price]"
        ))
    };
    let function = |name: &str| {
        invalid(&format!(
            "The function is not allowed in a search condition; function: {name}"
        ))
    };
    let s = |v: &str| json!({"S": v});
    let n = |v: &str| json!({"N": v});

    let cases: Vec<(&str, &str, serde_json::Value, serde_json::Value, String)> = vec![
        (
            "fil",
            "",
            json!({}),
            json!({}),
            invalid("The expression can not be empty;"),
        ),
        (
            "fil",
            "tenant = :t AND #x = :v",
            json!({":t": s("t1"), ":v": n("1")}),
            json!({}),
            invalid(
                "An expression attribute name used in the document path is not defined; attribute name: #x",
            ),
        ),
        (
            "fil",
            "tenant = :t AND name = :v",
            json!({":t": s("t1"), ":v": s("c1")}),
            json!({}),
            invalid("Attribute name is a reserved keyword; reserved keyword: name"),
        ),
        (
            "fil",
            "tenant = :t AND category.x = :v",
            json!({":t": s("t1"), ":v": s("c1")}),
            json!({}),
            invalid("SearchConditionExpression cannot have conditions on nested attributes"),
        ),
        (
            "fil",
            "tenant = :t AND bdata[0] = :v",
            json!({":t": s("t1"), ":v": {"B": "AQ=="}}),
            json!({}),
            invalid("SearchConditionExpression cannot have conditions on nested attributes"),
        ),
        (
            "fil",
            "tenant = :t AND price = category",
            json!({":t": s("t1")}),
            json!({}),
            invalid(
                "Invalid condition in SearchConditionExpression: Multiple attribute names used in one condition",
            ),
        ),
        (
            "fil",
            "tenant = :t AND price IN (:v, price)",
            json!({":t": s("t1"), ":v": n("10")}),
            json!({}),
            not_distinct("IN"),
        ),
        (
            "fil",
            "tenant = :t AND price BETWEEN :v AND price",
            json!({":t": s("t1"), ":v": n("10")}),
            json!({}),
            not_distinct("BETWEEN"),
        ),
        (
            "fil",
            "tenant = :t AND price BETWEEN :v AND :w",
            json!({":t": s("t1"), ":v": n("20"), ":w": n("10")}),
            json!({}),
            invalid(
                "The BETWEEN operator requires upper bound to be greater than or equal to lower bound; lower bound operand: AttributeValue: {N:20}, upper bound operand: AttributeValue: {N:10}",
            ),
        ),
        (
            "fil",
            "tenant = :t AND price BETWEEN :v AND :w",
            json!({":t": s("t1"), ":v": n("20.000000000000001"), ":w": n("20")}),
            json!({}),
            invalid(
                "The BETWEEN operator requires upper bound to be greater than or equal to lower bound; lower bound operand: AttributeValue: {N:20.000000000000001}, upper bound operand: AttributeValue: {N:20}",
            ),
        ),
        (
            "fil",
            "tenant = :t AND price BETWEEN :v AND :w",
            json!({":t": s("t1"), ":v": n("10"), ":w": s("20")}),
            json!({}),
            invalid(
                "The BETWEEN operator requires same data type for lower and upper bounds; lower bound operand: AttributeValue: {N:10}, upper bound operand: AttributeValue: {S:20}",
            ),
        ),
        (
            "fil",
            "tenant = :t AND price BETWEEN :v AND :w",
            json!({":t": s("t1"), ":v": s("10"), ":w": s("20")}),
            json!({}),
            wrong_type("price", "S", "N"),
        ),
        (
            "fil",
            "tenant = :t",
            json!({":t": s("t1")}),
            json!({"#u": "price"}),
            "Value provided in ExpressionAttributeNames unused in expressions: keys: {#u}"
                .to_string(),
        ),
        (
            "fil",
            "tenant = :t",
            json!({":t": s("t1"), ":u": n("1")}),
            json!({}),
            "Value provided in ExpressionAttributeValues unused in expressions: keys: {:u}"
                .to_string(),
        ),
        (
            "fil",
            "tenant = :t AND price = :nope",
            json!({":t": s("t1")}),
            json!({}),
            invalid(
                "An expression attribute value used in expression is not defined; attribute value: :nope",
            ),
        ),
        (
            "fil",
            "tenant = :t AND",
            json!({":t": s("t1")}),
            json!({}),
            invalid(r#"Syntax error; token: "<EOF>", near: "AND""#),
        ),
        (
            "fil",
            "tenant = :t AND price == :v",
            json!({":t": s("t1"), ":v": n("1")}),
            json!({}),
            invalid(r#"Syntax error; token: "=", near: "== :v""#),
        ),
        (
            "fil",
            "tenant = :t AND (price = :v",
            json!({":t": s("t1"), ":v": n("1")}),
            json!({}),
            invalid(r#"Syntax error; token: "<EOF>", near: ":v""#),
        ),
        (
            "fil",
            "tenant = :t AND rating = :v",
            json!({":t": s("t1"), ":v": n("1")}),
            json!({}),
            not_in_schema("rating"),
        ),
        (
            "fil",
            "tenant = :t AND price = :v",
            json!({":t": s("t1"), ":v": s("1")}),
            json!({}),
            wrong_type("price", "S", "N"),
        ),
        (
            "fil",
            "tenant = :t AND bdata = :v",
            json!({":t": s("t1"), ":v": s("x")}),
            json!({}),
            wrong_type("bdata", "S", "B"),
        ),
        (
            "fil",
            "price = :v",
            json!({":v": n("1")}),
            json!({}),
            "SearchConditionExpression must have all HASH attributes in configured SearchSchema"
                .to_string(),
        ),
        (
            "fil",
            "(tenant = :t OR price = :v)",
            json!({":t": s("t1"), ":v": n("1")}),
            json!({}),
            must_use_equals.to_string(),
        ),
        (
            "fil",
            "NOT tenant = :t AND price = :v",
            json!({":t": s("t1"), ":v": n("1")}),
            json!({}),
            must_use_equals.to_string(),
        ),
        (
            "fil",
            "attribute_exists(tenant) AND tenant = :t",
            json!({":t": s("t1")}),
            json!({}),
            must_use_equals.to_string(),
        ),
        (
            "fil",
            "tenant IN (:t)",
            json!({":t": s("t1")}),
            json!({}),
            must_use_equals.to_string(),
        ),
        (
            "fil",
            "tenant = :t AND tenant = :u",
            json!({":t": s("t1"), ":u": s("t2")}),
            json!({}),
            "SearchConditionExpression must contain only one condition on the HASH attribute; \
             to search more than one HASH value, make one SearchVectors call for each value"
                .to_string(),
        ),
        // Several faults in one request.
        (
            "fil",
            "tenant = :t AND name = :nope",
            json!({":t": s("t1")}),
            json!({}),
            invalid("Attribute name is a reserved keyword; reserved keyword: name"),
        ),
        (
            "fil",
            "tenant = :t AND price = :nope AND name = :t",
            json!({":t": s("t1")}),
            json!({}),
            invalid(
                "An expression attribute value used in expression is not defined; attribute value: :nope",
            ),
        ),
        (
            "fil",
            "tenant = :t AND category.x = :v AND contains(category, :v)",
            json!({":t": s("t1"), ":v": s("c")}),
            json!({}),
            invalid("SearchConditionExpression cannot have conditions on nested attributes"),
        ),
        (
            "fil",
            "tenant = :t AND contains(category, :v) AND category.x = :v",
            json!({":t": s("t1"), ":v": s("c")}),
            json!({}),
            function("contains"),
        ),
        (
            "fil",
            "tenant = :t AND",
            json!({":t": s("t1"), ":u": n("1")}),
            json!({}),
            invalid(r#"Syntax error; token: "<EOF>", near: "AND""#),
        ),
        (
            "fil",
            "tenant = :t AND contains(category, :v)",
            json!({":t": s("t1"), ":v": s("c"), ":u": n("1")}),
            json!({}),
            function("contains"),
        ),
        (
            "fil",
            "tenant <> :t AND tenant = :t AND tenant = :u",
            json!({":t": s("t1"), ":u": s("t2")}),
            json!({}),
            must_use_equals.to_string(),
        ),
        (
            "fil",
            "tenant = :t AND tenant = :u AND tenant <> :t",
            json!({":t": s("t1"), ":u": s("t2")}),
            json!({}),
            must_use_equals.to_string(),
        ),
        (
            "fil",
            "tenant = :t AND category < :c AND price = :s",
            json!({":t": s("t1"), ":c": s("c2"), ":s": s("1")}),
            json!({}),
            number_only("<", "category", "S"),
        ),
        (
            "fil",
            "tenant = :t AND price = :s AND category < :c",
            json!({":t": s("t1"), ":c": s("c2"), ":s": s("1")}),
            json!({}),
            wrong_type("price", "S", "N"),
        ),
        (
            "fil",
            "tenant = :t AND rating = :n AND category < :c",
            json!({":t": s("t1"), ":c": s("c2"), ":n": n("1")}),
            json!({}),
            not_in_schema("rating"),
        ),
        (
            "fil",
            "tenant = :t AND category < :c AND rating = :n",
            json!({":t": s("t1"), ":c": s("c2"), ":n": n("1")}),
            json!({}),
            number_only("<", "category", "S"),
        ),
        (
            "fil",
            "rating = :n",
            json!({":n": n("1")}),
            json!({}),
            "SearchConditionExpression must have all HASH attributes in configured SearchSchema"
                .to_string(),
        ),
        (
            "fil",
            "tenant = :n AND price = :s",
            json!({":n": n("1"), ":s": s("1")}),
            json!({}),
            wrong_type("tenant", "N", "S"),
        ),
        // The ranges on a String or Binary attribute, and the functions.
        (
            "fil",
            "tenant = :t AND category <= :v",
            json!({":t": s("t1"), ":v": s("c2")}),
            json!({}),
            number_only("<=", "category", "S"),
        ),
        (
            "nohash",
            "category > :v",
            json!({":v": s("c1")}),
            json!({}),
            number_only(">", "category", "S"),
        ),
        (
            "fil",
            "tenant = :t AND category BETWEEN :v AND :w",
            json!({":t": s("t1"), ":v": s("c1"), ":w": s("c2")}),
            json!({}),
            number_only("BETWEEN", "category", "S"),
        ),
        (
            "fil",
            "tenant = :t AND bdata >= :v",
            json!({":t": s("t1"), ":v": {"B": "AQ=="}}),
            json!({}),
            number_only(">=", "bdata", "B"),
        ),
        (
            "fil",
            "tenant = :t AND begins_with(category, :v)",
            json!({":t": s("t1"), ":v": s("c")}),
            json!({}),
            function("begins_with"),
        ),
        (
            "fil",
            "tenant = :t AND size(category) > :v",
            json!({":t": s("t1"), ":v": n("1")}),
            json!({}),
            function("size"),
        ),
        (
            "fil",
            "tenant = :t AND attribute_type(category, :v)",
            json!({":t": s("t1"), ":v": s("S")}),
            json!({}),
            function("attribute_type"),
        ),
        // An index with no SearchSchema.
        (
            "noschema",
            "category = :v",
            json!({":v": s("c1")}),
            json!({}),
            not_in_schema("category"),
        ),
        (
            "noschema",
            "attribute_exists(price)",
            json!({}),
            json!({}),
            not_in_schema("price"),
        ),
        (
            "noschema",
            "category =",
            json!({}),
            json!({}),
            invalid(r#"Syntax error; token: "<EOF>", near: "=""#),
        ),
    ];
    for (index, expression, values, names, expected) in cases {
        let req = grammar_search("VecGrammar", index, expression, &values, &names);
        assert_eq!(
            refusal(&storage, req).await,
            expected,
            "{expression} on {index}"
        );
    }

    // With no expression, an index with no SearchSchema returns every item.
    let resp = search(
        &storage,
        json!({
            "TableName": "VecGrammar", "IndexName": "noschema",
            "SearchVector": n_vec(&["1", "0", "0"]), "TopK": 10
        }),
    )
    .await
    .unwrap();
    assert_eq!(scores(&resp).len(), 7);
}

/// `price <> :cN` repeated `count` times, joined by AND, with its values.
fn price_conditions(count: usize) -> (Vec<String>, serde_json::Map<String, serde_json::Value>) {
    let mut values = serde_json::Map::new();
    let parts = (0..count)
        .map(|i| {
            values.insert(format!(":c{i}"), json!({"N": (1000 + i).to_string()}));
            format!("price <> :c{i}")
        })
        .collect();
    (parts, values)
}

/// A SearchConditionExpression holds at most 50 conditions, the HASH
/// condition included and an IN counting as one however many values it
/// lists. The refusal names the count. A nesting of AND groups counts every
/// condition in it, and is refused before the table is looked up (captured
/// eu-west-2 and us-west-2, 2 December 2026).
#[tokio::test(flavor = "current_thread")]
async fn a_condition_holds_at_most_fifty_conditions_counting_the_hash_one() {
    let storage = Storage::memory().unwrap();
    create_grammar_fixture(&storage, "VecGrammar").await;
    let too_many = |count: usize| {
        format!(
            "Invalid SearchConditionExpression: The expression contains too many conditions; \
             number of conditions: {count}, maximum: 50"
        )
    };

    for (count, accepted) in [(50, true), (51, false), (60, false)] {
        let (mut parts, mut values) = price_conditions(count - 1);
        parts.insert(0, "tenant = :t".to_string());
        values.insert(":t".to_string(), json!({"S": "t1"}));
        let expression = parts.join(" AND ");
        let values = json!(values);
        if accepted {
            assert_eq!(
                grammar_keys(&storage, "fil", &expression, &values)
                    .await
                    .len(),
                6
            );
        } else {
            assert_eq!(
                grammar_refusal(&storage, "VecGrammar", "fil", &expression, &values).await,
                too_many(count)
            );
        }
    }

    for (count, accepted) in [(50, true), (51, false)] {
        let (parts, values) = price_conditions(count);
        let expression = parts.join(" AND ");
        let values = json!(values);
        if accepted {
            assert_eq!(
                grammar_keys(&storage, "nohash", &expression, &values)
                    .await
                    .len(),
                7
            );
        } else {
            assert_eq!(
                grammar_refusal(&storage, "VecGrammar", "nohash", &expression, &values).await,
                too_many(count)
            );
        }
    }

    // The HASH condition, 48 more and an IN of 50 values: 50 in all.
    let (mut parts, mut values) = price_conditions(48);
    parts.insert(0, "tenant = :t".to_string());
    values.insert(":t".to_string(), json!({"S": "t1"}));
    let listed: Vec<String> = (0..50)
        .map(|i| {
            values.insert(format!(":j{i}"), json!({"N": (i + 1).to_string()}));
            format!(":j{i}")
        })
        .collect();
    parts.push(format!("price IN ({})", listed.join(", ")));
    assert!(
        grammar_keys(&storage, "fil", &parts.join(" AND "), &json!(values))
            .await
            .contains(&"p1".to_string())
    );

    // `price = :v AND (price = :v AND (...))`: 49 levels hold 50 conditions
    // and reach the table lookup, 50 levels hold 51.
    let nested = |levels: usize| {
        format!(
            "price = :v{}{}",
            " AND (price = :v".repeat(levels),
            ")".repeat(levels)
        )
    };
    let v = json!({":v": {"N": "20"}});
    assert_eq!(
        grammar_refusal(&storage, "NoSuchTable", "fil", &nested(49), &v).await,
        "Requested resource not found"
    );
    assert_eq!(
        grammar_refusal(&storage, "NoSuchTable", "fil", &nested(50), &v).await,
        too_many(51)
    );
}

/// The operator limit reports the real count, the length limit is 4,096
/// bytes, a value placeholder may be 255 characters long and an IN may list
/// 100 values (captured eu-west-2 and us-west-2, 2 December 2026). A
/// reversed BETWEEN written before an IN of 101 values is the fault reported.
#[tokio::test(flavor = "current_thread")]
async fn the_operator_length_placeholder_and_in_limits_report_their_real_figures() {
    let storage = Storage::memory().unwrap();
    create_grammar_fixture(&storage, "VecGrammar").await;
    let invalid = |reason: &str| format!("Invalid SearchConditionExpression: {reason}");

    let v = json!({":v": {"N": "20"}});
    let nots = |count: usize| format!("{}price = :v", "NOT ".repeat(count));
    // An odd number of NOTs: every item but the two priced 20.
    assert_eq!(
        grammar_keys(&storage, "nohash", &nots(299), &v).await.len(),
        5
    );
    for (count, reported) in [(300, 301), (301, 302)] {
        assert_eq!(
            grammar_refusal(&storage, "VecGrammar", "nohash", &nots(count), &v).await,
            invalid(&format!(
                "The expression contains too many operators; operator count: {reported}"
            ))
        );
    }

    let padded = |len: usize| {
        let base = "tenant = :t AND price > :v";
        format!("{base}{}", " ".repeat(len - base.len()))
    };
    let tv = json!({":t": {"S": "t1"}, ":v": {"N": "1"}});
    assert_eq!(
        grammar_keys(&storage, "fil", &padded(4096), &tv)
            .await
            .len(),
        5
    );
    assert_eq!(
        grammar_refusal(&storage, "VecGrammar", "fil", &padded(4097), &tv).await,
        invalid("Expression size has exceeded the maximum allowed size;")
    );

    for (length, accepted) in [(255, true), (256, false)] {
        let key = format!(":{}", "v".repeat(length - 1));
        let expression = format!("tenant = :t AND price > {key}");
        let values = json!({":t": {"S": "t1"}, key: {"N": "1"}});
        if accepted {
            assert_eq!(
                grammar_keys(&storage, "fil", &expression, &values)
                    .await
                    .len(),
                5
            );
        } else {
            assert_eq!(
                grammar_refusal(&storage, "VecGrammar", "fil", &expression, &values).await,
                "ExpressionAttributeValues contains invalid key: The expression attribute map \
                 contains a key that is too long; size of key: 256"
            );
        }
    }

    let listing = |count: usize| {
        let mut values = serde_json::Map::new();
        values.insert(":t".to_string(), json!({"S": "t1"}));
        let names: Vec<String> = (0..count)
            .map(|i| {
                values.insert(format!(":i{i}"), json!({"N": (i + 1).to_string()}));
                format!(":i{i}")
            })
            .collect();
        (names.join(", "), json!(values))
    };
    let (hundred, values) = listing(100);
    let expression = format!("tenant = :t AND price IN ({hundred})");
    assert_eq!(
        grammar_keys(&storage, "fil", &expression, &values).await,
        ["p1", "p2", "p3", "p4", "p5"]
    );
    let (hundred_and_one, values) = listing(101);
    let expression = format!("tenant = :t AND price IN ({hundred_and_one})");
    assert_eq!(
        grammar_refusal(&storage, "VecGrammar", "fil", &expression, &values).await,
        invalid("The IN operator is provided with too many operands; number of operands: 101")
    );
    let expression =
        format!("tenant = :t AND price BETWEEN :i5 AND :i0 AND price IN ({hundred_and_one})");
    assert_eq!(
        grammar_refusal(&storage, "VecGrammar", "fil", &expression, &values).await,
        invalid(
            "The BETWEEN operator requires upper bound to be greater than or equal to lower \
             bound; lower bound operand: AttributeValue: {N:6}, upper bound operand: \
             AttributeValue: {N:1}"
        )
    );
}

/// Parentheses that group nothing are refused at any depth, alone or inside a
/// larger expression, before the table is looked up. One pair, and pairs
/// that group an OR, are accepted, and so is NOT nested in parentheses up to
/// the operator limit (captured eu-west-2 and us-west-2, 2 December 2026, on
/// a table that doesn't exist).
#[tokio::test(flavor = "current_thread")]
async fn redundant_parentheses_are_refused_at_any_depth_and_others_are_not() {
    let storage = Storage::memory().unwrap();
    let v = json!({":v": {"N": "20"}});
    let redundant = "Invalid SearchConditionExpression: The expression has redundant parentheses;";
    let wrapped = |depth: usize| format!("{}price = :v{}", "(".repeat(depth), ")".repeat(depth));
    let not_nested =
        |depth: usize| format!("{}price = :v{}", "NOT (".repeat(depth), ")".repeat(depth));

    let cases = [
        (wrapped(2), redundant.to_string()),
        (wrapped(200), redundant.to_string()),
        (
            "price = :v AND ((price = :v))".to_string(),
            redundant.to_string(),
        ),
        (wrapped(1), "Requested resource not found".to_string()),
        (
            "price = :v AND (price = :v)".to_string(),
            "Requested resource not found".to_string(),
        ),
        (
            "((price = :v OR price = :v) AND price = :v)".to_string(),
            "Requested resource not found".to_string(),
        ),
        (not_nested(299), "Requested resource not found".to_string()),
        (
            not_nested(300),
            "Invalid SearchConditionExpression: The expression contains too many operators; \
             operator count: 301"
                .to_string(),
        ),
    ];
    for (expression, expected) in cases {
        assert_eq!(
            grammar_refusal(&storage, "NoSuchTable", "fil", &expression, &v).await,
            expected,
            "{expression}"
        );
    }
}

/// Not captured, and answered by the Developer Guide's filter reference or by
/// the captured rules: a nested path inside OR, NOT, IN or BETWEEN, another
/// attribute's name in an IN list or as a BETWEEN bound, the BETWEEN bound
/// checks and the functions are all expression checks, so a table or an index
/// that doesn't exist gets them too. A BETWEEN or IN whose first operand is a
/// value keeps the message DynamoDB gave such shapes before November 2026.
#[tokio::test(flavor = "current_thread")]
async fn expression_faults_are_reported_ahead_of_a_missing_table_or_index() {
    let storage = Storage::memory().unwrap();
    create_grammar_fixture(&storage, "VecGrammar").await;
    let invalid = |reason: &str| format!("Invalid SearchConditionExpression: {reason}");
    let nested = invalid("SearchConditionExpression cannot have conditions on nested attributes");

    let cases = [
        (
            "tenant = :t AND (category.x = :s1 OR price = :n10)",
            nested.clone(),
        ),
        ("tenant = :t AND NOT category.x = :s1", nested.clone()),
        ("tenant = :t AND category.x IN (:s1)", nested.clone()),
        (
            "tenant = :t AND price.x BETWEEN :n10 AND :n20",
            nested.clone(),
        ),
        (
            "tenant = :t AND attribute_not_exists(category.x)",
            nested.clone(),
        ),
        (
            "tenant = :t AND price IN (:n10, #a)",
            invalid(
                "The IN operator list must contain only expression attribute values (:value), \
                 not attribute names",
            ),
        ),
        (
            "tenant = :t AND price BETWEEN #a AND :n20",
            invalid(
                "The BETWEEN operator bounds must be expression attribute values (:value), not \
                 attribute names",
            ),
        ),
        (
            "tenant = :t AND price BETWEEN :n20 AND :n10",
            invalid(
                "The BETWEEN operator requires upper bound to be greater than or equal to lower \
                 bound; lower bound operand: AttributeValue: {N:20}, upper bound operand: \
                 AttributeValue: {N:10}",
            ),
        ),
        (
            "tenant = :t AND price BETWEEN :n10 AND :s1",
            invalid(
                "The BETWEEN operator requires same data type for lower and upper bounds; lower \
                 bound operand: AttributeValue: {N:10}, upper bound operand: AttributeValue: \
                 {S:c1}",
            ),
        ),
        (
            "tenant = :t AND NOT contains(category, :s1)",
            invalid("The function is not allowed in a search condition; function: contains"),
        ),
        // A function's name is read in any case and named in lower case.
        (
            "tenant = :t AND Size(category) > :n10",
            invalid("The function is not allowed in a search condition; function: size"),
        ),
        (
            "tenant = :t AND category = :undefined AND contains(category, :s1)",
            invalid(
                "An expression attribute value used in expression is not defined; attribute \
                 value: :undefined",
            ),
        ),
        (
            "tenant = :t AND :n10 BETWEEN :n10 AND :n20",
            invalid("Invalid comparator used in SearchConditionExpression"),
        ),
        (
            "tenant = :t AND :n10 IN (:n20)",
            invalid("Invalid comparator used in SearchConditionExpression"),
        ),
    ];
    for (expression, expected) in cases {
        let values = grammar_values(expression);
        let names = if expression.contains("#a") {
            json!({"#a": "bdata"})
        } else {
            json!({})
        };
        for (table, index) in [
            ("VecGrammar", "fil"),
            ("NoSuchTable", "fil"),
            ("VecGrammar", "no-such-index"),
        ] {
            let req = grammar_search(table, index, expression, &values, &names);
            assert_eq!(
                refusal(&storage, req).await,
                expected,
                "{expression} on {table}/{index}"
            );
        }
    }
}

/// `attribute_not_exists` on the HASH attribute is refused as any other
/// operator on it is (the Developer Guide's filter reference;
/// `attribute_exists` captured eu-west-2 and us-west-2, 2 December 2026).
#[tokio::test(flavor = "current_thread")]
async fn attribute_not_exists_on_the_hash_attribute_is_refused() {
    let storage = Storage::memory().unwrap();
    create_grammar_fixture(&storage, "VecGrammar").await;

    assert_eq!(
        grammar_refusal(
            &storage,
            "VecGrammar",
            "fil",
            "tenant = :t AND attribute_not_exists(tenant)",
            &json!({":t": {"S": "t1"}})
        )
        .await,
        "SearchConditionExpression must use = on the HASH attribute, not inside OR or NOT; \
         HASH attribute: tenant"
    );
}

/// A request built in Rust, without serde, gets the same answers: the
/// existence functions and the operators on a missing attribute, two `=` on a
/// filter attribute, the condition limit and the order of faults.
#[tokio::test(flavor = "current_thread")]
async fn a_request_built_in_rust_meets_the_filter_grammar() {
    use dynoxide::types::AttributeValue;
    use std::collections::HashMap;

    let storage = Storage::memory().unwrap();
    create_grammar_fixture(&storage, "VecGrammar").await;
    let lifecycle = VectorIndexLifecycle::new();

    let request = |expression: &str| {
        let values: HashMap<String, AttributeValue> = [
            (":t", AttributeValue::S("t1".to_string())),
            (":c", AttributeValue::S("c1".to_string())),
            (":p", AttributeValue::N("20".to_string())),
        ]
        .into_iter()
        .filter(|(name, _)| expression.contains(name))
        .map(|(name, value)| (name.to_string(), value))
        .collect();
        SearchVectorsRequest {
            table_name: "VecGrammar".to_string(),
            index_name: "fil".to_string(),
            search_vector: n_vec_values(&["1", "0", "0"]),
            top_k: 10,
            search_condition_expression: Some(expression.to_string()),
            expression_attribute_values: (!values.is_empty()).then_some(values),
            ..Default::default()
        }
    };
    let keys = |expression: &'static str| {
        let (storage, lifecycle) = (&storage, &lifecycle);
        let req = request(expression);
        async move {
            let resp = dynoxide::actions::search_vectors::execute(storage, req, lifecycle)
                .await
                .unwrap_or_else(|e| panic!("{expression}: {e}"));
            let mut pks: Vec<String> = scores(&resp).into_iter().map(|(pk, _)| pk).collect();
            pks.sort();
            pks
        }
    };
    let refused = |expression: String| {
        let (storage, lifecycle) = (&storage, &lifecycle);
        let req = request(&expression);
        async move {
            dynoxide::actions::search_vectors::execute(storage, req, lifecycle)
                .await
                .unwrap_err()
                .to_string()
        }
    };

    assert_eq!(
        keys("tenant = :t AND attribute_not_exists(category)").await,
        ["p4"]
    );
    assert_eq!(
        keys("tenant = :t AND category <> :c").await,
        ["p3", "p4", "p5", "p6"]
    );
    assert_eq!(
        keys("tenant = :t AND price = :p AND price = :p").await,
        ["p2", "p5"]
    );
    assert_eq!(
        refused(format!("tenant = :t{}", " AND price = :p".repeat(50))).await,
        "Invalid SearchConditionExpression: The expression contains too many conditions; \
         number of conditions: 51, maximum: 50"
    );
    assert_eq!(
        refused("tenant = :t AND price = :nope AND name = :t".to_string()).await,
        "Invalid SearchConditionExpression: An expression attribute value used in expression \
         is not defined; attribute value: :nope"
    );
    assert_eq!(
        refused("tenant = :t AND tenant = :t".to_string()).await,
        "SearchConditionExpression must contain only one condition on the HASH attribute; to \
         search more than one HASH value, make one SearchVectors call for each value"
    );
}

/// The reading SearchVectors gives its expression is its own. A Scan's
/// FilterExpression still refuses a reserved word as it is read, ahead of an
/// undefined value written before it, and still reports the operator count
/// it had reached when it stopped.
#[tokio::test(flavor = "current_thread")]
async fn a_scan_filter_keeps_its_own_answers() {
    let storage = Storage::memory().unwrap();
    create_grammar_fixture(&storage, "VecGrammar").await;

    let scan_refusal = |expression: String| {
        let storage = &storage;
        async move {
            let req: dynoxide::actions::scan::ScanRequest = serde_json::from_value(json!({
                "TableName": "VecGrammar",
                "FilterExpression": expression,
                "ExpressionAttributeValues": {":v": {"N": "20"}}
            }))
            .unwrap();
            dynoxide::actions::scan::execute(storage, req)
                .await
                .unwrap_err()
                .to_string()
        }
    };
    assert_eq!(
        scan_refusal("price = :nope AND name = :v".to_string()).await,
        "Invalid FilterExpression: Attribute name is a reserved keyword; reserved keyword: name"
    );
    assert_eq!(
        scan_refusal(format!("{}price = :v", "NOT ".repeat(301))).await,
        "Invalid FilterExpression: The expression contains too many operators; operator count: \
         301"
    );
}

/// Fault orders captured on an index with `tenant` as HASH and `category`
/// and `price` as filter attributes (eu-west-2 and us-west-2, 3 December
/// 2026, the same in both regions and on an immediate repeat):
///
/// - a syntax error written after a reserved word or an undefined value is
///   the fault reported, but an unknown function is not a syntax error, so a
///   reserved word before one is;
/// - a comparison's first operand is checked for its own fault before the
///   comparison is checked for its count of attribute names, and a nested
///   path is no fault there;
/// - a reserved word inside `size()` comes before the `size` function.
#[tokio::test(flavor = "current_thread")]
async fn faults_captured_on_3_december_are_reported_in_their_captured_order() {
    let storage = Storage::memory().unwrap();
    create_grammar_fixture(&storage, "VecGrammar").await;
    let invalid = |reason: &str| format!("Invalid SearchConditionExpression: {reason}");
    let syntax = invalid(r#"Syntax error; token: "<EOF>", near: "AND""#);
    let reserved = invalid("Attribute name is a reserved keyword; reserved keyword: name");
    let t = json!({"S": "t1"});
    let p = json!({"N": "20"});

    let cases = [
        (
            "tenant = :t AND name = :p AND",
            json!({":t": t, ":p": p}),
            syntax.clone(),
        ),
        (
            "tenant = :t AND price = :nope AND",
            json!({":t": t}),
            syntax.clone(),
        ),
        (
            "tenant = :t AND price = :p AND name = :p AND",
            json!({":t": t, ":p": p}),
            syntax.clone(),
        ),
        (
            "tenant = :t AND name = :p AND foo(price)",
            json!({":t": t, ":p": p}),
            reserved.clone(),
        ),
        ("name = category", json!({}), reserved.clone()),
        (
            "#nope = category",
            json!({}),
            invalid(
                "An expression attribute name used in the document path is not defined; \
                 attribute name: #nope",
            ),
        ),
        (
            ":nope = :p",
            json!({":p": p}),
            invalid(
                "An expression attribute value used in expression is not defined; attribute \
                 value: :nope",
            ),
        ),
        (
            "category.x = price",
            json!({}),
            invalid(
                "Invalid condition in SearchConditionExpression: Multiple attribute names used \
                 in one condition",
            ),
        ),
        ("size(name) > :p", json!({":p": p}), reserved.clone()),
    ];
    let mut wrong = Vec::new();
    for (expression, values, expected) in &cases {
        let got = grammar_refusal(&storage, "VecGrammar", "fil", expression, values).await;
        if got != *expected {
            wrong.push(format!("{expression}\n  got:  {got}\n  want: {expected}"));
        }
    }
    assert!(
        wrong.is_empty(),
        "{} of {} answered otherwise:\n{}",
        wrong.len(),
        cases.len(),
        wrong.join("\n")
    );
}

/// A fault in any condition, written before or after the HASH condition, is
/// reported ahead of the 50-condition limit, and 51 conditions without one
/// still get the limit's message (captured eu-west-2 and us-west-2, 3
/// December 2026). The operator limit is held to the same order; that was not
/// captured.
#[tokio::test(flavor = "current_thread")]
async fn a_fault_in_any_condition_is_reported_ahead_of_the_limits() {
    let storage = Storage::memory().unwrap();
    create_grammar_fixture(&storage, "VecGrammar").await;
    let invalid = |reason: &str| format!("Invalid SearchConditionExpression: {reason}");
    let undefined = invalid(
        "An expression attribute value used in expression is not defined; attribute value: :nope",
    );
    let reserved = invalid("Attribute name is a reserved keyword; reserved keyword: name");

    // `tenant = :t`, 49 valid conditions and one faulty one: 51 in all, the
    // faulty one first, straight after the HASH condition, or last.
    for (faulty, expected) in [("price = :nope", &undefined), ("name = :c0", &reserved)] {
        for at in [0, 1, 50] {
            let (mut parts, mut values) = price_conditions(49);
            parts.insert(0, "tenant = :t".to_string());
            values.insert(":t".to_string(), json!({"S": "t1"}));
            parts.insert(at, faulty.to_string());
            let expression = parts.join(" AND ");
            assert_eq!(
                grammar_refusal(&storage, "VecGrammar", "fil", &expression, &json!(values)).await,
                *expected,
                "{faulty} at {at}"
            );
        }
    }

    let (mut parts, mut values) = price_conditions(50);
    parts.insert(0, "tenant = :t".to_string());
    values.insert(":t".to_string(), json!({"S": "t1"}));
    assert_eq!(
        grammar_refusal(
            &storage,
            "VecGrammar",
            "fil",
            &parts.join(" AND "),
            &json!(values)
        )
        .await,
        invalid(
            "The expression contains too many conditions; number of conditions: 51, maximum: 50"
        )
    );

    let v = json!({":v": {"N": "20"}});
    assert_eq!(
        grammar_refusal(
            &storage,
            "VecGrammar",
            "nohash",
            &format!("{}price = :nope AND price = :v", "NOT ".repeat(301)),
            &v
        )
        .await,
        undefined
    );
}
