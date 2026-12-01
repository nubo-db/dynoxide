//! Vector index answers as a client sees them over HTTP: the refusal of an
//! INCLUDE projection with no attributes, the two SearchVectors comparator
//! messages, Scan's refusal of a vector index, and the search capacity figure.
//!
//! The comparator messages were captured in every DynamoDB region that
//! answered on 21 November 2026, and the comparator rules and their order
//! against a missing table or index in eu-west-2 and us-west-2 on 30 November
//! 2026. The rest was captured in eu-west-2 on 29 November 2026.

#![cfg(feature = "http-server")]

use dynoxide::Database;
use serde_json::{Value, json};

async fn start() -> String {
    let db = Database::memory().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        dynoxide::server::serve_on(listener, db).await;
    });
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    format!("http://{addr}")
}

async fn send(url: &str, operation: &str, body: Value) -> (u16, Value) {
    let resp = reqwest::Client::new()
        .post(url)
        .header("x-amz-target", format!("DynamoDB_20120810.{operation}"))
        .header("content-type", "application/x-amz-json-1.0")
        .header(
            "authorization",
            "AWS4-HMAC-SHA256 Credential=fakekey/20260101/eu-west-2/dynamodb/aws4_request, SignedHeaders=host;x-amz-date;x-amz-target, Signature=fakesig",
        )
        .header("x-amz-date", "20260101T000000Z")
        .body(body.to_string())
        .send()
        .await
        .unwrap();
    let status = resp.status().as_u16();
    let text = resp.text().await.unwrap();
    (status, serde_json::from_str(&text).unwrap_or(Value::Null))
}

async fn ok(url: &str, operation: &str, body: Value) -> Value {
    let (status, resp) = send(url, operation, body.clone()).await;
    assert_eq!(status, 200, "{operation} {body}: {resp}");
    resp
}

/// The type and message `body` is refused with.
async fn refusal(url: &str, operation: &str, body: Value) -> (String, String) {
    let (status, resp) = send(url, operation, body.clone()).await;
    assert_eq!(status, 400, "{operation} {body}: {resp}");
    let kind = resp["__type"].as_str().unwrap();
    (
        kind.rsplit('#').next().unwrap().to_string(),
        resp["message"].as_str().unwrap().to_string(),
    )
}

fn validation(message: &str) -> (String, String) {
    ("ValidationException".to_string(), message.to_string())
}

fn n_vec(ns: &[f64]) -> Value {
    json!(
        ns.iter()
            .map(|n| json!({"N": format!("{n:?}")}))
            .collect::<Vec<_>>()
    )
}

fn vector_index(name: &str, attribute: &str, dimensions: u32, projection: Value) -> Value {
    json!({
        "IndexName": name,
        "VectorAttribute": {"AttributeName": attribute},
        "Dimensions": dimensions,
        "DistanceFunction": "COSINE",
        "Projection": projection
    })
}

fn table_with(name: &str, vector_indexes: Value) -> Value {
    json!({
        "TableName": name,
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST",
        "VectorIndexes": vector_indexes
    })
}

#[tokio::test]
async fn create_table_refuses_a_vector_index_including_no_attributes() {
    let url = start().await;

    let listed = json!({"ProjectionType": "INCLUDE", "NonKeyAttributes": ["extra"]});
    ok(
        &url,
        "CreateTable",
        table_with(
            "Listed",
            json!([vector_index("idx", "emb", 16, listed.clone())]),
        ),
    )
    .await;
    let described = ok(&url, "DescribeTable", json!({"TableName": "Listed"})).await;
    assert_eq!(described["Table"]["VectorIndexes"][0]["Projection"], listed);

    assert_eq!(
        refusal(
            &url,
            "CreateTable",
            table_with(
                "Bare",
                json!([vector_index(
                    "idx",
                    "emb",
                    16,
                    json!({"ProjectionType": "INCLUDE"})
                )]),
            ),
        )
        .await,
        validation(
            "One or more parameter values were invalid: ProjectionType is INCLUDE, but \
             NonKeyAttributes is not specified"
        )
    );
    assert_eq!(
        refusal(&url, "DescribeTable", json!({"TableName": "Bare"})).await,
        (
            "ResourceNotFoundException".to_string(),
            "Requested resource not found: Table: Bare not found".to_string()
        )
    );
}

#[tokio::test]
async fn search_vectors_words_a_comparator_by_the_element_it_is_used_on() {
    let url = start().await;
    let mut table = table_with(
        "Schema",
        json!([{
            "IndexName": "schema",
            "VectorAttribute": {"AttributeName": "embedding"},
            "Dimensions": 3,
            "DistanceFunction": "COSINE",
            "Projection": {"ProjectionType": "ALL"},
            "SearchSchema": [
                {"AttributeName": "tenant", "SearchSchemaElementType": "HASH"},
                {"AttributeName": "category", "SearchSchemaElementType": "INLINE_FILTER"}
            ]
        }]),
    );
    table["AttributeDefinitions"] = json!([
        {"AttributeName": "pk", "AttributeType": "S"},
        {"AttributeName": "tenant", "AttributeType": "S"},
        {"AttributeName": "category", "AttributeType": "S"}
    ]);
    ok(&url, "CreateTable", table).await;

    let search = |expression: &str, values: Value| {
        json!({
            "TableName": "Schema", "IndexName": "schema",
            "SearchVector": n_vec(&[1.0, 0.0, 0.0]), "TopK": 1,
            "SearchConditionExpression": expression,
            "ExpressionAttributeValues": values
        })
    };
    assert_eq!(
        refusal(
            &url,
            "SearchVectors",
            search("tenant < :t", json!({":t": {"S": "t9"}})),
        )
        .await,
        validation(
            "SearchConditionExpression must use = on the HASH attribute, not inside OR or \
             NOT; HASH attribute: tenant"
        )
    );
    assert_eq!(
        refusal(
            &url,
            "SearchVectors",
            search(
                "tenant = :t AND category < :c",
                json!({":t": {"S": "t1"}, ":c": {"S": "c9"}}),
            ),
        )
        .await,
        validation(
            "SearchConditionExpression allows this operator only on Number (N) attributes; \
             operator: <, attribute: category, attribute type: S"
        )
    );
}

/// The table, then the index, are settled before the comparator rules, so a
/// comparison the index would refuse gets the missing table or index. A range
/// on a Number filter attribute is applied, and one written value first is
/// read as the comparison it states.
#[tokio::test]
async fn search_vectors_settles_the_table_and_index_before_the_condition() {
    let url = start().await;
    let mut table = table_with(
        "Ranges",
        json!([{
            "IndexName": "filters",
            "VectorAttribute": {"AttributeName": "embedding"},
            "Dimensions": 3,
            "DistanceFunction": "COSINE",
            "Projection": {"ProjectionType": "ALL"},
            "SearchSchema": [
                {"AttributeName": "tenant", "SearchSchemaElementType": "HASH"},
                {"AttributeName": "category", "SearchSchemaElementType": "INLINE_FILTER"},
                {"AttributeName": "price", "SearchSchemaElementType": "INLINE_FILTER"}
            ]
        }]),
    );
    table["AttributeDefinitions"] = json!([
        {"AttributeName": "pk", "AttributeType": "S"},
        {"AttributeName": "tenant", "AttributeType": "S"},
        {"AttributeName": "category", "AttributeType": "S"},
        {"AttributeName": "price", "AttributeType": "N"}
    ]);
    ok(&url, "CreateTable", table).await;
    for (pk, tenant, price) in [("p1", "t1", "10"), ("p2", "t1", "20"), ("p3", "t2", "20")] {
        ok(
            &url,
            "PutItem",
            json!({"TableName": "Ranges", "Item": {
                "pk": {"S": pk}, "tenant": {"S": tenant}, "category": {"S": "c1"},
                "price": {"N": price}, "embedding": {"L": n_vec(&[1.0, 0.0, 0.0])}
            }}),
        )
        .await;
    }

    let search = |table: &str, index: &str, expression: &str| {
        let mut values = serde_json::Map::new();
        for (name, value) in [
            (":t", json!({"S": "t1"})),
            (":c", json!({"S": "c2"})),
            (":lo", json!({"N": "15"})),
        ] {
            if expression.contains(name) {
                values.insert(name.to_string(), value);
            }
        }
        json!({
            "TableName": table, "IndexName": index,
            "SearchVector": n_vec(&[1.0, 0.0, 0.0]), "TopK": 10,
            "SearchConditionExpression": expression,
            "ExpressionAttributeValues": values
        })
    };
    for expression in [
        "tenant < :t",
        "tenant = :t AND category < :c",
        "category < :c",
    ] {
        assert_eq!(
            refusal(
                &url,
                "SearchVectors",
                search("Missing", "filters", expression)
            )
            .await,
            (
                "ResourceNotFoundException".to_string(),
                "Requested resource not found".to_string()
            ),
            "{expression}"
        );
        assert_eq!(
            refusal(&url, "SearchVectors", search("Ranges", "nope", expression)).await,
            validation("The table does not have the specified index: nope"),
            "{expression}"
        );
    }

    assert_eq!(
        refusal(
            &url,
            "SearchVectors",
            search("Ranges", "filters", ":t < tenant")
        )
        .await,
        validation(
            "SearchConditionExpression must use = on the HASH attribute, not inside OR or \
             NOT; HASH attribute: tenant"
        )
    );
    assert_eq!(
        refusal(
            &url,
            "SearchVectors",
            search("Ranges", "filters", "category < :c")
        )
        .await,
        validation(
            "SearchConditionExpression must have all HASH attributes in configured SearchSchema"
        )
    );
    for expression in ["tenant = :t AND price > :lo", "tenant = :t AND :lo < price"] {
        let found = ok(
            &url,
            "SearchVectors",
            search("Ranges", "filters", expression),
        )
        .await;
        let pks: Vec<&str> = found["SearchResults"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["Item"]["pk"]["S"].as_str().unwrap())
            .collect();
        assert_eq!(pks, ["p2"], "{expression}");
    }
}

#[tokio::test]
async fn scan_and_query_refuse_a_vector_index_with_a_full_stop() {
    let url = start().await;
    ok(
        &url,
        "CreateTable",
        table_with(
            "Refused",
            json!([vector_index(
                "vec-idx",
                "Embedding",
                2,
                json!({"ProjectionType": "ALL"})
            )]),
        ),
    )
    .await;

    assert_eq!(
        refusal(
            &url,
            "Query",
            json!({
                "TableName": "Refused", "IndexName": "vec-idx",
                "KeyConditionExpression": "pk = :pk",
                "ExpressionAttributeValues": {":pk": {"S": "item-a"}}
            }),
        )
        .await,
        validation("Query operation not supported on this index type.")
    );
    assert_eq!(
        refusal(
            &url,
            "Scan",
            json!({"TableName": "Refused", "IndexName": "vec-idx"}),
        )
        .await,
        validation("Scan operation not supported on this index type.")
    );
}

/// 25 items, each with a 4-dimension and a 128-dimension vector. One result
/// from the small index reports the 1024.0 floor and nothing else, under TOTAL
/// and INDEXES, the large index reports more for 25 results than for one, and
/// more for a result that carries its vector than for one that doesn't.
#[tokio::test]
async fn search_capacity_is_floored_and_grows_with_top_k() {
    let url = start().await;
    let all = json!({"ProjectionType": "ALL"});
    ok(
        &url,
        "CreateTable",
        table_with(
            "Scale",
            json!([
                vector_index("idx-small", "emb_small", 4, all.clone()),
                vector_index("idx-big", "emb_big", 128, all)
            ]),
        ),
    )
    .await;
    let small = n_vec(&[1.0, 0.0, 0.0, 0.0]);
    let big = |second: f64| {
        let mut elements = vec![0.0; 128];
        elements[0] = 1.0;
        elements[1] = second;
        n_vec(&elements)
    };
    for i in 0..25 {
        ok(
            &url,
            "PutItem",
            json!({"TableName": "Scale", "Item": {
                "pk": {"S": format!("v{i}")},
                "emb_small": {"L": small},
                "emb_big": {"L": big(f64::from(i) * 0.001)}
            }}),
        )
        .await;
    }

    for mode in ["TOTAL", "INDEXES"] {
        let found = ok(
            &url,
            "SearchVectors",
            json!({
                "TableName": "Scale", "IndexName": "idx-small", "TopK": 1,
                "SearchVector": small, "ReturnConsumedCapacity": mode
            }),
        )
        .await;
        assert_eq!(found["SearchResults"].as_array().unwrap().len(), 1);
        assert_eq!(
            found["ConsumedCapacity"],
            json!({"VectorSearchRequestBytes": 1024.0}),
            "{mode}"
        );
    }

    let mut figures = Vec::new();
    for top_k in [1, 25] {
        let found = ok(
            &url,
            "SearchVectors",
            json!({
                "TableName": "Scale", "IndexName": "idx-big", "TopK": top_k,
                "SearchVector": big(0.0), "ReturnConsumedCapacity": "TOTAL"
            }),
        )
        .await;
        assert_eq!(found["SearchResults"].as_array().unwrap().len(), top_k);
        figures.push(
            found["ConsumedCapacity"]["VectorSearchRequestBytes"]
                .as_f64()
                .unwrap(),
        );
    }
    assert!(
        figures[1] > figures[0],
        "TopK 25 reported {}, not more than TopK 1's {}",
        figures[1],
        figures[0]
    );

    // A result carrying its vector adds 4 x 128 + 1 bytes.
    let mut projected = Vec::new();
    for projection in ["pk", "pk, emb_big"] {
        let found = ok(
            &url,
            "SearchVectors",
            json!({
                "TableName": "Scale", "IndexName": "idx-big", "TopK": 1,
                "SearchVector": big(0.0), "ReturnConsumedCapacity": "TOTAL",
                "ProjectionExpression": projection
            }),
        )
        .await;
        projected.push(
            found["ConsumedCapacity"]["VectorSearchRequestBytes"]
                .as_f64()
                .unwrap(),
        );
    }
    assert_eq!(projected[1] - projected[0], 513.0);
}
