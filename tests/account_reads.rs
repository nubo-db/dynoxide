//! DescribeLimits and DescribeEndpoints.
//!
//! DescribeLimits gives DynamoDB's initial default quotas from the developer
//! guide's quotas page: 40,000 read and write capacity units per table and
//! 80,000 per account. DescribeEndpoints gives the address the request was
//! sent to, so a client that follows it stays on Dynoxide, and `localhost`
//! to a caller with no request address.

#![cfg(feature = "http-server")]

use dynoxide::Database;
use dynoxide::actions::describe_endpoints::DescribeEndpointsRequest;
use dynoxide::actions::describe_limits::DescribeLimitsRequest;
use serde_json::{Value, json};

async fn start_server() -> String {
    let db = Database::memory().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(dynoxide::server::serve_on(listener, db));
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    url
}

async fn call(url: &str, operation: &str, body: Value) -> (u16, Value) {
    let response = reqwest::Client::new()
        .post(url)
        .header("x-amz-target", format!("DynamoDB_20120810.{operation}"))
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
    let status = response.status().as_u16();
    (status, response.json().await.unwrap())
}

#[tokio::test]
async fn describe_limits_gives_the_default_quotas_over_http() {
    let url = start_server().await;
    let (status, answer) = call(&url, "DescribeLimits", json!({})).await;
    assert_eq!(status, 200, "{answer}");
    assert_eq!(
        answer,
        json!({
            "AccountMaxReadCapacityUnits": 80000,
            "AccountMaxWriteCapacityUnits": 80000,
            "TableMaxReadCapacityUnits": 40000,
            "TableMaxWriteCapacityUnits": 40000
        })
    );
}

#[tokio::test]
async fn describe_endpoints_gives_the_address_the_request_was_sent_to() {
    let url = start_server().await;
    let (status, answer) = call(&url, "DescribeEndpoints", json!({})).await;
    assert_eq!(status, 200, "{answer}");
    let host = url.trim_start_matches("http://");
    assert_eq!(
        answer,
        json!({"Endpoints": [{"Address": host, "CachePeriodInMinutes": 1440}]})
    );
}

#[test]
fn the_typed_api_gives_the_same_quotas_and_localhost() {
    let db = Database::memory().unwrap();
    let limits = db
        .describe_limits(DescribeLimitsRequest::default())
        .unwrap();
    assert_eq!(limits.table_max_read_capacity_units, 40_000);
    assert_eq!(limits.table_max_write_capacity_units, 40_000);
    assert_eq!(limits.account_max_read_capacity_units, 80_000);
    assert_eq!(limits.account_max_write_capacity_units, 80_000);

    let endpoints = db
        .describe_endpoints(DescribeEndpointsRequest::default())
        .unwrap();
    assert_eq!(endpoints.endpoints.len(), 1);
    assert_eq!(endpoints.endpoints[0].address, "localhost");
    assert_eq!(endpoints.endpoints[0].cache_period_in_minutes, 1440);
}
