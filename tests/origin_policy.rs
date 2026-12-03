//! Which browser origins the DynamoDB listener answers.
//!
//! A browser adds `Origin` to every request a page makes that is not a plain
//! GET or HEAD, so the header says which page is asking. SDKs and CLIs send
//! none. These tests pin that a page served from the machine itself is
//! answered, that any other page is refused before an operation runs, and
//! that a request with no `Origin` is untouched.

#![cfg(feature = "http-server")]

use dynoxide::Database;
use reqwest::header::HeaderMap;
use serde_json::{Value, json};

const FOREIGN: &str = "http://attacker.example:8080";

/// A server on a port the OS picked, started through the public entry point
/// that takes a listener. The listener is bound before this returns, so a
/// request sent straight away waits in the accept queue.
async fn start_default() -> String {
    let db = Database::memory().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(dynoxide::server::serve_on(listener, db));
    url
}

/// A DynamoDB call with everything the listener asks of one, and `origins`
/// as its `Origin` headers, one header per entry.
async fn call(url: &str, operation: &str, body: Value, origins: &[&str]) -> reqwest::Response {
    let mut request = reqwest::Client::new()
        .post(url)
        .header("x-amz-target", format!("DynamoDB_20120810.{operation}"))
        .header("content-type", "application/x-amz-json-1.0")
        .header(
            "authorization",
            "AWS4-HMAC-SHA256 Credential=fakekey/20260101/us-east-1/dynamodb/aws4_request, \
             SignedHeaders=host;x-amz-date;x-amz-target, Signature=fakesig",
        )
        .header("x-amz-date", "20260101T000000Z")
        .body(body.to_string());
    for origin in origins {
        request = request.header("origin", *origin);
    }
    request.send().await.unwrap()
}

async fn preflight(url: &str, origin: &str) -> reqwest::Response {
    reqwest::Client::new()
        .request(reqwest::Method::OPTIONS, url)
        .header("origin", origin)
        .header("access-control-request-method", "POST")
        .header(
            "access-control-request-headers",
            "x-amz-target,content-type",
        )
        .send()
        .await
        .unwrap()
}

async fn table_names(url: &str) -> Vec<String> {
    let response = call(url, "ListTables", json!({}), &[]).await;
    assert_eq!(response.status(), 200);
    let body: Value = response.json().await.unwrap();
    body["TableNames"]
        .as_array()
        .unwrap()
        .iter()
        .map(|name| name.as_str().unwrap().to_owned())
        .collect()
}

fn create_table(name: &str) -> Value {
    json!({
        "TableName": name,
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST"
    })
}

fn header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).map(|value| value.to_str().unwrap())
}

/// Every `Access-Control-*` header name on a response.
fn cors_headers(headers: &HeaderMap) -> Vec<String> {
    headers
        .keys()
        .map(|name| name.as_str().to_owned())
        .filter(|name| name.starts_with("access-control-"))
        .collect()
}

fn varies_on_origin(headers: &HeaderMap) -> bool {
    headers.get_all("vary").iter().any(|value| {
        value
            .to_str()
            .unwrap()
            .split(',')
            .any(|field| field.trim().eq_ignore_ascii_case("origin"))
    })
}

/// A refusal: 403, and nothing a browser would read as permission.
fn assert_refused(response: &reqwest::Response, what: &str) {
    assert_eq!(response.status(), 403, "{what}");
    assert_eq!(
        cors_headers(response.headers()),
        Vec::<String>::new(),
        "{what}: a refusal carries no Access-Control-* header"
    );
}

#[tokio::test]
async fn a_request_with_no_origin_is_served_with_no_cors_headers() {
    let url = start_default().await;
    let response = call(&url, "ListTables", json!({}), &[]).await;
    assert_eq!(response.status(), 200);
    assert_eq!(cors_headers(response.headers()), Vec::<String>::new());
    assert!(!varies_on_origin(response.headers()));
}

#[tokio::test]
async fn a_loopback_origin_is_served_and_named_in_the_answer() {
    let url = start_default().await;
    let response = call(&url, "ListTables", json!({}), &["http://localhost:3000"]).await;
    assert_eq!(response.status(), 200);
    assert_eq!(
        header(response.headers(), "access-control-allow-origin"),
        Some("http://localhost:3000")
    );
    assert!(varies_on_origin(response.headers()));
}

#[tokio::test]
async fn an_https_loopback_origin_is_served_and_named_in_the_answer() {
    let url = start_default().await;
    let response = call(&url, "ListTables", json!({}), &["https://localhost:3000"]).await;
    assert_eq!(response.status(), 200);
    assert_eq!(
        header(response.headers(), "access-control-allow-origin"),
        Some("https://localhost:3000")
    );
}

#[tokio::test]
async fn a_preflight_from_a_loopback_origin_is_answered_for_that_origin() {
    let url = start_default().await;
    let response = preflight(&url, "http://127.0.0.1:5173").await;
    assert_eq!(response.status(), 200);
    let headers = response.headers();
    assert_eq!(
        header(headers, "access-control-allow-origin"),
        Some("http://127.0.0.1:5173")
    );
    assert_eq!(
        header(headers, "access-control-allow-headers"),
        Some("x-amz-target,content-type")
    );
    assert_eq!(
        header(headers, "access-control-allow-methods"),
        Some("POST")
    );
    assert_eq!(header(headers, "access-control-max-age"), Some("172800"));
    assert!(varies_on_origin(headers));
}

#[tokio::test]
async fn a_preflight_from_a_foreign_origin_is_refused() {
    let url = start_default().await;
    let response = preflight(&url, FOREIGN).await;
    assert_refused(&response, "preflight");
}

#[tokio::test]
async fn a_foreign_origin_cannot_create_a_table() {
    let url = start_default().await;
    let response = call(&url, "CreateTable", create_table("Planted"), &[FOREIGN]).await;
    assert_refused(&response, "CreateTable");
    assert!(varies_on_origin(response.headers()));
    assert_eq!(table_names(&url).await, Vec::<String>::new());
}

#[tokio::test]
async fn a_null_origin_cannot_put_an_item() {
    let url = start_default().await;
    let created = call(&url, "CreateTable", create_table("Things"), &[]).await;
    assert_eq!(created.status(), 200);

    let put = json!({"TableName": "Things", "Item": {"pk": {"S": "planted"}}});
    let response = call(&url, "PutItem", put, &["null"]).await;
    assert_refused(&response, "PutItem");

    let get = json!({"TableName": "Things", "Key": {"pk": {"S": "planted"}}});
    let read = call(&url, "GetItem", get, &[]).await;
    assert_eq!(read.status(), 200);
    let body: Value = read.json().await.unwrap();
    assert!(body.get("Item").is_none(), "the item was written: {body}");
}

#[tokio::test]
async fn a_loopback_name_under_another_scheme_or_as_a_prefix_is_refused() {
    let url = start_default().await;
    for origin in ["ftp://localhost", "http://localhost.evil.example"] {
        let response = call(&url, "ListTables", json!({}), &[origin]).await;
        assert_refused(&response, origin);
    }
}

#[tokio::test]
async fn a_foreign_origin_is_refused_on_every_method_and_path() {
    let url = start_default().await;
    let client = reqwest::Client::new();

    let get = client
        .get(&url)
        .header("origin", FOREIGN)
        .send()
        .await
        .unwrap();
    assert_refused(&get, "GET /");

    let delete = client
        .delete(&url)
        .header("origin", FOREIGN)
        .send()
        .await
        .unwrap();
    assert_refused(&delete, "DELETE /");

    let elsewhere = call(
        &format!("{url}/some/other/path"),
        "ListTables",
        json!({}),
        &[FOREIGN],
    )
    .await;
    assert_refused(&elsewhere, "POST /some/other/path");
}

/// The listener does not look at `Host`: a container reached by a service
/// name, or through `host.docker.internal`, sends one that is not loopback.
#[tokio::test]
async fn a_foreign_host_header_with_no_origin_is_served() {
    let url = start_default().await;
    let response = reqwest::Client::new()
        .post(&url)
        .header("host", "attacker.example")
        .header("x-amz-target", "DynamoDB_20120810.ListTables")
        .header("content-type", "application/x-amz-json-1.0")
        .header(
            "authorization",
            "AWS4-HMAC-SHA256 Credential=fakekey/20260101/us-east-1/dynamodb/aws4_request, \
             SignedHeaders=host;x-amz-date;x-amz-target, Signature=fakesig",
        )
        .header("x-amz-date", "20260101T000000Z")
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(cors_headers(response.headers()), Vec::<String>::new());
}

#[tokio::test]
async fn two_origin_headers_are_refused_even_when_one_is_loopback() {
    let url = start_default().await;
    for origins in [
        ["http://localhost:3000", FOREIGN],
        [FOREIGN, "http://localhost:3000"],
    ] {
        let response = call(&url, "ListTables", json!({}), &origins).await;
        assert_refused(&response, &format!("{origins:?}"));
    }
}

#[tokio::test]
async fn a_refusal_carries_the_version_headers() {
    let url = start_default().await;
    let response = call(&url, "ListTables", json!({}), &[FOREIGN]).await;
    assert_eq!(response.status(), 403);
    assert_eq!(
        header(response.headers(), "server"),
        Some(concat!("Dynoxide/", env!("CARGO_PKG_VERSION")))
    );
    assert_eq!(
        header(response.headers(), "x-dynoxide-version"),
        Some(env!("CARGO_PKG_VERSION"))
    );
}

/// The refusal says how to allow the page, for whoever opens the network
/// tab. A null origin cannot be allowed by name, so it is told so.
#[tokio::test]
async fn a_refusal_says_which_flag_allows_the_origin() {
    let url = start_default().await;
    let response = call(&url, "ListTables", json!({}), &[FOREIGN]).await;
    assert_eq!(response.status(), 403);
    assert!(
        header(response.headers(), "content-type")
            .unwrap()
            .starts_with("text/plain")
    );
    let body = response.text().await.unwrap();
    assert!(body.contains("--cors-allow-origin"), "{body}");

    let response = call(&url, "ListTables", json!({}), &["null"]).await;
    let body = response.text().await.unwrap();
    assert!(body.contains("--cors-allow-origin '*'"), "{body}");
}
