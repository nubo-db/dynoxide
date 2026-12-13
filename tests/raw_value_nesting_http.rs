//! A request body that hides deep nesting inside `serde_json`'s private
//! `RawValue` marker is refused, and the server keeps answering.
//!
//! `serde_json` before 1.0.157 treated an object whose only key is
//! `$serde_json::private::RawValue` as a raw value and parsed the string inside
//! it with a fresh depth count, so nesting one such string inside another got
//! round the 128-level limit and overflowed the stack (RUSTSEC-2026-0650). One
//! such request aborted the whole server process. The body here is the shape
//! from that advisory: 400 levels of the marker, each wrapping 120 arrays.

#![cfg(feature = "http-server")]

use dynoxide::Database;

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

async fn send(url: &str, operation: &str, body: String) -> (u16, String) {
    let resp = reqwest::Client::new()
        .post(url)
        .header("x-amz-target", format!("DynamoDB_20120810.{operation}"))
        .header("content-type", "application/x-amz-json-1.0")
        .header(
            "authorization",
            "AWS4-HMAC-SHA256 Credential=fakekey/20260101/us-east-1/dynamodb/aws4_request, SignedHeaders=host;x-amz-date;x-amz-target, Signature=fakesig",
        )
        .header("x-amz-date", "20260101T000000Z")
        .body(body)
        .send()
        .await
        .unwrap();
    let status = resp.status().as_u16();
    (status, resp.text().await.unwrap())
}

/// `levels` raw-value markers, each holding a string of 120 nested arrays
/// around the next one. Quotes and backslashes inside each string are written
/// as `\u` escapes so the string stays valid JSON at every level.
fn nested_raw_values(levels: usize) -> String {
    let mut nested = String::from("1");
    for _ in 0..levels {
        let text = format!("{}{}{}", "[".repeat(120), nested, "]".repeat(120))
            .replace('\\', "\\u005c")
            .replace('"', "\\u0022");
        nested = format!(r#"{{"$serde_json::private::RawValue":"{text}"}}"#);
    }
    nested
}

#[tokio::test]
async fn nested_raw_value_markers_are_refused_and_the_server_stays_up() {
    let url = start().await;
    let body = format!(r#"{{"TableName":"Raw","Item":{}}}"#, nested_raw_values(400));
    let (status, text) = send(&url, "PutItem", body).await;
    assert_eq!(status, 400, "expected a 400, got {status}: {text}");
    assert!(
        text.contains("SerializationException"),
        "expected a SerializationException: {text}"
    );

    let (status, text) = send(&url, "ListTables", "{}".to_string()).await;
    assert_eq!(status, 200, "the server stopped answering: {status} {text}");
}
