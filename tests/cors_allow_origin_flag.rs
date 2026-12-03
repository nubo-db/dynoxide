//! `--cors-allow-origin` on the real binary: the flag has to get from the
//! command line to the listener, and a refusal has to show up where someone
//! running the server sees it.
//!
//! Each test spawns `dynoxide` as a subprocess, so the argument parsing and
//! the startup routing are exercised end to end.

#![cfg(all(feature = "http-server", feature = "cli"))]

mod common;

use common::{Listener, Server, Startup};
use std::process::{Command, Stdio};

const FLAG: &str = "--cors-allow-origin";

/// Start `dynoxide <args> --port <port>` and wait until it answers. The log
/// filter is left at its default, which is what someone running the binary
/// gets, and colour is off so a log line reads as plain text.
fn start(args: &[&str]) -> (String, Server) {
    let (ports, server) = common::start(
        |ports| {
            let mut command = Command::new(env!("CARGO_BIN_EXE_dynoxide"));
            command
                .args(args)
                .args(["--port", &ports[0].to_string()])
                .env_remove("RUST_LOG")
                .env("NO_COLOR", "1")
                .stdin(Stdio::null());
            command
        },
        &[Listener::Http],
        Startup::Announced,
    );
    (format!("http://127.0.0.1:{}", ports[0]), server)
}

/// A `ListTables` call as a page on `origin` would make it.
async fn list_tables(url: &str, origin: &str) -> reqwest::Response {
    reqwest::Client::new()
        .post(url)
        .header("x-amz-target", "DynamoDB_20120810.ListTables")
        .header("content-type", "application/x-amz-json-1.0")
        .header(
            "authorization",
            "AWS4-HMAC-SHA256 Credential=fakekey/20260101/us-east-1/dynamodb/aws4_request, \
             SignedHeaders=host;x-amz-date;x-amz-target, Signature=fakesig",
        )
        .header("x-amz-date", "20260101T000000Z")
        .header("origin", origin)
        .body("{}")
        .send()
        .await
        .unwrap()
}

fn allow_origin(response: &reqwest::Response) -> Option<&str> {
    response
        .headers()
        .get("access-control-allow-origin")
        .map(|value| value.to_str().unwrap())
}

#[tokio::test]
async fn serve_answers_an_origin_the_flag_names_and_refuses_others() {
    let (url, _server) = start(&["serve", FLAG, "http://dev.example:3000"]);

    let named = list_tables(&url, "http://dev.example:3000").await;
    assert_eq!(named.status(), 200);
    assert_eq!(allow_origin(&named), Some("http://dev.example:3000"));

    let other = list_tables(&url, "http://other.example").await;
    assert_eq!(other.status(), 403);
    assert_eq!(allow_origin(&other), None);
}

/// The bare form copies its arguments into the ones `serve` takes, so the
/// flag is checked on it separately.
#[tokio::test]
async fn the_bare_command_answers_an_origin_the_flag_names_and_refuses_others() {
    let (url, _server) = start(&[FLAG, "http://dev.example:3000", FLAG, "http://b.example"]);

    for origin in ["http://dev.example:3000", "http://b.example"] {
        let named = list_tables(&url, origin).await;
        assert_eq!(named.status(), 200, "{origin}");
        assert_eq!(allow_origin(&named), Some(origin));
    }

    let other = list_tables(&url, "http://other.example").await;
    assert_eq!(other.status(), 403);
}

#[tokio::test]
async fn the_wildcard_answers_a_foreign_origin_with_a_star() {
    let (url, _server) = start(&["serve", FLAG, "http://dev.example:3000", FLAG, "*"]);

    let foreign = list_tables(&url, "http://other.example").await;
    assert_eq!(foreign.status(), 200);
    assert_eq!(allow_origin(&foreign), Some("*"));
}

#[tokio::test]
async fn without_the_flag_a_foreign_origin_is_refused() {
    for args in [&["serve"][..], &[]] {
        let (url, _server) = start(args);

        let foreign = list_tables(&url, "http://other.example").await;
        assert_eq!(foreign.status(), 403, "{args:?}");
        assert_eq!(allow_origin(&foreign), None);

        let local = list_tables(&url, "http://localhost:3000").await;
        assert_eq!(local.status(), 200, "{args:?}");
        assert_eq!(allow_origin(&local), Some("http://localhost:3000"));
    }
}

/// Someone whose page has just stopped working looks at the server's output.
/// With the log filter at its default they see one line for each origin the
/// server refused, however often the page retries.
#[tokio::test]
async fn each_refused_origin_is_reported_once_in_the_default_output() {
    let (url, server) = start(&["serve"]);

    // A served request is never reported.
    assert_eq!(
        list_tables(&url, "http://localhost:3000").await.status(),
        200
    );

    for origin in [
        "http://first.example",
        "http://first.example",
        "http://second.example",
        "http://first.example",
        "null",
        "null",
    ] {
        assert_eq!(list_tables(&url, origin).await.status(), 403, "{origin}");
    }

    // Tracing writes to stdout here; both streams are read so the test does
    // not depend on which.
    let output = server.kill_and_collect();
    let mut text = String::from_utf8_lossy(&output.stdout).into_owned();
    text.push_str(&String::from_utf8_lossy(&output.stderr));
    let reports: Vec<&str> = text.lines().filter(|line| line.contains(FLAG)).collect();
    assert_eq!(reports.len(), 3, "{reports:#?}");
    assert!(reports[0].contains("http://first.example"), "{reports:#?}");
    assert!(reports[1].contains("http://second.example"), "{reports:#?}");
    // `null` is not a value the flag takes, so its line names the wildcard.
    assert!(
        reports[2].contains("--cors-allow-origin '*'"),
        "{reports:#?}"
    );
    assert!(reports.iter().all(|line| line.contains("ERROR")));
}

#[tokio::test]
async fn a_value_that_is_not_an_origin_stops_the_server_starting() {
    let output = Command::new(env!("CARGO_BIN_EXE_dynoxide"))
        .args(["serve", "--port", "0", FLAG, "dev.example/app"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("'dev.example/app'") && stderr.contains(FLAG),
        "{stderr}"
    );
    assert!(!stderr.contains(common::HTTP_LISTENING), "{stderr}");
}
