//! `--strict-timing` and `DYNOXIDE_STRICT_TIMING` on the commands that serve.
//!
//! These spawn the compiled binary, so the flag, the variable and where the
//! setting is switched on during startup are exercised end to end.

#![cfg(all(feature = "http-server", feature = "import"))]

mod common;

use common::{Listener, Server};
use serde_json::{Value, json};
use std::process::Command;

fn dynoxide(args: &[&str], variable: Option<&str>) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_dynoxide"));
    command.args(args).env_remove("DYNOXIDE_STRICT_TIMING");
    if let Some(value) = variable {
        command.env("DYNOXIDE_STRICT_TIMING", value);
    }
    command
}

async fn send(port: u16, operation: &str, body: Value) -> (u16, Value) {
    let response = reqwest::Client::new()
        .post(format!("http://127.0.0.1:{port}"))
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

/// Start the server, create a table and write to it straight away. Strict
/// timing is on when the write is told the table is not there, and off when
/// it is taken.
async fn strict_timing_is_on(args: &[&str], variable: Option<&str>) -> bool {
    let server = Server::spawn(dynoxide(args, variable));
    let port = server.port(Listener::Http);
    let (status, body) = send(
        port,
        "CreateTable",
        json!({
            "TableName": "Made",
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "BillingMode": "PAY_PER_REQUEST"
        }),
    )
    .await;
    assert_eq!(status, 200, "{body}; stderr:\n{}", server.stderr());
    let (status, body) = send(
        port,
        "PutItem",
        json!({"TableName": "Made", "Item": {"pk": {"S": "a"}}}),
    )
    .await;
    match status {
        200 => false,
        400 => {
            assert_eq!(
                body["__type"],
                "com.amazonaws.dynamodb.v20120810#ResourceNotFoundException"
            );
            true
        }
        other => panic!("PutItem answered {other}: {body}"),
    }
}

#[tokio::test]
async fn the_flag_switches_strict_timing_on_for_both_serve_forms() {
    assert!(!strict_timing_is_on(&["--port", "0"], None).await);
    assert!(!strict_timing_is_on(&["serve", "--port", "0"], None).await);
    assert!(strict_timing_is_on(&["--port", "0", "--strict-timing"], None).await);
    assert!(strict_timing_is_on(&["serve", "--port", "0", "--strict-timing"], None).await);
}

#[tokio::test]
async fn the_variable_switches_it_on_and_its_false_spellings_leave_it_off() {
    for on in ["1", "true", "yes", "on"] {
        assert!(
            strict_timing_is_on(&["serve", "--port", "0"], Some(on)).await,
            "DYNOXIDE_STRICT_TIMING={on}"
        );
    }
    for off in ["0", "false", "no", "off", ""] {
        assert!(
            !strict_timing_is_on(&["serve", "--port", "0"], Some(off)).await,
            "DYNOXIDE_STRICT_TIMING={off:?}"
        );
    }
    assert!(strict_timing_is_on(&["--port", "0"], Some("1")).await);
}

// The variable is read by every command that serves. A command that does not
// serve has no such flag, and has to keep working in a shell that sets it.
#[test]
fn the_variable_does_not_stop_other_commands_parsing() {
    let output = dynoxide(&["healthcheck", "--help"], Some("1"))
        .output()
        .unwrap();
    assert!(output.status.success());
    let help = String::from_utf8_lossy(&output.stdout);
    assert!(!help.contains("--strict-timing"), "{help}");

    for args in [
        vec!["--help"],
        vec!["serve", "--help"],
        vec!["mcp", "--help"],
        vec!["import", "--help"],
    ] {
        let output = dynoxide(&args, Some("1")).output().unwrap();
        assert!(output.status.success(), "{args:?}");
        let help = String::from_utf8_lossy(&output.stdout);
        assert!(help.contains("--strict-timing"), "{args:?}:\n{help}");
        assert!(help.contains("DYNOXIDE_STRICT_TIMING"), "{args:?}:\n{help}");
    }
}

// The tables a schema file makes at startup are there before any client is,
// so they are ready when the server is, whatever the setting.
#[tokio::test]
async fn tables_scaffolded_at_startup_are_active_from_the_first_describe() {
    let tmp = tempfile::tempdir().unwrap();
    let schema_file = tmp.path().join("schema.json");
    let schema = json!([{
        "Table": {
            "TableName": "Scaffolded",
            "BillingModeSummary": {"BillingMode": "PAY_PER_REQUEST"},
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}]
        }
    }]);
    std::fs::write(&schema_file, schema.to_string()).unwrap();

    let server = Server::spawn(dynoxide(
        &[
            "serve",
            "--port",
            "0",
            "--strict-timing",
            "--schema",
            schema_file.to_str().unwrap(),
        ],
        None,
    ));
    let port = server.port(Listener::Http);
    let (status, body) = send(
        port,
        "PutItem",
        json!({"TableName": "Scaffolded", "Item": {"pk": {"S": "a"}}}),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    let (_, body) = send(port, "DescribeTable", json!({"TableName": "Scaffolded"})).await;
    assert_eq!(body["Table"]["TableStatus"], "ACTIVE");

    // A table made by a client goes through its states as usual.
    let (_, body) = send(
        port,
        "CreateTable",
        json!({
            "TableName": "Made",
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "BillingMode": "PAY_PER_REQUEST"
        }),
    )
    .await;
    assert_eq!(body["TableDescription"]["TableStatus"], "CREATING");
    let (_, body) = send(port, "DescribeTable", json!({"TableName": "Made"})).await;
    assert_eq!(body["Table"]["TableStatus"], "CREATING");
}
