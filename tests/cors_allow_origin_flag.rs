//! `--cors-allow-origin` on the real binary: the flag has to get from the
//! command line to the listener, and a refusal has to show up where someone
//! running the server sees it.
//!
//! Each test spawns `dynoxide` as a subprocess, so the argument parsing and
//! the startup routing are exercised end to end.

#![cfg(feature = "http-server")]

use std::process::{Child, Command, Output, Stdio};
use std::time::Duration;

const FLAG: &str = "--cors-allow-origin";

/// A running `dynoxide`, stopped when the test ends however it ends.
struct Server {
    child: Option<Child>,
}

impl Server {
    /// Stop the server and return everything it wrote.
    fn kill_and_collect(mut self) -> Output {
        let mut child = self.child.take().unwrap();
        let _ = child.kill();
        child.wait_with_output().unwrap()
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// A port nothing was listening on when this returned. Another process can
/// take it before the server binds, in which case the test fails to start.
fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

/// Start `dynoxide <args> --port <port>` and wait until it accepts
/// connections. The log filter is left at its default, which is what someone
/// running the binary gets, and colour is off so a log line reads as plain
/// text. The MCP token is fixed so that a start with `--mcp` neither prints
/// first-run guidance nor writes a token file.
fn start(args: &[&str]) -> (String, Server) {
    let port = free_port();
    let child = Command::new(env!("CARGO_BIN_EXE_dynoxide"))
        .args(args)
        .args(["--port", &port.to_string()])
        .env_remove("RUST_LOG")
        .env("NO_COLOR", "1")
        .env("DYNOXIDE_MCP_AUTH_TOKEN", "cors-flag-test-token")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("failed to spawn dynoxide");
    let mut server = Server { child: Some(child) };

    for _ in 0..100 {
        if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
            return (format!("http://127.0.0.1:{port}"), server);
        }
        if let Ok(Some(status)) = server.child.as_mut().unwrap().try_wait() {
            let output = server.kill_and_collect();
            panic!(
                "dynoxide {args:?} exited with {status} before listening: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("dynoxide {args:?} did not listen on port {port} within 10 seconds");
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

/// The server answers the origin the flag named and still refuses another.
async fn assert_answers_only(url: &str, named: &str, what: &str) {
    let response = list_tables(url, named).await;
    assert_eq!(response.status(), 200, "{what}: {named}");
    assert_eq!(allow_origin(&response), Some(named), "{what}");

    let other = list_tables(url, "http://other.example").await;
    assert_eq!(other.status(), 403, "{what}: http://other.example");
    assert_eq!(allow_origin(&other), None, "{what}");
}

#[tokio::test]
async fn serve_answers_an_origin_the_flag_names_and_refuses_others() {
    let (url, _server) = start(&["serve", FLAG, "http://dev.example:3000"]);
    assert_answers_only(&url, "http://dev.example:3000", "serve").await;
}

/// The bare form copies its arguments into the ones `serve` takes, so the
/// flag is checked on it separately.
#[tokio::test]
async fn the_bare_command_answers_an_origin_the_flag_names_and_refuses_others() {
    let (url, _server) = start(&[FLAG, "http://dev.example:3000", FLAG, "http://b.example"]);

    for origin in ["http://dev.example:3000", "http://b.example"] {
        assert_answers_only(&url, origin, "bare").await;
    }
}

/// `serve --mcp` starts the DynamoDB listener from a different place than
/// plain `serve` does.
#[cfg(feature = "mcp-server")]
#[tokio::test]
async fn serve_with_mcp_answers_an_origin_the_flag_names_and_refuses_others() {
    let mcp_port = free_port().to_string();
    let (url, _server) = start(&[
        "serve",
        "--mcp",
        "--mcp-port",
        &mcp_port,
        FLAG,
        "http://dev.example:3000",
    ]);
    assert_answers_only(&url, "http://dev.example:3000", "serve --mcp").await;
}

/// `import --serve` and `import --serve --mcp` each start the listener
/// themselves, so each has to pass the flag on.
#[cfg(feature = "import")]
#[tokio::test]
async fn import_serve_answers_an_origin_the_flag_names_and_refuses_others() {
    let tmp = tempfile::tempdir().unwrap();
    let source = tmp.path().join("export");
    let data = source.join("Things").join("data");
    std::fs::create_dir_all(&data).unwrap();
    std::fs::write(
        data.join("00000000.json"),
        "{\"Item\": {\"pk\": {\"S\": \"one\"}}}\n",
    )
    .unwrap();
    let schema = tmp.path().join("schema.json");
    let table = serde_json::json!([{
        "Table": {
            "TableName": "Things",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}]
        }
    }]);
    std::fs::write(&schema, table.to_string()).unwrap();

    let source = source.to_str().unwrap();
    let schema = schema.to_str().unwrap();
    let base = ["import", "--source", source, "--schema", schema, "--serve"];

    let args = [&base[..], &[FLAG, "http://dev.example:3000"]].concat();
    let (url, server) = start(&args);
    assert_answers_only(&url, "http://dev.example:3000", "import --serve").await;
    drop(server);

    #[cfg(feature = "mcp-server")]
    {
        let mcp_port = free_port().to_string();
        let args = [
            &base[..],
            &["--mcp", "--mcp-port", &mcp_port],
            &[FLAG, "http://dev.example:3000"],
        ]
        .concat();
        let (url, _server) = start(&args);
        assert_answers_only(&url, "http://dev.example:3000", "import --serve --mcp").await;
    }
}

/// With `*` the answer is what earlier releases gave every origin.
#[tokio::test]
async fn the_wildcard_answers_a_foreign_origin_with_a_star() {
    let (url, _server) = start(&["serve", FLAG, "http://dev.example:3000", FLAG, "*"]);

    for origin in ["http://other.example", "null"] {
        let foreign = list_tables(&url, origin).await;
        assert_eq!(foreign.status(), 200, "{origin}");
        assert_eq!(allow_origin(&foreign), Some("*"), "{origin}");
        assert!(!foreign.headers().contains_key("vary"), "{origin}");
    }

    let preflight = reqwest::Client::new()
        .request(reqwest::Method::OPTIONS, &url)
        .header("origin", "http://other.example")
        .header("access-control-request-method", "POST")
        .header(
            "access-control-request-headers",
            "x-amz-target,content-type",
        )
        .send()
        .await
        .unwrap();
    assert_eq!(preflight.status(), 200);
    let headers = preflight.headers();
    assert_eq!(headers["access-control-allow-origin"], "*");
    assert_eq!(
        headers["access-control-allow-headers"],
        "x-amz-target,content-type"
    );
    assert_eq!(headers["access-control-allow-methods"], "POST");
    assert_eq!(headers["access-control-max-age"], "172800");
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

/// Run `dynoxide <args>` to the end and return what it wrote to stderr. For
/// commands that are expected to stop before they listen.
fn stderr_of_failed_start(args: &[&str]) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_dynoxide"))
        .args(args)
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(!output.status.success(), "{args:?} should not start");
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    assert!(!stderr.contains("listening on"), "{stderr}");
    stderr
}

#[test]
fn a_value_that_is_not_an_origin_stops_the_server_starting() {
    for value in ["dev.example/app", "null"] {
        for args in [
            &["serve", "--port", "0", FLAG, value][..],
            &["--port", "0", FLAG, value],
        ] {
            let stderr = stderr_of_failed_start(args);
            assert!(
                stderr.contains(&format!("'{value}'")) && stderr.contains(FLAG),
                "{args:?}: {stderr}"
            );
        }
    }
}

/// `mcp` starts no DynamoDB listener, so the flag would be accepted and then
/// do nothing. That holds wherever the flag is put.
#[cfg(feature = "mcp-server")]
#[test]
fn mcp_does_not_take_the_flag() {
    for args in [
        &["mcp", "--http", "--port", "0", FLAG, "*"][..],
        &[FLAG, "*", "mcp", "--http", "--port", "0"],
    ] {
        let stderr = stderr_of_failed_start(args);
        assert!(stderr.contains(FLAG), "{args:?}: {stderr}");
    }
}

/// `healthcheck` probes a listener and starts none, so it doesn't take the
/// flag either. The exit code tells a usage error from a failed probe.
#[test]
fn healthcheck_does_not_take_the_flag() {
    for args in [&["healthcheck", FLAG, "*"][..], &[FLAG, "*", "healthcheck"]] {
        let output = Command::new(env!("CARGO_BIN_EXE_dynoxide"))
            .args(args)
            .stdin(Stdio::null())
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(2), "{args:?}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(FLAG), "{args:?}: {stderr}");
    }
}

/// A value given before a subcommand belongs to the form with none, and
/// would be dropped.
#[test]
fn the_flag_before_a_subcommand_is_an_error() {
    let stderr = stderr_of_failed_start(&[FLAG, "http://dev.example", "serve", "--port", "0"]);
    assert!(stderr.contains(FLAG), "{stderr}");
}
