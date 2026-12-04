//! The behaviours a language wrapper relies on to start and stop Dynoxide:
//! the machine-readable ready line (`--ready-json`) and shutting down when
//! stdin closes (`--exit-with-parent`). `docs/launcher.md` describes the
//! contract these pin, and `docs/versioning.md` holds the project to it.
//!
//! Every test spawns the compiled binary, because what matters is what a
//! wrapper sees: which stream a line arrives on, when it arrives, and when the
//! process exits.

#![cfg(all(feature = "http-server", feature = "cli"))]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc::{Receiver, channel};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

const READY_TIMEOUT: Duration = Duration::from_secs(10);

/// A dummy SigV4 header. Dynoxide checks the shape and not the signature.
const AUTHORIZATION: &str = "AWS4-HMAC-SHA256 Credential=dynoxide/20260101/us-east-1/dynamodb/aws4_request, SignedHeaders=host;x-amz-date;x-amz-target, Signature=fakesig";

fn dynoxide() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_dynoxide"));
    // The runner's own RUST_LOG would change what lands on each stream.
    command.env_remove("RUST_LOG");
    command
}

/// A spawned server with both output streams drained on their own threads, so
/// a full pipe can never stall it.
struct Launched {
    child: Child,
    stdout_lines: Receiver<String>,
    stdout: Arc<Mutex<Vec<String>>>,
    stderr: Arc<Mutex<Vec<String>>>,
    readers: Vec<JoinHandle<()>>,
}

impl Launched {
    fn spawn(mut command: Command, stdin: Stdio) -> Launched {
        let mut child = command
            .stdin(stdin)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn dynoxide");
        let out = child.stdout.take().unwrap();
        let err = child.stderr.take().unwrap();

        let stdout = Arc::new(Mutex::new(Vec::new()));
        let stderr = Arc::new(Mutex::new(Vec::new()));
        let (tx, stdout_lines) = channel();

        let collected = Arc::clone(&stdout);
        let out_reader = std::thread::spawn(move || {
            for line in BufReader::new(out).lines() {
                let Ok(line) = line else { break };
                collected.lock().unwrap().push(line.clone());
                let _ = tx.send(line);
            }
        });
        let collected = Arc::clone(&stderr);
        let err_reader = std::thread::spawn(move || {
            for line in BufReader::new(err).lines() {
                let Ok(line) = line else { break };
                collected.lock().unwrap().push(line);
            }
        });

        Launched {
            child,
            stdout_lines,
            stdout,
            stderr,
            readers: vec![out_reader, err_reader],
        }
    }

    /// The first stdout line, parsed. Panics with stderr if it doesn't arrive.
    fn ready_line(&self) -> serde_json::Value {
        match self.stdout_lines.recv_timeout(READY_TIMEOUT) {
            Ok(line) => serde_json::from_str(&line)
                .unwrap_or_else(|e| panic!("first stdout line is not JSON ({e}): {line}")),
            Err(e) => panic!(
                "no ready line on stdout ({e:?}); stderr:\n{}",
                self.stderr_text()
            ),
        }
    }

    fn stderr_text(&self) -> String {
        self.stderr.lock().unwrap().join("\n")
    }

    /// Wait for a stderr line containing `needle`.
    fn wait_for_stderr(&self, needle: &str) -> String {
        let deadline = Instant::now() + READY_TIMEOUT;
        loop {
            if let Some(line) = self
                .stderr
                .lock()
                .unwrap()
                .iter()
                .find(|l| l.contains(needle))
            {
                return line.clone();
            }
            assert!(
                Instant::now() < deadline,
                "no stderr line containing {needle:?}; stderr:\n{}",
                self.stderr_text()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// Wait up to `timeout` for the process to exit on its own.
    fn wait_exit(&mut self, timeout: Duration) -> Option<ExitStatus> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return Some(status);
            }
            if Instant::now() >= deadline {
                return None;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// Kill the process if it is still running and wait for both streams to
    /// close, so everything it printed has been collected.
    fn finish(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        for reader in self.readers.drain(..) {
            let _ = reader.join();
        }
    }

    fn stdout_after_finish(&mut self) -> Vec<String> {
        self.finish();
        self.stdout.lock().unwrap().clone()
    }
}

impl Drop for Launched {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// POST a `ListTables` to `endpoint` (`http://host:port`) and return the
/// status code and body.
fn list_tables(endpoint: &str) -> (u16, String) {
    dynamo(endpoint, "ListTables", "{}")
}

/// POST one DynamoDB operation to `endpoint` (`http://host:port`) and return
/// the status code and body.
fn dynamo(endpoint: &str, operation: &str, body: &str) -> (u16, String) {
    let authority = endpoint
        .strip_prefix("http://")
        .unwrap_or_else(|| panic!("endpoint is not http://: {endpoint}"));
    let mut stream = TcpStream::connect(authority)
        .unwrap_or_else(|e| panic!("connect to {authority} failed: {e}"));
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let request = format!(
        "POST / HTTP/1.1\r\nHost: {authority}\r\nContent-Type: application/x-amz-json-1.0\r\n\
         X-Amz-Target: DynamoDB_20120810.{operation}\r\nX-Amz-Date: 20260101T000000Z\r\n\
         Authorization: {AUTHORIZATION}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    let status = response
        .split(' ')
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| panic!("no status line in response: {response}"));
    let body = response
        .split_once("\r\n\r\n")
        .map(|(_, b)| b.to_owned())
        .unwrap_or_default();
    (status, body)
}

fn product_version() -> String {
    let out = dynoxide().arg("--version").output().unwrap();
    let text = String::from_utf8(out.stdout).unwrap();
    text.trim()
        .strip_prefix("dynoxide ")
        .unwrap_or_else(|| panic!("unexpected --version output: {text}"))
        .to_owned()
}

fn serve(args: &[&str]) -> Command {
    let mut command = dynoxide();
    command.arg("serve").args(args);
    command
}

// --- The ready line -------------------------------------------------------

#[test]
fn the_ready_line_is_the_only_stdout_line_and_names_the_endpoint() {
    let mut server = Launched::spawn(serve(&["--port", "0", "--ready-json"]), Stdio::piped());
    let line = server.ready_line();

    assert_eq!(line["event"], "ready");
    assert_eq!(line["schema"], 1);
    let port = line["port"].as_u64().expect("port is a number");
    assert_ne!(
        port, 0,
        "the ready line reports the requested port, not the assigned one"
    );
    assert_eq!(line["host"], "127.0.0.1");
    assert_eq!(line["endpoint"], format!("http://127.0.0.1:{port}"));
    assert_eq!(line["pid"].as_u64(), Some(u64::from(server.child.id())));

    let stdout = server.stdout_after_finish();
    assert_eq!(
        stdout.len(),
        1,
        "stdout carried more than the ready line: {stdout:?}"
    );
    // Launchers must not depend on field order, but the documented examples
    // show this one, so the line should match them.
    let keys = [
        "event", "schema", "version", "endpoint", "host", "port", "pid",
    ];
    let positions: Vec<_> = keys
        .iter()
        .map(|k| stdout[0].find(&format!("\"{k}\":")))
        .collect();
    assert!(
        positions.iter().all(Option::is_some) && positions.is_sorted(),
        "fields are not in the documented order: {}",
        stdout[0]
    );
}

#[test]
fn a_request_sent_straight_after_the_ready_line_is_served() {
    // No retry and no sleep: the line has to mean the server will answer.
    let server = Launched::spawn(serve(&["--port", "0", "--ready-json"]), Stdio::piped());
    let line = server.ready_line();
    let (status, body) = list_tables(line["endpoint"].as_str().unwrap());
    assert_eq!(status, 200, "body: {body}");
    assert!(body.contains("TableNames"), "body: {body}");
}

#[test]
fn verbose_logging_goes_to_stderr_when_the_ready_line_is_asked_for() {
    let mut command = serve(&["--port", "0", "--ready-json"]);
    command.env("RUST_LOG", "debug");
    let mut server = Launched::spawn(command, Stdio::piped());
    let line = server.ready_line();
    let endpoint = line["endpoint"].as_str().unwrap().to_owned();
    for _ in 0..3 {
        assert_eq!(list_tables(&endpoint).0, 200);
    }
    // The request events are what RUST_LOG=debug adds.
    server.wait_for_stderr("ListTables");

    let stdout = server.stdout_after_finish();
    assert_eq!(
        stdout.len(),
        1,
        "stdout carried more than the ready line: {stdout:?}"
    );
}

#[test]
fn without_the_flag_there_is_no_ready_line_and_logging_stays_on_stdout() {
    // Existing behaviour, unchanged: tracing writes to stdout, and the only
    // startup signal is the human line on stderr.
    let mut command = serve(&["--port", "0"]);
    command.env("RUST_LOG", "debug");
    let mut server = Launched::spawn(command, Stdio::piped());
    let startup = server.wait_for_stderr("Dynoxide listening on http://");
    let endpoint = startup
        .strip_prefix("Dynoxide listening on ")
        .unwrap()
        .to_owned();
    assert_eq!(list_tables(&endpoint).0, 200);

    let deadline = Instant::now() + READY_TIMEOUT;
    while !server
        .stdout
        .lock()
        .unwrap()
        .iter()
        .any(|l| l.contains("ListTables"))
    {
        assert!(Instant::now() < deadline, "no request event on stdout");
        std::thread::sleep(Duration::from_millis(20));
    }
    let stdout = server.stdout_after_finish();
    assert!(
        !stdout.iter().any(|l| l.contains("\"event\"")),
        "a ready line appeared without the flag: {stdout:?}"
    );
}

#[test]
fn the_ready_line_still_prints_under_quiet_logging() {
    let mut server = Launched::spawn(
        serve(&["--port", "0", "--ready-json", "--log", "quiet"]),
        Stdio::piped(),
    );
    assert_eq!(server.ready_line()["event"], "ready");
    // Collect everything stderr carried before looking for what shouldn't be
    // there, or the check could run before the line had been read.
    server.finish();
    assert!(
        !server.stderr_text().contains("Dynoxide listening"),
        "quiet still printed the startup line:\n{}",
        server.stderr_text()
    );
}

#[test]
fn the_no_subcommand_form_takes_the_flag() {
    let mut command = dynoxide();
    command.args(["--port", "0", "--ready-json"]);
    let server = Launched::spawn(command, Stdio::piped());
    let line = server.ready_line();
    assert_eq!(line["event"], "ready");
    assert_eq!(list_tables(line["endpoint"].as_str().unwrap()).0, 200);
}

#[test]
fn a_wildcard_ipv4_bind_reports_a_loopback_endpoint() {
    let server = Launched::spawn(
        serve(&["--host", "0.0.0.0", "--port", "0", "--ready-json"]),
        Stdio::piped(),
    );
    let line = server.ready_line();
    let port = line["port"].as_u64().unwrap();
    assert_eq!(line["host"], "0.0.0.0");
    assert_eq!(line["endpoint"], format!("http://127.0.0.1:{port}"));
    assert_eq!(list_tables(line["endpoint"].as_str().unwrap()).0, 200);
}

#[test]
fn a_wildcard_ipv6_bind_reports_a_loopback_endpoint() {
    if std::net::TcpListener::bind("[::1]:0").is_err() {
        eprintln!("skipped: this machine has no IPv6 loopback");
        return;
    }
    let server = Launched::spawn(
        serve(&["--host", "[::]", "--port", "0", "--ready-json"]),
        Stdio::piped(),
    );
    let line = server.ready_line();
    let port = line["port"].as_u64().unwrap();
    assert_eq!(line["host"], "::");
    assert_eq!(line["endpoint"], format!("http://[::1]:{port}"));
    assert_eq!(list_tables(line["endpoint"].as_str().unwrap()).0, 200);
}

#[cfg(feature = "import")]
#[test]
fn tables_from_a_schema_exist_once_the_ready_line_arrives() {
    let dir = tempfile::tempdir().unwrap();
    let schema = dir.path().join("schema.json");
    let tables = serde_json::json!([{
        "Table": {
            "TableName": "Launched",
            "BillingModeSummary": {"BillingMode": "PAY_PER_REQUEST"},
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}]
        }
    }]);
    std::fs::write(&schema, tables.to_string()).unwrap();

    let server = Launched::spawn(
        serve(&[
            "--port",
            "0",
            "--ready-json",
            "--schema",
            schema.to_str().unwrap(),
        ]),
        Stdio::piped(),
    );
    let line = server.ready_line();
    let (status, body) = list_tables(line["endpoint"].as_str().unwrap());
    assert_eq!(status, 200);
    assert!(body.contains("\"Launched\""), "body: {body}");
}

// --- A fixed port that is taken ------------------------------------------

/// The exit status for a `--port` that something else already holds.
const EXIT_PORT_IN_USE: i32 = 4;

/// What a server started on a fixed port did before it exited: its exit
/// status, its stdout and its stderr. Panics if it is still running after
/// the ready timeout, which means it bound a port it should have refused.
fn start_and_expect_exit(host: &str, port: u16) -> (Option<i32>, Vec<String>, String) {
    let port = port.to_string();
    let mut server = Launched::spawn(
        serve(&[
            "--host",
            host,
            "--port",
            &port,
            "--ready-json",
            "--exit-with-parent",
        ]),
        Stdio::piped(),
    );
    let status = server.wait_exit(READY_TIMEOUT);
    let stdout = server.stdout_after_finish();
    let stderr = server.stderr_text();
    let status =
        status.unwrap_or_else(|| panic!("the server started on {host}:{port}; stderr:\n{stderr}"));
    (status.code(), stdout, stderr)
}

/// Assert the run exited with the taken-port status, printed no ready line,
/// and named the port on stderr.
fn assert_port_in_use(result: (Option<i32>, Vec<String>, String), port: u16) {
    let (code, stdout, stderr) = result;
    assert_eq!(code, Some(EXIT_PORT_IN_USE), "stderr:\n{stderr}");
    assert!(stdout.is_empty(), "stdout: {stdout:?}");
    assert!(
        stderr.contains(&format!("port {port} is already in use")),
        "stderr doesn't name the port:\n{stderr}"
    );
}

#[test]
fn a_port_another_listener_holds_exits_with_the_port_in_use_status() {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = taken.local_addr().unwrap().port();
    assert_port_in_use(start_and_expect_exit("127.0.0.1", port), port);
}

/// A launcher that has gone away leaves stderr with no reader. The error line
/// can't be written then, but the exit status must still be the taken-port
/// one, not a panic or an abort.
#[test]
fn a_taken_port_exits_4_even_when_no_one_reads_stderr() {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = taken.local_addr().unwrap().port().to_string();
    let mut child = dynoxide()
        .args(["serve", "--port", &port])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn dynoxide");
    // Close the read end before the port check finishes and the error is
    // written.
    drop(child.stderr.take());
    let deadline = Instant::now() + READY_TIMEOUT;
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            panic!("the server started on a taken port");
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(status.code(), Some(EXIT_PORT_IN_USE), "status {status}");
}

#[test]
fn a_wildcard_listener_on_the_port_counts_as_taken() {
    let taken = std::net::TcpListener::bind("0.0.0.0:0").unwrap();
    let port = taken.local_addr().unwrap().port();
    assert_port_in_use(start_and_expect_exit("127.0.0.1", port), port);
}

/// A `localhost` client may try either loopback family first, so a listener
/// on the other one would take some of the requests meant for Dynoxide.
#[test]
fn a_listener_on_the_other_loopback_family_counts_as_taken() {
    let Ok(v6) = std::net::TcpListener::bind("[::1]:0") else {
        eprintln!("skipped: this machine has no IPv6 loopback");
        return;
    };
    let port = v6.local_addr().unwrap().port();
    assert_port_in_use(start_and_expect_exit("127.0.0.1", port), port);
    drop(v6);

    let v4 = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = v4.local_addr().unwrap().port();
    assert_port_in_use(start_and_expect_exit("[::1]", port), port);
}

/// A socket bound to the port but not listening doesn't answer the probe, so
/// the conflict only shows up when Dynoxide binds. The holder is made with
/// socket2 and without `SO_REUSEADDR`: `std::net::TcpListener` sets that and
/// always listens, and Linux would then let Dynoxide's bind through.
#[test]
fn a_port_bound_without_a_listener_exits_with_the_port_in_use_status() {
    use socket2::{Domain, Protocol, Socket, Type};

    let holder = Socket::new(Domain::IPV4, Type::STREAM, Some(Protocol::TCP)).unwrap();
    let any: std::net::SocketAddr = "127.0.0.1:0".parse().unwrap();
    holder.bind(&any.into()).unwrap();
    let port = holder
        .local_addr()
        .unwrap()
        .as_socket()
        .expect("an IP socket")
        .port();

    let result = start_and_expect_exit("127.0.0.1", port);
    // Windows may report this as WSAEACCES (10013) rather than
    // WSAEADDRINUSE (10048) when the holder's bind is exclusive. 10013 also
    // means a reserved port range, so it stays exit 1 with a hint that says
    // so. Report which one this runner gave.
    if cfg!(windows) && result.0 == Some(1) {
        eprintln!("windows reported a bound, non-listening port as access denied (10013)");
        assert!(
            result.2.contains("excludedportrange"),
            "exit 1 without the reserved-range hint:\n{}",
            result.2
        );
        return;
    }
    if cfg!(windows) {
        eprintln!("windows reported a bound, non-listening port as in use (10048)");
    }
    assert!(
        result.2.contains("no listener answered"),
        "the bind-path message doesn't say no listener answered:\n{}",
        result.2
    );
    assert_port_in_use(result, port);
}

/// A port the process isn't allowed to bind is not a taken port, so it keeps
/// the generic start failure.
#[cfg(unix)]
#[test]
fn a_privileged_port_is_not_reported_as_taken() {
    if std::net::TcpListener::bind("127.0.0.1:1").is_ok() {
        eprintln!(
            "skipped: this process may bind port 1 (root, or a lowered unprivileged port floor)"
        );
        return;
    }
    let (code, stdout, stderr) = start_and_expect_exit("127.0.0.1", 1);
    assert_eq!(code, Some(1), "stderr:\n{stderr}");
    assert!(stdout.is_empty(), "stdout: {stdout:?}");
    assert!(
        !stderr.contains("already in use"),
        "a permission error was reported as a taken port:\n{stderr}"
    );
}

/// The first port of a range Windows has reserved (Hyper-V and WSL take
/// some), read from `netsh`. None when the machine has no such range.
#[cfg(windows)]
fn an_excluded_port() -> Option<u16> {
    let out = Command::new("netsh")
        .args([
            "interface",
            "ipv4",
            "show",
            "excludedportrange",
            "protocol=tcp",
        ])
        .output()
        .ok()?;
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .find_map(|line| {
            let mut fields = line.split_whitespace();
            let start: u16 = fields.next()?.parse().ok()?;
            let _end: u16 = fields.next()?.parse().ok()?;
            // A reserved range is only useful here if nothing listens on it.
            TcpStream::connect(("127.0.0.1", start))
                .is_err()
                .then_some(start)
        })
}

#[cfg(windows)]
#[test]
fn a_reserved_port_range_is_not_reported_as_taken() {
    let Some(port) = an_excluded_port() else {
        eprintln!("skipped: this runner has no excluded TCP port range");
        return;
    };
    let (code, _, stderr) = start_and_expect_exit("127.0.0.1", port);
    assert_eq!(code, Some(1), "port {port}; stderr:\n{stderr}");
    assert!(
        stderr.contains("excludedportrange"),
        "no reserved-range hint for port {port}:\n{stderr}"
    );
}

/// Restarting on the same fixed port straight after a clean stop, with a
/// client's connection still open at the time of the stop. Unix rebinds past
/// the old sockets. Windows may refuse while they close, and if it does, the
/// message says so rather than leaving someone to hunt for a listener.
///
/// The first server takes its port from the OS and the restart asks for that
/// one. A port found free and let go before the first server bound it could
/// be taken by anything else on the machine in between, and the first server
/// then refused it.
#[test]
fn a_restart_on_the_same_fixed_port_starts_or_explains_why_not() {
    let mut first = Launched::spawn(
        serve(&["--port", "0", "--ready-json", "--exit-with-parent"]),
        Stdio::piped(),
    );
    let ready = first.ready_line();
    let endpoint = ready["endpoint"].as_str().unwrap().to_owned();
    let port = u16::try_from(ready["port"].as_u64().unwrap()).unwrap();
    assert_eq!(list_tables(&endpoint).0, 200);
    let port_arg = port.to_string();
    let args = [
        "--port",
        port_arg.as_str(),
        "--ready-json",
        "--exit-with-parent",
    ];
    let client = TcpStream::connect(("127.0.0.1", port)).unwrap();
    drop(first.child.stdin.take());
    let status = first
        .wait_exit(STOP_TIMEOUT)
        .expect("the first server kept running after stdin closed");
    assert!(status.success(), "exit status {status}");
    first.finish();

    let mut second = Launched::spawn(serve(&args), Stdio::piped());
    match second.stdout_lines.recv_timeout(READY_TIMEOUT) {
        Ok(line) => assert!(line.contains("\"ready\""), "unexpected stdout: {line}"),
        Err(_) => {
            let code = second.wait_exit(READY_TIMEOUT).and_then(|s| s.code());
            second.finish();
            let stderr = second.stderr_text();
            if !cfg!(windows) {
                panic!("the restart failed off Windows ({code:?}):\n{stderr}");
            }
            assert_eq!(code, Some(EXIT_PORT_IN_USE), "stderr:\n{stderr}");
            assert!(
                stderr.contains("connections close"),
                "the refusal doesn't explain a recently stopped server:\n{stderr}"
            );
            eprintln!("windows refused the immediate restart on port {port}");
        }
    }
    drop(client);
}

#[test]
fn the_ready_line_reports_the_product_version() {
    let server = Launched::spawn(serve(&["--port", "0", "--ready-json"]), Stdio::piped());
    assert_eq!(server.ready_line()["version"], product_version());
}

// --- Shutting down when stdin closes --------------------------------------

/// How long a server is given to shut down once asked.
const STOP_TIMEOUT: Duration = Duration::from_secs(5);

/// Set on the copy of this test binary that stands in for a launcher.
const LAUNCHER_ENV: &str = "DYNOXIDE_TEST_STAND_IN_LAUNCHER";

/// Not a test of its own. With `LAUNCHER_ENV` set, this process plays a
/// launcher: it starts a server with its stdin on a pipe this process holds,
/// hands the server its own stdout, and waits to be killed. Without the
/// variable, which is every normal run, it returns at once.
#[test]
fn stand_in_launcher() {
    if std::env::var_os(LAUNCHER_ENV).is_none() {
        return;
    }
    let mut server = dynoxide()
        .args(["serve", "--port", "0", "--ready-json", "--exit-with-parent"])
        .stdin(Stdio::piped())
        .stdout(Stdio::inherit())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn dynoxide");
    // Taken out so `wait` can't close it: only this process dying closes the
    // pipe, and the server runs until then, so the wait never returns.
    let _stdin = server.stdin.take();
    let _ = server.wait();
}

#[test]
fn the_server_exits_when_its_launcher_is_killed() {
    // The launcher is killed outright, so no shutdown code of its own runs.
    // The only thing that can tell the server is the operating system closing
    // the launcher's end of the stdin pipe.
    let mut launcher = KillOnDrop(
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "stand_in_launcher", "--nocapture"])
            .env(LAUNCHER_ENV, "1")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn the stand-in launcher"),
    );

    // The server shares this pipe with the launcher, so it reaches end-of-file
    // only once both have exited. The test harness prints its own lines on it
    // too, so look for the one that parses as the ready line.
    let (tx, lines) = channel();
    let stdout = launcher.0.stdout.take().unwrap();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            let Ok(line) = line else { break };
            if tx.send(line).is_err() {
                break;
            }
        }
    });
    let deadline = Instant::now() + READY_TIMEOUT;
    // The server is stopped by its pid if the test fails with it still
    // running, since this test has no handle to it.
    let (endpoint, server) = loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let line = lines
            .recv_timeout(remaining)
            .unwrap_or_else(|e| panic!("no ready line from the server ({e:?})"));
        if let Ok(ready) = serde_json::from_str::<serde_json::Value>(&line) {
            let pid = ready["pid"].as_u64().unwrap() as u32;
            break (
                ready["endpoint"].as_str().unwrap().to_owned(),
                KillPidOnDrop(pid),
            );
        }
    };
    assert_eq!(list_tables(&endpoint).0, 200);

    launcher.0.kill().unwrap();
    launcher.0.wait().unwrap();

    let deadline = Instant::now() + STOP_TIMEOUT;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        match lines.recv_timeout(remaining) {
            Ok(_) => continue,
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                panic!("the server was still running {STOP_TIMEOUT:?} after its launcher died")
            }
        }
    }
    let authority = endpoint.strip_prefix("http://").unwrap();
    assert!(
        TcpStream::connect(authority).is_err(),
        "something still answers on {authority}"
    );
    // It exited on its own, so there's nothing left to stop, and its pid may
    // already belong to something else.
    std::mem::forget(server);
}

/// Kills a child this test spawned, if the test ends with it still running.
struct KillOnDrop(Child);

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Kills a process by id when the test has no handle to it: the server a
/// stand-in launcher started, if the test fails before it has exited.
struct KillPidOnDrop(u32);

impl Drop for KillPidOnDrop {
    fn drop(&mut self) {
        let pid = self.0.to_string();
        #[cfg(unix)]
        let _ = Command::new("kill").args(["-9", &pid]).status();
        #[cfg(windows)]
        let _ = Command::new("taskkill").args(["/F", "/PID", &pid]).status();
    }
}

#[test]
fn closing_stdin_shuts_the_server_down_cleanly() {
    let mut server = Launched::spawn(
        serve(&["--port", "0", "--ready-json", "--exit-with-parent"]),
        Stdio::piped(),
    );
    server.ready_line();
    drop(server.child.stdin.take());

    let status = server
        .wait_exit(STOP_TIMEOUT)
        .expect("the server kept running after stdin closed");
    assert!(status.success(), "exit status {status}");
    server.finish();
    assert!(
        server.stderr_text().contains("Shutting down"),
        "no shutdown line:\n{}",
        server.stderr_text()
    );
}

#[test]
fn closing_stdin_under_quiet_logging_prints_no_shutdown_line() {
    let mut server = Launched::spawn(
        serve(&[
            "--port",
            "0",
            "--ready-json",
            "--exit-with-parent",
            "--log",
            "quiet",
        ]),
        Stdio::piped(),
    );
    server.ready_line();
    drop(server.child.stdin.take());

    let status = server
        .wait_exit(STOP_TIMEOUT)
        .expect("the server kept running after stdin closed");
    assert!(status.success(), "exit status {status}");
    server.finish();
    assert!(
        !server.stderr_text().contains("Shutting down"),
        "quiet printed the shutdown line:\n{}",
        server.stderr_text()
    );
}

#[test]
fn the_server_keeps_serving_while_stdin_stays_open() {
    let mut server = Launched::spawn(
        serve(&["--port", "0", "--ready-json", "--exit-with-parent"]),
        Stdio::piped(),
    );
    let line = server.ready_line();
    // Anything a launcher writes is read and thrown away.
    server
        .child
        .stdin
        .as_mut()
        .unwrap()
        .write_all(b"ignored\n")
        .unwrap();
    std::thread::sleep(Duration::from_secs(2));
    assert!(
        server.child.try_wait().unwrap().is_none(),
        "the server exited"
    );
    assert_eq!(list_tables(line["endpoint"].as_str().unwrap()).0, 200);
}

#[cfg(unix)]
#[test]
fn sigterm_stops_the_server_while_stdin_is_still_open() {
    // The stdin reader must not hold shutdown up. A launcher that keeps the
    // pipe open and stops the server with SIGTERM has to see it exit.
    let mut server = Launched::spawn(
        serve(&["--port", "0", "--ready-json", "--exit-with-parent"]),
        Stdio::piped(),
    );
    server.ready_line();
    let status = Command::new("kill")
        .args(["-TERM", &server.child.id().to_string()])
        .status()
        .unwrap();
    assert!(status.success());

    let status = server
        .wait_exit(STOP_TIMEOUT)
        .expect("SIGTERM did not stop the server while its stdin was open");
    assert!(status.success(), "exit status {status}");
}

#[test]
fn writes_survive_a_shutdown_through_stdin() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("data.db");
    let db = db.to_str().unwrap();
    let args = [
        "--port",
        "0",
        "--ready-json",
        "--exit-with-parent",
        "--db-path",
        db,
    ];

    let mut first = Launched::spawn(serve(&args), Stdio::piped());
    let endpoint = first.ready_line()["endpoint"].as_str().unwrap().to_owned();
    let create = r#"{"TableName":"Kept","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"BillingMode":"PAY_PER_REQUEST"}"#;
    assert_eq!(dynamo(&endpoint, "CreateTable", create).0, 200);
    let put = r#"{"TableName":"Kept","Item":{"pk":{"S":"one"}}}"#;
    assert_eq!(dynamo(&endpoint, "PutItem", put).0, 200);
    drop(first.child.stdin.take());
    let status = first
        .wait_exit(STOP_TIMEOUT)
        .expect("the first server kept running");
    assert!(status.success());
    first.finish();

    let second = Launched::spawn(serve(&args), Stdio::piped());
    let endpoint = second.ready_line()["endpoint"].as_str().unwrap().to_owned();
    let get = r#"{"TableName":"Kept","Key":{"pk":{"S":"one"}}}"#;
    let (status, body) = dynamo(&endpoint, "GetItem", get);
    assert_eq!(status, 200);
    assert!(body.contains("\"one\""), "the item was lost: {body}");
}

/// A launcher that reads stderr through a pipe loses that pipe's reader when
/// it's killed, so the shutdown that follows writes to a broken pipe. The
/// write must fail quietly: a panic there aborts the release build before the
/// database closes, leaving its write-ahead log behind.
///
/// Only the release build aborts on panic. In this debug build the panic is
/// caught in the task axum runs the shutdown future in, and the server still
/// exits cleanly, so this test passes with or without the fix. It pins the
/// behaviour; the npm package's "a write survives the runner being killed
/// outright" test runs a release build and is the one that fails without it.
#[test]
fn a_shutdown_with_no_one_reading_stderr_still_closes_the_database() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("data.db");
    let mut server = KillOnDrop(
        serve(&[
            "--port",
            "0",
            "--ready-json",
            "--exit-with-parent",
            "--db-path",
            db.to_str().unwrap(),
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn dynoxide"),
    );
    let mut stdout = BufReader::new(server.0.stdout.take().unwrap());
    let mut line = String::new();
    stdout.read_line(&mut line).unwrap();
    let ready: serde_json::Value = serde_json::from_str(&line).expect("a ready line");
    let endpoint = ready["endpoint"].as_str().unwrap().to_owned();
    let create = r#"{"TableName":"Kept","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"BillingMode":"PAY_PER_REQUEST"}"#;
    assert_eq!(dynamo(&endpoint, "CreateTable", create).0, 200);

    // What a killed launcher leaves: nobody reading either output stream.
    drop(server.0.stderr.take());
    drop(stdout);
    drop(server.0.stdin.take());

    let deadline = Instant::now() + STOP_TIMEOUT;
    let status = loop {
        if let Some(status) = server.0.try_wait().unwrap() {
            break status;
        }
        assert!(
            Instant::now() < deadline,
            "the server kept running after stdin closed"
        );
        std::thread::sleep(Duration::from_millis(50));
    };
    assert!(status.success(), "exit status {status}");
    let wal = dir.path().join("data.db-wal");
    assert!(
        !wal.exists(),
        "the database wasn't closed: {} is still there",
        wal.display()
    );
}

/// With `RUST_LOG` set, requests log to stderr too. A request served after
/// the launcher stops reading stderr must still be answered, and the server
/// must still close its database when stdin closes: a failed log write that
/// panics would drop the request here and abort the release build.
#[test]
fn a_request_logged_with_no_one_reading_stderr_is_still_served() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("data.db");
    let mut server = KillOnDrop(
        serve(&[
            "--port",
            "0",
            "--ready-json",
            "--exit-with-parent",
            "--db-path",
            db.to_str().unwrap(),
        ])
        .env("RUST_LOG", "debug")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn dynoxide"),
    );
    let mut stdout = BufReader::new(server.0.stdout.take().unwrap());
    let mut line = String::new();
    stdout.read_line(&mut line).unwrap();
    let ready: serde_json::Value = serde_json::from_str(&line).expect("a ready line");
    let endpoint = ready["endpoint"].as_str().unwrap().to_owned();

    drop(server.0.stderr.take());
    let create = r#"{"TableName":"Kept","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"BillingMode":"PAY_PER_REQUEST"}"#;
    // Enough requests to fill the pipe's buffer, so the writes fail.
    for _ in 0..200 {
        assert_eq!(list_tables(&endpoint).0, 200);
    }
    assert_eq!(dynamo(&endpoint, "CreateTable", create).0, 200);

    drop(stdout);
    drop(server.0.stdin.take());
    let deadline = Instant::now() + STOP_TIMEOUT;
    let status = loop {
        if let Some(status) = server.0.try_wait().unwrap() {
            break status;
        }
        assert!(
            Instant::now() < deadline,
            "the server kept running after stdin closed"
        );
        std::thread::sleep(Duration::from_millis(50));
    };
    assert!(status.success(), "exit status {status}");
    assert!(
        !dir.path().join("data.db-wal").exists(),
        "the database wasn't closed"
    );
}

#[test]
fn a_server_started_with_stdin_already_closed_stops_at_once() {
    // Passing the flag with no stdin is a launcher bug, and it shows up as a
    // server that stops as soon as it starts, rather than as a hang.
    let mut server = Launched::spawn(
        serve(&["--port", "0", "--ready-json", "--exit-with-parent"]),
        Stdio::null(),
    );
    let status = server
        .wait_exit(STOP_TIMEOUT)
        .expect("the server kept running with stdin closed");
    assert!(status.success(), "exit status {status}");
}

#[test]
fn without_the_flag_a_closed_stdin_changes_nothing() {
    let mut server = Launched::spawn(serve(&["--port", "0", "--ready-json"]), Stdio::null());
    let line = server.ready_line();
    std::thread::sleep(Duration::from_secs(1));
    assert!(
        server.child.try_wait().unwrap().is_none(),
        "the server exited"
    );
    assert_eq!(list_tables(line["endpoint"].as_str().unwrap()).0, 200);
}

#[test]
fn the_no_subcommand_form_exits_when_stdin_closes() {
    let mut command = dynoxide();
    command.args(["--port", "0", "--ready-json", "--exit-with-parent"]);
    let mut server = Launched::spawn(command, Stdio::piped());
    server.ready_line();
    drop(server.child.stdin.take());
    let status = server
        .wait_exit(STOP_TIMEOUT)
        .expect("the server kept running after stdin closed");
    assert!(status.success(), "exit status {status}");
}

#[cfg(feature = "mcp-server")]
#[test]
fn closing_stdin_stops_the_mcp_listener_too() {
    let mut server = Launched::spawn(
        serve(&[
            "--port",
            "0",
            "--ready-json",
            "--exit-with-parent",
            "--mcp",
            "--mcp-port",
            "0",
            "--mcp-no-auth",
        ]),
        Stdio::piped(),
    );
    server.ready_line();
    server.wait_for_stderr("MCP HTTP server listening on");
    drop(server.child.stdin.take());
    let status = server
        .wait_exit(STOP_TIMEOUT)
        .expect("the servers kept running after stdin closed");
    assert!(status.success(), "exit status {status}");
}

/// Run `serve` with `args` until it exits on its own, and return its exit code,
/// stdout and stderr. Panics if it is still running after the ready timeout.
fn serve_until_exit(args: &[&str]) -> (Option<i32>, Vec<String>, String) {
    let mut server = Launched::spawn(serve(args), Stdio::piped());
    let status = server.wait_exit(READY_TIMEOUT);
    let stdout = server.stdout_after_finish();
    let stderr = server.stderr_text();
    let status = status.unwrap_or_else(|| panic!("the server started; stderr:\n{stderr}"));
    (status.code(), stdout, stderr)
}

/// From 1.8.0, with `--mcp` the ready line waits for both listeners, so an MCP
/// listener that can't be bound stops startup before it, with no stdin closed.
#[cfg(feature = "mcp-server")]
#[test]
fn an_mcp_listener_that_cant_be_bound_stops_startup_before_the_ready_line() {
    let held = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mcp_port = held.local_addr().unwrap().port().to_string();
    let (code, stdout, stderr) = serve_until_exit(&[
        "--port",
        "0",
        "--ready-json",
        "--exit-with-parent",
        "--mcp",
        "--mcp-port",
        &mcp_port,
        "--mcp-no-auth",
    ]);
    assert_eq!(code, Some(1), "stderr:\n{stderr}");
    assert!(stdout.is_empty(), "a ready line printed: {stdout:?}");
    assert!(
        stderr.contains(&format!("failed to bind 127.0.0.1:{mcp_port}")),
        "stderr doesn't report the MCP bind failure:\n{stderr}"
    );
}

/// From 1.8.0 `--mcp-port` can't be the same as `--port`, whatever the hosts.
/// On macOS an MCP listener on `127.0.0.1` binds beside a DynamoDB one on
/// `0.0.0.0` and takes its loopback requests, so the pair is refused before
/// anything is bound. No port is bound here, so any number will do.
#[cfg(feature = "mcp-server")]
#[test]
fn the_same_port_for_dynamodb_and_mcp_is_refused() {
    for (host, mcp_host) in [
        ("127.0.0.1", "127.0.0.1"),
        ("0.0.0.0", "127.0.0.1"),
        ("127.0.0.1", "::1"),
    ] {
        let (code, stdout, stderr) = serve_until_exit(&[
            "--host",
            host,
            "--port",
            "48123",
            "--ready-json",
            "--exit-with-parent",
            "--mcp",
            "--mcp-host",
            mcp_host,
            "--mcp-port",
            "48123",
            "--mcp-no-auth",
        ]);
        assert_eq!(code, Some(1), "{host} and {mcp_host}; stderr:\n{stderr}");
        assert!(stdout.is_empty(), "a ready line printed: {stdout:?}");
        assert!(
            stderr.contains("--port and --mcp-port are both 48123"),
            "{host} and {mcp_host}: stderr doesn't name both flags:\n{stderr}"
        );
        assert!(!stderr.contains("Starting DynamoDB"), "{stderr}");
    }
}

/// A taken port is found before the database is opened, so a retry on
/// another port doesn't find a file this run left behind.
#[test]
fn a_taken_port_exits_4_before_the_database_file_is_made() {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = taken.local_addr().unwrap().port();
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("new.db");
    let (code, stdout, stderr) = serve_until_exit(&[
        "--port",
        &port.to_string(),
        "--db-path",
        db_path.to_str().unwrap(),
    ]);
    assert_port_in_use((code, stdout, stderr), port);
    assert!(
        !db_path.exists(),
        "a taken port left {} behind",
        db_path.display()
    );
}

/// A taken DynamoDB port still exits 4 with `--mcp`, before any MCP bind.
/// The MCP port is taken too: tried first, it would fail and exit 1.
#[cfg(feature = "mcp-server")]
#[test]
fn a_taken_port_exits_4_with_mcp_too_and_never_binds_mcp() {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = taken.local_addr().unwrap().port();
    let port_arg = port.to_string();
    let taken_mcp = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mcp_port_arg = taken_mcp.local_addr().unwrap().port().to_string();
    let (code, stdout, stderr) = serve_until_exit(&[
        "--port",
        &port_arg,
        "--ready-json",
        "--exit-with-parent",
        "--mcp",
        "--mcp-port",
        &mcp_port_arg,
        "--mcp-no-auth",
    ]);
    assert_port_in_use((code, stdout, stderr.clone()), port);
    assert!(!stderr.contains("failed to bind"), "{stderr}");
    assert!(!stderr.contains("MCP HTTP server listening on"), "{stderr}");
}

/// The startup lines come in a fixed order with `--mcp`, and changing their
/// text or order is a product major (`docs/versioning.md`).
#[cfg(feature = "mcp-server")]
#[test]
fn the_startup_lines_keep_their_order_with_mcp() {
    let server = Launched::spawn(
        serve(&[
            "--port",
            "0",
            "--ready-json",
            "--exit-with-parent",
            "--mcp",
            "--mcp-port",
            "0",
            "--mcp-no-auth",
        ]),
        Stdio::piped(),
    );
    server.ready_line();
    server.wait_for_stderr("MCP HTTP server listening on");
    let stderr = server.stderr_text();
    let at = |needle: &str| {
        stderr
            .find(needle)
            .unwrap_or_else(|| panic!("no {needle:?} in stderr:\n{stderr}"))
    };
    let starting = at("Starting DynamoDB HTTP server on");
    let dynamo = at("Dynoxide listening on");
    let mcp = at("MCP HTTP server listening on");
    assert!(starting < dynamo && dynamo < mcp, "stderr:\n{stderr}");
}

// --- The MCP server -------------------------------------------------------

/// Run `dynoxide mcp` with `args` and check it refuses `flag`, naming the
/// flag and the reason `reason`, with the exit code of a run-time refusal and
/// nothing on stdout.
#[cfg(feature = "mcp-server")]
fn assert_mcp_refuses(args: &[&str], flag: &str, reason: &str) {
    let out = dynoxide()
        .arg("mcp")
        .args(args)
        .stdin(Stdio::null())
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(
        out.status.code(),
        Some(1),
        "dynoxide mcp {args:?}: {stderr}"
    );
    assert!(
        stderr.contains(flag),
        "the refusal doesn't name {flag}: {stderr}"
    );
    assert!(
        stderr.contains(reason),
        "the refusal doesn't say {reason:?}: {stderr}"
    );
    assert!(
        out.stdout.is_empty(),
        "stdout: {}",
        String::from_utf8_lossy(&out.stdout)
    );
}

#[cfg(feature = "mcp-server")]
#[test]
fn the_stdio_mcp_server_refuses_the_launcher_flags() {
    assert_mcp_refuses(&["--ready-json"], "--ready-json", "stdio");
    assert_mcp_refuses(&["--exit-with-parent"], "--exit-with-parent", "stdio");
}

#[cfg(feature = "mcp-server")]
#[test]
fn the_mcp_http_transport_refuses_the_launcher_flags_and_points_to_serve() {
    assert_mcp_refuses(
        &["--http", "--port", "0", "--ready-json"],
        "--ready-json",
        "dynoxide serve --mcp",
    );
    assert_mcp_refuses(
        &["--http", "--port", "0", "--exit-with-parent"],
        "--exit-with-parent",
        "dynoxide serve --mcp",
    );
}

// --- A database an earlier release wrote -----------------------------------

/// The start of the stderr line a server writes before it copies the index
/// tables of a database an earlier release wrote. `docs/launcher.md` gives it
/// to launchers as the point to stop counting their ready timeout from, and
/// the npm and Python launchers match on it.
const UPGRADING: &str = "Dynoxide is upgrading this database";

/// Put one index table of the file back the way releases up to 1.8.2 made
/// it, keeping its rows: no column for the digest that orders rows sharing
/// an index key, and a primary key of the index key and the table key alone.
/// `columns` are the index key and table key columns, in that order.
fn index_table_as_an_earlier_release_made_it(
    conn: &rusqlite::Connection,
    table: &str,
    columns: [&str; 4],
) {
    let [pk, sk, base_pk, base_sk] = columns;
    conn.execute_batch(&format!(
        "ALTER TABLE \"{table}\" RENAME TO \"{table}::new\";
         DROP INDEX \"{table}::base_key\";
         CREATE TABLE \"{table}\" (
             {pk} TEXT NOT NULL,
             {sk} TEXT NOT NULL DEFAULT '',
             {base_pk} TEXT NOT NULL,
             {base_sk} TEXT NOT NULL DEFAULT '',
             item_json TEXT NOT NULL,
             PRIMARY KEY ({pk}, {sk}, {base_pk}, {base_sk})
         );
         CREATE INDEX \"{table}::base_key\" ON \"{table}\" ({base_pk}, {base_sk});
         INSERT INTO \"{table}\" ({pk}, {sk}, {base_pk}, {base_sk}, item_json)
             SELECT {pk}, {sk}, {base_pk}, {base_sk}, item_json FROM \"{table}::new\";
         DROP TABLE \"{table}::new\";"
    ))
    .unwrap();
}

/// The SQLite table `_tables` records for the index of `Ties` under `key`,
/// such as `gsi:g-all`.
fn stored_index_table(conn: &rusqlite::Connection, key: &str) -> String {
    let stored: String = conn
        .query_row(
            "SELECT index_tables FROM _tables WHERE table_name = 'Ties'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let stored: serde_json::Value = serde_json::from_str(&stored).unwrap();
    stored[key].as_str().unwrap().to_owned()
}

/// Write a database file with this build: table `Ties`, keyed on
/// `(pk, sk)`, with a local index `l-all` on `(pk, l)` and a global index
/// `g-all` on `(g, l)`, and six rows of partition `tie` that share a key in
/// both.
fn ties_file(path: &str) {
    let db = dynoxide::Database::new(path).unwrap();
    db.create_table(
        serde_json::from_value(serde_json::json!({
            "TableName": "Ties",
            "BillingMode": "PAY_PER_REQUEST",
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"},
                {"AttributeName": "l", "AttributeType": "S"},
                {"AttributeName": "g", "AttributeType": "S"}
            ],
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"}
            ],
            "LocalSecondaryIndexes": [{
                "IndexName": "l-all",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "l", "KeyType": "RANGE"}
                ],
                "Projection": {"ProjectionType": "ALL"}
            }],
            "GlobalSecondaryIndexes": [{
                "IndexName": "g-all",
                "KeySchema": [
                    {"AttributeName": "g", "KeyType": "HASH"},
                    {"AttributeName": "l", "KeyType": "RANGE"}
                ],
                "Projection": {"ProjectionType": "ALL"}
            }]
        }))
        .unwrap(),
    )
    .unwrap();
    for sk in ["row-d", "row-f", "row-a", "row-c", "row-e", "row-b"] {
        db.put_item(
            serde_json::from_value(serde_json::json!({
                "TableName": "Ties",
                "Item": {
                    "pk": {"S": "tie"}, "sk": {"S": sk},
                    "l": {"S": "t"}, "g": {"S": "tie"}
                }
            }))
            .unwrap(),
        )
        .unwrap();
    }
}

/// The table sort keys of the rows a Query over HTTP returns, every page of
/// `limit` rows put together.
fn queried_sort_keys(endpoint: &str, query: &serde_json::Value, limit: Option<u64>) -> Vec<String> {
    let mut out = Vec::new();
    let mut query = query.clone();
    if let Some(limit) = limit {
        query["Limit"] = limit.into();
    }
    loop {
        let (status, body) = dynamo(endpoint, "Query", &query.to_string());
        assert_eq!(status, 200, "body: {body}");
        let page: serde_json::Value = serde_json::from_str(&body).unwrap();
        for item in page["Items"].as_array().unwrap() {
            out.push(item["sk"]["S"].as_str().unwrap().to_owned());
        }
        match page.get("LastEvaluatedKey") {
            Some(key) => query["ExclusiveStartKey"] = key.clone(),
            None => return out,
        }
    }
}

/// A server started the way a launcher starts one, on a file whose index
/// tables an earlier release made. It says on stderr that it is upgrading the
/// database and that it has finished, and then answers over HTTP with rows
/// sharing an index key in the order DynamoDB returned them: six rows of one
/// partition sharing a key in a local index on `(pk, l)` and in a global
/// index on `(g, l)`, recorded by Query in both directions in eu-west-2 and
/// us-east-1 on 5 November 2026. The pages of one row and of four are not
/// recorded page by page; they follow from the order being one order. A
/// second start has nothing to upgrade and says nothing.
#[test]
fn a_database_an_earlier_release_wrote_is_upgraded_and_says_so_on_stderr() {
    const LOCAL: [&str; 6] = ["row-b", "row-a", "row-c", "row-f", "row-d", "row-e"];
    const GLOBAL: [&str; 6] = ["row-a", "row-f", "row-b", "row-e", "row-d", "row-c"];

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("earlier.db");
    let path = path.to_str().unwrap();
    ties_file(path);
    {
        let conn = rusqlite::Connection::open(path).unwrap();
        index_table_as_an_earlier_release_made_it(
            &conn,
            &stored_index_table(&conn, "lsi:l-all"),
            ["pk", "sk", "base_pk", "base_sk"],
        );
        index_table_as_an_earlier_release_made_it(
            &conn,
            &stored_index_table(&conn, "gsi:g-all"),
            ["gsi_pk", "gsi_sk", "table_pk", "table_sk"],
        );
        // Schema version 14, the last without the digest.
        let changed = conn
            .execute(
                "UPDATE _config SET value = '14' WHERE key = 'schema_version'",
                [],
            )
            .unwrap();
        assert_eq!(changed, 1);
    }

    let args = [
        "--port",
        "0",
        "--ready-json",
        "--exit-with-parent",
        "--db-path",
        path,
    ];
    let mut first = Launched::spawn(serve(&args), Stdio::piped());
    let endpoint = first.ready_line()["endpoint"].as_str().unwrap().to_owned();
    let started = first.wait_for_stderr(UPGRADING);
    assert!(
        started.starts_with(&format!("{UPGRADING} into the layout")),
        "{started}"
    );
    let finished = first.wait_for_stderr("Dynoxide finished upgrading this database");
    assert!(
        finished.starts_with("Dynoxide finished upgrading this database in ")
            && finished.ends_with(", having copied 2 secondary index tables (12 rows)."),
        "{finished}"
    );

    let local = serde_json::json!({
        "TableName": "Ties",
        "IndexName": "l-all",
        "KeyConditionExpression": "pk = :p AND l = :l",
        "ExpressionAttributeValues": {":p": {"S": "tie"}, ":l": {"S": "t"}}
    });
    let global = serde_json::json!({
        "TableName": "Ties",
        "IndexName": "g-all",
        "KeyConditionExpression": "g = :g AND l = :l",
        "ExpressionAttributeValues": {":g": {"S": "tie"}, ":l": {"S": "t"}}
    });
    for (query, recorded) in [(&local, LOCAL), (&global, GLOBAL)] {
        let index = query["IndexName"].as_str().unwrap();
        for limit in [None, Some(1), Some(4)] {
            assert_eq!(
                queried_sort_keys(&endpoint, query, limit),
                recorded,
                "{index}, {limit:?} a page"
            );
            let mut backwards = query.clone();
            backwards["ScanIndexForward"] = false.into();
            let mut reversed = recorded.to_vec();
            reversed.reverse();
            assert_eq!(
                queried_sort_keys(&endpoint, &backwards, limit),
                reversed,
                "{index} descending, {limit:?} a page"
            );
        }
    }
    // A write to both indexes goes through, which it could not on a table
    // left without the digest column.
    let put = r#"{"TableName":"Ties","Item":{"pk":{"S":"tie"},"sk":{"S":"row-g"},"l":{"S":"u"},"g":{"S":"tie"}}}"#;
    let (status, body) = dynamo(&endpoint, "PutItem", put);
    assert_eq!(status, 200, "body: {body}");

    drop(first.child.stdin.take());
    let status = first
        .wait_exit(STOP_TIMEOUT)
        .expect("the first server kept running");
    assert!(status.success());
    first.finish();

    let mut second = Launched::spawn(serve(&args), Stdio::piped());
    let endpoint = second.ready_line()["endpoint"].as_str().unwrap().to_owned();
    assert_eq!(queried_sort_keys(&endpoint, &local, None), LOCAL);
    drop(second.child.stdin.take());
    assert!(second.wait_exit(STOP_TIMEOUT).is_some());
    second.finish();
    let stderr = second.stderr_text();
    assert!(
        !stderr.contains("upgrading"),
        "a second start upgraded again: {stderr}"
    );
}

/// Age `Ties`'s local index to the layout an earlier release made, and
/// record schema version 14, the last without the digest.
fn local_index_as_an_earlier_release_left_it(conn: &rusqlite::Connection) {
    index_table_as_an_earlier_release_made_it(
        conn,
        &stored_index_table(conn, "lsi:l-all"),
        ["pk", "sk", "base_pk", "base_sk"],
    );
    let changed = conn
        .execute(
            "UPDATE _config SET value = '14' WHERE key = 'schema_version'",
            [],
        )
        .unwrap();
    assert_eq!(changed, 1);
}

/// A Query of `Ties`'s local index for the six `tie` rows.
fn local_tie_query() -> serde_json::Value {
    serde_json::json!({
        "TableName": "Ties",
        "IndexName": "l-all",
        "KeyConditionExpression": "pk = :p AND l = :l",
        "ExpressionAttributeValues": {":p": {"S": "tie"}, ":l": {"S": "t"}}
    })
}

/// Start a server on the file at `path`, check it answers the local index
/// Query with `rows` rows when given them, stop it, and return what it wrote
/// to stderr.
fn serve_once(path: &str, rows: Option<usize>) -> String {
    let args = [
        "--port",
        "0",
        "--ready-json",
        "--exit-with-parent",
        "--db-path",
        path,
    ];
    let mut server = Launched::spawn(serve(&args), Stdio::piped());
    let endpoint = server.ready_line()["endpoint"].as_str().unwrap().to_owned();
    if let Some(rows) = rows {
        assert_eq!(
            queried_sort_keys(&endpoint, &local_tie_query(), None).len(),
            rows
        );
    }
    drop(server.child.stdin.take());
    assert!(server.wait_exit(STOP_TIMEOUT).is_some());
    server.finish();
    server.stderr_text()
}

/// Run `dynoxide mcp --read-only` on the file at `path` and call each of
/// `tools` in turn. Returns each call's result, as many as were answered
/// (none when the open was refused), how the process exited once stdin
/// closed, and its stderr.
#[cfg(feature = "mcp-server")]
fn mcp_read_only(
    path: &str,
    tools: &[(&str, serde_json::Value)],
) -> (Vec<serde_json::Value>, ExitStatus, String) {
    let mut child = dynoxide()
        .args(["mcp", "--read-only", "--db-path", path])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    let mut ask = |message: serde_json::Value, answered: bool| {
        // The process may have exited already, refusing the open.
        if writeln!(stdin, "{message}")
            .and_then(|()| stdin.flush())
            .is_err()
            || !answered
        {
            return None;
        }
        let mut line = String::new();
        match stdout.read_line(&mut line) {
            Ok(n) if n > 0 => Some(serde_json::from_str::<serde_json::Value>(&line).unwrap()),
            _ => None,
        }
    };
    let mut results = Vec::new();
    let initialize = serde_json::json!({
        "jsonrpc": "2.0", "id": 0, "method": "initialize",
        "params": {
            "protocolVersion": "2025-03-26",
            "capabilities": {},
            "clientInfo": {"name": "test", "version": "1.0"}
        }
    });
    if ask(initialize, true).is_some() {
        ask(
            serde_json::json!({"jsonrpc": "2.0", "method": "notifications/initialized"}),
            false,
        );
        for (id, (name, arguments)) in tools.iter().enumerate() {
            let call = serde_json::json!({
                "jsonrpc": "2.0", "id": id + 1, "method": "tools/call",
                "params": {"name": name, "arguments": arguments}
            });
            match ask(call, true) {
                Some(answer) => results.push(answer["result"].clone()),
                None => break,
            }
        }
    }
    drop(ask);
    drop(stdin);
    let output = child.wait_with_output().unwrap();
    (
        results,
        output.status,
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

/// The schema version the file at `path` records.
fn recorded_version(path: &str) -> String {
    rusqlite::Connection::open(path)
        .unwrap()
        .query_row(
            "SELECT value FROM _config WHERE key = 'schema_version'",
            [],
            |r| r.get(0),
        )
        .unwrap()
}

/// `dynoxide mcp --read-only` opens its file read-only, so it never runs an
/// upgrade on it. A file an earlier release wrote that needs nothing changed
/// before it is read is served as it is, keeping its version.
#[cfg(feature = "mcp-server")]
#[test]
fn mcp_read_only_reads_an_earlier_file_without_upgrading_it() {
    let dir = tempfile::tempdir().unwrap();
    // Characters a SQLite URI gives a meaning to, which the path must keep.
    let name = if cfg!(unix) {
        "read only %25 ?x=1 #f.db"
    } else {
        "read only.db"
    };
    let path = dir.path().join(name);
    let path = path.to_str().unwrap();
    ties_file(path);
    rusqlite::Connection::open(path)
        .unwrap()
        .execute(
            "UPDATE _config SET value = '17' WHERE key = 'schema_version'",
            [],
        )
        .unwrap();

    let query = serde_json::json!({
        "table_name": "Ties",
        "index_name": "l-all",
        "key_condition_expression": "pk = :p AND l = :l",
        "expression_attribute_values": {":p": {"S": "tie"}, ":l": {"S": "t"}}
    });
    let put =
        serde_json::json!({"table_name": "Ties", "item": {"pk": {"S": "x"}, "sk": {"S": "y"}}});
    let (results, status, stderr) = mcp_read_only(path, &[("query", query), ("put_item", put)]);
    assert!(status.success(), "{stderr}");
    assert_eq!(results.len(), 2, "{stderr}");
    assert_ne!(results[0]["isError"], true, "{}", results[0]);
    let answer: serde_json::Value =
        serde_json::from_str(results[0]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(answer["Count"], 6, "{answer}");
    assert_eq!(results[1]["isError"], true, "{}", results[1]);
    assert!(!stderr.contains(UPGRADING), "{stderr}");
    assert_eq!(recorded_version(path), "17");

    // A read-only open can't make a file, so a path with none is refused.
    let missing = dir.path().join("missing.db");
    let missing = missing.to_str().unwrap();
    let (results, status, stderr) = mcp_read_only(missing, &[]);
    assert!(results.is_empty() && !status.success());
    assert!(
        stderr.contains(&format!(
            "--read-only opens an existing database file, and there is none at {missing}"
        )),
        "{stderr}"
    );
    assert!(!std::path::Path::new(missing).exists());
}

/// A snapshot, like any `VACUUM INTO` copy, is in rollback mode rather than
/// WAL. `dynoxide mcp --read-only` reads it in that mode, since switching it
/// to WAL would be a write, and leaves the file as it was.
#[cfg(feature = "mcp-server")]
#[test]
fn mcp_read_only_reads_a_snapshot_in_rollback_mode() {
    let dir = tempfile::tempdir().unwrap();
    let live = dir.path().join("live.db");
    let snapshot = dir.path().join("snapshot.db");
    let snapshot = snapshot.to_str().unwrap();
    ties_file(live.to_str().unwrap());
    rusqlite::Connection::open(&live)
        .unwrap()
        .execute("VACUUM INTO ?1", [snapshot])
        .unwrap();
    let journal_mode = || -> String {
        rusqlite::Connection::open_with_flags(snapshot, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap()
            .query_row("PRAGMA journal_mode", [], |r| r.get(0))
            .unwrap()
    };
    assert_eq!(journal_mode(), "delete");

    let query = serde_json::json!({
        "table_name": "Ties",
        "index_name": "l-all",
        "key_condition_expression": "pk = :p AND l = :l",
        "expression_attribute_values": {":p": {"S": "tie"}, ":l": {"S": "t"}}
    });
    let (results, status, stderr) = mcp_read_only(snapshot, &[("query", query)]);
    assert!(status.success(), "{stderr}");
    assert_eq!(results.len(), 1, "{stderr}");
    assert_ne!(results[0]["isError"], true, "{}", results[0]);
    let answer: serde_json::Value =
        serde_json::from_str(results[0]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(answer["Count"], 6, "{answer}");
    assert_eq!(journal_mode(), "delete");
}

/// A file that must be upgraded before it can be read is refused as a
/// read-only file is, and left as it was.
#[cfg(feature = "mcp-server")]
#[test]
fn mcp_read_only_refuses_a_file_that_needs_an_upgrade_and_leaves_it_alone() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("old.db");
    let path = path.to_str().unwrap();
    ties_file(path);
    let local = {
        let conn = rusqlite::Connection::open(path).unwrap();
        local_index_as_an_earlier_release_left_it(&conn);
        stored_index_table(&conn, "lsi:l-all")
    };
    let columns = |path: &str| -> i64 {
        rusqlite::Connection::open(path)
            .unwrap()
            .query_row(
                &format!("SELECT count(*) FROM pragma_table_info('{local}')"),
                [],
                |r| r.get(0),
            )
            .unwrap()
    };
    let before = columns(path);

    let (results, status, stderr) = mcp_read_only(path, &[]);
    assert!(results.is_empty() && !status.success(), "{stderr}");
    assert!(
        stderr.contains("it is open read-only. To upgrade it, open it writable once"),
        "{stderr}"
    );
    assert_eq!(recorded_version(path), "14");
    assert_eq!(columns(path), before);
}

/// The step to schema version 18 indexes the stream records, reading each
/// one, so a start that runs it on a file where a table has or had a stream
/// says it is upgrading. On a file with no stream it says nothing.
#[test]
fn indexing_the_stream_records_is_said_on_stderr_when_there_are_streams() {
    let dir = tempfile::tempdir().unwrap();
    for streamed in [true, false] {
        let path = dir.path().join(format!("streams-{streamed}.db"));
        let path = path.to_str().unwrap();
        {
            let db = dynoxide::Database::new(path).unwrap();
            let mut table = serde_json::json!({
                "TableName": "Streamed",
                "BillingMode": "PAY_PER_REQUEST",
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}]
            });
            if streamed {
                table["StreamSpecification"] =
                    serde_json::json!({"StreamEnabled": true, "StreamViewType": "KEYS_ONLY"});
            }
            db.create_table(serde_json::from_value(table).unwrap())
                .unwrap();
            db.put_item(
                serde_json::from_value(serde_json::json!({
                    "TableName": "Streamed",
                    "Item": {"pk": {"S": "a"}}
                }))
                .unwrap(),
            )
            .unwrap();
        }
        rusqlite::Connection::open(path)
            .unwrap()
            .execute(
                "UPDATE _config SET value = '17' WHERE key = 'schema_version'",
                [],
            )
            .unwrap();
        let stderr = serve_once(path, None);
        assert_eq!(stderr.contains(UPGRADING), streamed, "{streamed}: {stderr}");
        assert_eq!(recorded_version(path), "18");
    }
}

/// CreateTable lists an index before it makes the index's table, and
/// DeleteTable drops the table before it unlists the index, so a file can
/// list an index that has no table. A start that upgrades the file names
/// each one on stderr and carries on: the other index is copied and reads.
/// A start with nothing to upgrade reads no table's metadata, and says
/// nothing.
#[test]
fn an_index_with_no_table_in_the_file_is_named_on_stderr_by_the_upgrade() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("gone.db");
    let path = path.to_str().unwrap();
    ties_file(path);
    let gone = {
        let conn = rusqlite::Connection::open(path).unwrap();
        local_index_as_an_earlier_release_left_it(&conn);
        let gone = stored_index_table(&conn, "gsi:g-all");
        conn.execute_batch(&format!("DROP TABLE \"{gone}\""))
            .unwrap();
        gone
    };

    let stderr = serve_once(path, Some(6));
    let line = stderr
        .lines()
        .find(|line| line.starts_with("Dynoxide found no table for index"))
        .unwrap_or_else(|| panic!("no line for the missing index: {stderr}"));
    assert!(
        line.starts_with("Dynoxide found no table for index g-all of table Ties in this database")
            && line.contains(&format!("{gone:?}")),
        "{line}"
    );
    assert!(stderr.contains(UPGRADING), "{stderr}");
    assert!(
        !stderr.contains("index l-all"),
        "the local index is there: {stderr}"
    );

    let stderr = serve_once(path, Some(6));
    assert!(
        !stderr.contains("Dynoxide found") && !stderr.contains(UPGRADING),
        "nothing to upgrade: {stderr}"
    );
}

/// A start that has steps to run before any index copy says it is upgrading
/// before it runs them, and that it has finished once it has, even with no
/// index table to copy.
#[test]
fn the_steps_before_the_index_copy_are_said_on_stderr_too() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("steps.db");
    let path = path.to_str().unwrap();
    ties_file(path);
    // The stream history step, the one before the index copy, is still to
    // run; every index table is already in this build's layout.
    let changed = rusqlite::Connection::open(path)
        .unwrap()
        .execute(
            "UPDATE _config SET value = '13' WHERE key = 'schema_version'",
            [],
        )
        .unwrap();
    assert_eq!(changed, 1);

    let stderr = serve_once(path, Some(6));
    let lines: Vec<&str> = stderr.lines().collect();
    let started = lines.iter().position(|line| line.starts_with(UPGRADING));
    let finished = lines
        .iter()
        .position(|line| line.starts_with("Dynoxide finished upgrading this database in "));
    assert!(
        matches!((started, finished), (Some(s), Some(f)) if s < f),
        "{stderr}"
    );
    assert!(
        lines[finished.unwrap()].ends_with("s."),
        "nothing was copied: {stderr}"
    );

    let stderr = serve_once(path, Some(6));
    assert!(!stderr.contains("upgrading"), "{stderr}");
}

/// An open that finds the file's write lock held by another process waits for
/// it before it says it is upgrading, as `docs/launcher.md` tells launchers:
/// while the lock is held there is neither the upgrading line nor the ready
/// line, and the server is still running. Once the lock is let go, the
/// upgrade runs and the ready line follows.
#[test]
fn an_upgrade_waits_for_the_write_lock_before_it_says_so() {
    const HELD: Duration = Duration::from_secs(2);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("locked.db");
    let path = path.to_str().unwrap();
    ties_file(path);
    let holder = rusqlite::Connection::open(path).unwrap();
    let changed = holder
        .execute(
            "UPDATE _config SET value = '13' WHERE key = 'schema_version'",
            [],
        )
        .unwrap();
    assert_eq!(changed, 1);
    holder.execute_batch("BEGIN IMMEDIATE").unwrap();

    let args = [
        "--port",
        "0",
        "--ready-json",
        "--exit-with-parent",
        "--db-path",
        path,
    ];
    let mut server = Launched::spawn(serve(&args), Stdio::piped());
    let early = server.stdout_lines.recv_timeout(HELD);
    assert!(
        early.is_err(),
        "a ready line while the lock was held: {early:?}; stderr:\n{}",
        server.stderr_text()
    );
    assert!(
        server.child.try_wait().unwrap().is_none(),
        "the server gave up on the lock; stderr:\n{}",
        server.stderr_text()
    );
    assert!(
        !server.stderr_text().contains(UPGRADING),
        "it said it was upgrading before it had the lock:\n{}",
        server.stderr_text()
    );

    holder.execute_batch("COMMIT").unwrap();
    let endpoint = server.ready_line()["endpoint"].as_str().unwrap().to_owned();
    let started = server.wait_for_stderr(UPGRADING);
    assert!(started.starts_with(UPGRADING), "{started}");
    assert_eq!(list_tables(&endpoint).0, 200);
}

/// A start with no index table to copy reads no table's metadata, so one it
/// couldn't read goes unmentioned and the server still gets to the ready
/// line.
#[test]
fn a_start_with_nothing_to_copy_reads_no_table_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("current.db");
    let path = path.to_str().unwrap();
    ties_file(path);
    rusqlite::Connection::open(path)
        .unwrap()
        .execute(
            "UPDATE _tables SET key_schema = 'x' WHERE table_name = 'Ties'",
            [],
        )
        .unwrap();

    let stderr = serve_once(path, None);
    assert!(!stderr.contains("could not read"), "{stderr}");
    assert!(!stderr.contains(UPGRADING), "{stderr}");
}

/// A table whose metadata can't be read is named on stderr by a start that
/// upgrades the file, which leaves that table's indexes as they are and
/// still gets to the ready line.
#[test]
fn a_table_whose_metadata_cannot_be_read_is_named_on_stderr_by_the_upgrade() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("damaged.db");
    let path = path.to_str().unwrap();
    ties_file(path);
    {
        let conn = rusqlite::Connection::open(path).unwrap();
        local_index_as_an_earlier_release_left_it(&conn);
        conn.execute(
            "UPDATE _tables SET key_schema = 'x' WHERE table_name = 'Ties'",
            [],
        )
        .unwrap();
    }

    let stderr = serve_once(path, None);
    assert!(
        stderr.lines().any(|line| line.starts_with(
            "Dynoxide could not read the indexes of table Ties in this database (Bad key schema JSON"
        )),
        "{stderr}"
    );
}
