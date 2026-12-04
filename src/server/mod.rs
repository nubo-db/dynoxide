//! Axum-based HTTP server exposing the DynamoDB JSON API.
//!
//! Only compiled with the `http-server` feature flag.

// A launcher may have stopped reading stderr by the time anything here
// writes to it, and `eprintln!` panics on that write. Use `crate::stderr_line`.
#![deny(clippy::print_stderr)]

mod auth;
mod origin;

use crate::serde_errors::{deserialize, serialize};
use crate::serialization_checks::pre_check_and_read_layer;
use auth::validate_auth;

use crate::Database;
use crate::net::bind_exclusive;
use crate::origin_policy::OriginPolicy;
use axum::{
    Router,
    body::Body,
    extract::{DefaultBodyLimit, State},
    http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri, header::SERVER},
    response::Response,
    routing::any,
};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpStream};
use std::time::Duration;
use tower_http::set_header::SetResponseHeaderLayer;

/// AWS region used in the health-check response body (mirrors DynamoDB Local behaviour).
const AWS_REGION: &str = "us-east-1";

const CONTENT_TYPE: &str = "application/x-amz-json-1.0";
const TARGET_PREFIX: &str = "DynamoDB_20120810.";
const STREAMS_TARGET_PREFIX: &str = "DynamoDBStreams_20120810.";

pub use crate::server_options::ServerOptions;

/// Check whether the port is already in use by attempting a TCP connection
/// to each address [`probe_addresses`] gives.
fn check_port_available(addr: SocketAddr) -> Result<(), String> {
    let timeout = Duration::from_millis(100);
    for probe in probe_addresses(addr) {
        if TcpStream::connect_timeout(&probe, timeout).is_ok() {
            return Err(port_in_use(
                addr.port(),
                format!("detected listener on {probe}"),
            ));
        }
    }
    Ok(())
}

/// Where a listener would take connections meant for `addr`: the address
/// itself, and the cross-address in the same family (the wildcard for a
/// loopback request and the reverse), to catch Docker binding `0.0.0.0` when
/// dynoxide requests `127.0.0.1`.
///
/// `127.0.0.1` and `[::1]` also probe each other, because a `localhost` client
/// may try either first and reach the other listener instead. Other loopback
/// addresses, such as `127.0.0.2`, don't: no `localhost` client reaches them.
/// A machine without IPv6 refuses the connection, so the port counts as free.
fn probe_addresses(addr: SocketAddr) -> Vec<SocketAddr> {
    let port = addr.port();
    let cross = match addr.ip() {
        IpAddr::V4(ip) if ip.is_loopback() => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
        IpAddr::V4(_) => IpAddr::V4(Ipv4Addr::LOCALHOST),
        IpAddr::V6(ip) if ip.is_loopback() => IpAddr::V6(Ipv6Addr::UNSPECIFIED),
        IpAddr::V6(_) => IpAddr::V6(Ipv6Addr::LOCALHOST),
    };
    let other_localhost = match addr.ip() {
        IpAddr::V4(Ipv4Addr::LOCALHOST) => Some(IpAddr::V6(Ipv6Addr::LOCALHOST)),
        IpAddr::V6(Ipv6Addr::LOCALHOST) => Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
        _ => None,
    };
    [Some(addr.ip()), Some(cross), other_localhost]
        .into_iter()
        .flatten()
        .map(|ip| SocketAddr::new(ip, port))
        .collect()
}

/// The taken-port error, worded in one place. The binary turns a message that
/// starts `port N is already in use` into its taken-port exit status, so every
/// taken-port error goes through here and nothing else may start that way.
fn port_in_use(port: u16, detail: impl std::fmt::Display) -> String {
    format!("port {port} is already in use ({detail})")
}

/// The error for a listener that couldn't be set up on `addr`.
///
/// A requested port that is already bound gets the same `port N is already in
/// use` wording the probe gives, because the binary turns that wording into
/// its taken-port exit status. Port 0 never does: the OS picks the port, so a
/// failure there is the machine running out of ports, not a conflict.
fn bind_failure(addr: SocketAddr, e: std::io::Error) -> String {
    let port = addr.port();
    match e.kind() {
        std::io::ErrorKind::AddrInUse if port != 0 => format!(
            "{}. On Windows, a server stopped moments ago can hold the port until its \
             connections close.",
            port_in_use(port, format!("no listener answered, but {e}"))
        ),
        // Windows also reports a port inside a range Hyper-V or WSL has
        // reserved as access denied, with nothing listening on it.
        std::io::ErrorKind::PermissionDenied if cfg!(windows) && port != 0 => format!(
            "{e}. The port may be in a range Windows has reserved; `netsh interface ipv4 \
             show excludedportrange protocol=tcp` lists them."
        ),
        _ => e.to_string(),
    }
}

/// Start the HTTP server.
pub async fn start(host: &str, port: u16, db: Database) -> Result<(), String> {
    start_with_options(host, port, db, ServerOptions::default()).await
}

/// Start the HTTP server with explicit startup options.
pub async fn start_with_options(
    host: &str,
    port: u16,
    db: Database,
    options: ServerOptions,
) -> Result<(), String> {
    serve_with_options(bind(host, port).await?, db, options).await
}

/// Bind `host:port` with the checks [`start`] makes, without serving yet.
///
/// Hand the listener to [`serve_with_shutdown`] to serve the DynamoDB API on
/// it until your own shutdown future resolves.
///
/// Before binding, it refuses a port that another listener already answers
/// on, including one on the wildcard address and, for `127.0.0.1` or `::1`,
/// one on the other of the two, since a `localhost` client may reach either.
/// The bind itself is exclusive: on Windows no other process can bind the same
/// port beside it. A taken port gives an error starting
/// `port N is already in use`; anything else, such as a privileged port or an
/// address that doesn't parse, gives another message.
///
/// Call it inside a Tokio runtime. It blocks the calling thread for up to
/// about 300 ms while it probes the port, so call it before starting other
/// work on a single-threaded runtime. Dropping the listener frees the port.
///
/// ```no_run
/// # async fn run() -> Result<(), String> {
/// let db = dynoxide::Database::memory().map_err(|e| e.to_string())?;
/// let listener = dynoxide::server::bind("127.0.0.1", 8000).await?;
/// let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
/// # drop(stop);
/// dynoxide::server::serve_with_shutdown(listener, db, async {
///     let _ = stopped.await;
/// })
/// .await
/// # }
/// ```
pub async fn bind(host: &str, port: u16) -> Result<tokio::net::TcpListener, String> {
    let addr: SocketAddr = format!("{host}:{port}")
        .parse()
        .map_err(|e| format!("invalid address {host}:{port}: {e}"))?;

    check_port_available(addr)?;

    let std_listener = bind_exclusive(addr).map_err(|e| bind_failure(addr, e))?;
    tokio::net::TcpListener::from_std(std_listener)
        .map_err(|e| format!("failed to create async listener: {e}"))
}

/// Serve on a listener from [`bind`] the way the `dynoxide` binary does, with
/// everything `options` asks for. [`start_with_options`] is [`bind`] and then
/// this.
///
/// Serving the way the binary does means that it:
///
/// - prints `Dynoxide listening on http://<address>` to stderr, unless the
///   options are [`ServerOptions::quiet`], and the ready line to stdout if
///   [`ServerOptions::with_ready_line`] asked for one;
/// - installs handlers for Ctrl+C and, on Unix, SIGTERM, which stay installed
///   for as long as it serves;
/// - returns only once one of those signals arrives, or the trigger given to
///   [`ServerOptions::with_shutdown_trigger`] fires, and then shuts down as
///   [`serve_with_shutdown`] describes.
///
/// It is also the way to answer browser pages on origins other than the
/// loopback ones: see [`ServerOptions::with_allowed_origins`]. An application
/// that needs its own shutdown future, or must not have signal handlers
/// installed, uses [`serve_with_shutdown`] instead. It has to run inside a
/// Tokio runtime.
///
/// ```no_run
/// # async fn run() -> Result<(), String> {
/// let db = dynoxide::Database::memory().map_err(|e| e.to_string())?;
/// let listener = dynoxide::server::bind("127.0.0.1", 8000).await?;
/// let options = dynoxide::ServerOptions::quiet()
///     .with_allowed_origins(["http://dev.example:3000"])?;
/// dynoxide::server::serve_with_options(listener, db, options).await
/// # }
/// ```
pub async fn serve_with_options(
    listener: tokio::net::TcpListener,
    db: Database,
    options: ServerOptions,
) -> Result<(), String> {
    // With `--port 0` the OS picks the port, so the requested address would
    // report `:0`.
    let local_addr = listener
        .local_addr()
        .map_err(|e| format!("failed to read listener address: {e}"))?;

    if !options.suppresses_informational_messages() {
        crate::stderr_line(format_args!("Dynoxide listening on http://{local_addr}"));
    }
    if options.prints_ready_line() {
        print_ready_line(local_addr)?;
    }

    serve(
        listener,
        db,
        shutdown_signal(
            options.suppresses_informational_messages(),
            options.shutdown_trigger(),
        ),
        options.origin_policy().clone(),
    )
    .await
}

/// The version of the ready line's shape. Adding a field keeps it; removing,
/// renaming or changing the meaning of one is a product major and bumps it
/// (`docs/versioning.md`).
const READY_LINE_SCHEMA: u32 = 1;

/// The JSON object `--ready-json` prints once the listener is bound.
///
/// `host` is the address actually bound. `endpoint` is the URL to hand an
/// SDK, so a wildcard bind is reported on the loopback address of the same
/// family: a client can't connect to `0.0.0.0` everywhere.
fn ready_line(local_addr: SocketAddr) -> ReadyLine {
    let reachable = match local_addr.ip() {
        IpAddr::V4(ip) if ip.is_unspecified() => IpAddr::V4(Ipv4Addr::LOCALHOST),
        IpAddr::V6(ip) if ip.is_unspecified() => IpAddr::V6(Ipv6Addr::LOCALHOST),
        ip => ip,
    };
    ReadyLine {
        event: "ready",
        schema: READY_LINE_SCHEMA,
        version: crate::PRODUCT_VERSION,
        endpoint: format!("http://{}", SocketAddr::new(reachable, local_addr.port())),
        host: local_addr.ip().to_string(),
        port: local_addr.port(),
        pid: std::process::id(),
    }
}

/// The ready line's fields, in the order the documentation shows them. A
/// struct rather than `json!`, which sorts its keys.
#[derive(serde::Serialize)]
struct ReadyLine {
    event: &'static str,
    schema: u32,
    version: &'static str,
    endpoint: String,
    host: String,
    port: u16,
    pid: u32,
}

/// Write the ready line to stdout and flush it, because a launcher reading a
/// pipe would otherwise wait on the buffer.
fn print_ready_line(local_addr: SocketAddr) -> Result<(), String> {
    use std::io::Write;
    let mut stdout = std::io::stdout().lock();
    let line = serde_json::to_string(&ready_line(local_addr))
        .map_err(|e| format!("failed to encode the ready line: {e}"))?;
    writeln!(stdout, "{line}")
        .and_then(|()| stdout.flush())
        .map_err(|e| format!("failed to write the ready line: {e}"))
}

/// Start on a specific listener (for tests).
pub async fn serve_on(listener: tokio::net::TcpListener, db: Database) {
    let app = build_router(db, OriginPolicy::default());
    axum::serve(listener, app).await.unwrap();
}

/// Serve on `listener` until `shutdown` resolves, for an application that
/// embeds the server and has to stop it.
///
/// On shutdown the server stops accepting connections, closes the idle
/// keep-alive ones, lets any request already running finish, and returns once
/// every connection has finished serving. [`start`] is this with a Ctrl-C and
/// SIGTERM handler as the shutdown signal.
///
/// What an embedder should know before relying on it to free a file-backed
/// database (Windows refuses to delete a file that is still open):
///
/// - The return is not an exact "every handle is closed" signal. A connection
///   task lets the server know it has finished a moment before it drops its
///   own clone of `db`, so on a multi-threaded runtime the last clone can
///   outlive the return by an instant. Delete the files with a short retry,
///   and drop your own handle to the database first.
/// - A request that never finishes holds the shutdown for as long as it runs,
///   and so does a client that has sent only part of a request. Wrapping the
///   returned future in a timeout does not free the database, because the
///   connection tasks are detached and keep their clones until they end.
/// - Dropping the last clone closes SQLite, which may checkpoint the
///   write-ahead log, on the runtime thread that drops it.
/// - A bulk put started through the server keeps running on its own thread,
///   with its own clone of `db`, after this returns. Call
///   [`Database::stop_bulk_operations`](crate::Database::stop_bulk_operations)
///   once it has returned to end them.
///
/// Unlike [`start`], this installs no signal handler: `shutdown` is the only
/// thing that stops it. A `shutdown` future that panics, or is dropped, stops
/// the server like any other and the call still returns `Ok(())`, so check your
/// own signal before you go on to delete anything. It has to run inside a Tokio
/// runtime.
///
/// A browser page is answered only when it is served from the machine itself
/// (`localhost`, `127.0.0.1` or `[::1]`). To answer pages on other origins,
/// serve with [`serve_with_options`] and
/// [`ServerOptions::with_allowed_origins`].
pub async fn serve_with_shutdown(
    listener: tokio::net::TcpListener,
    db: Database,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) -> Result<(), String> {
    serve(listener, db, shutdown, OriginPolicy::default()).await
}

/// Serve until `shutdown` resolves, answering the browser origins `origins`
/// allows.
async fn serve(
    listener: tokio::net::TcpListener,
    db: Database,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
    origins: OriginPolicy,
) -> Result<(), String> {
    let app = build_router(db, origins);
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown)
        .await
        .map_err(|e| format!("server failed: {e}"))
}

/// DynamoDB accepts bodies up to 16 MB.
const MAX_BODY_SIZE: usize = 16 * 1024 * 1024;

/// Build the shared axum router used by both `start` and `serve_on`.
fn build_router(db: Database, origins: OriginPolicy) -> Router {
    Router::new()
        .route("/", any(handle_root))
        .fallback(handle_fallback)
        .layer(DefaultBodyLimit::max(MAX_BODY_SIZE))
        .layer(axum::middleware::map_response(
            refuse_too_large_as_dynamodb_does,
        ))
        // Outside every handler, the fallback included, so a page that isn't
        // allowed is refused whatever it asks for. Inside the two layers
        // below, so the refusal still says which server sent it.
        .layer(axum::middleware::from_fn_with_state(
            origin::OriginGate::new(origins),
            origin::enforce,
        ))
        .layer(SetResponseHeaderLayer::overriding(
            SERVER,
            HeaderValue::from_static(concat!("Dynoxide/", env!("DYNOXIDE_PRODUCT_VERSION"))),
        ))
        .layer(SetResponseHeaderLayer::overriding(
            HeaderName::from_static("x-dynoxide-version"),
            HeaderValue::from_static(crate::PRODUCT_VERSION),
        ))
        .with_state(db)
}

/// A body over [`MAX_BODY_SIZE`] gets the answer DynamoDB gives one: `413
/// Request Entity Too Large` with no body and no content type, and the
/// connection closed, since the rest of the body is never read. Any other
/// response passes through unchanged.
async fn refuse_too_large_as_dynamodb_does(response: Response) -> Response {
    if response.status() != StatusCode::PAYLOAD_TOO_LARGE {
        return response;
    }
    let refused = Response::builder()
        .status(StatusCode::PAYLOAD_TOO_LARGE)
        .header(axum::http::header::CONTENT_LENGTH, "0")
        .header(axum::http::header::CONNECTION, "close")
        .body(Body::empty())
        .unwrap();
    crate::net::name_413_as_dynamodb_does(refused).await
}

/// The 404 body DynamoDB returns for non-POST methods.
const NOT_FOUND_BODY: &str = "<UnknownOperationException/>\n";

/// Single handler for all methods on `/`. Dispatches based on method.
///
/// - GET: health check (200)
/// - POST: DynamoDB API dispatch
/// - OPTIONS with Origin: CORS preflight response (200)
/// - OPTIONS without Origin: 404
/// - All other methods (DELETE, PUT, etc.): 404
///
/// `Access-Control-Allow-Origin` is not set here. The origin layer adds it
/// to every response it lets through, since it knows which origin to name.
async fn handle_root(
    method: Method,
    uri: Uri,
    State(db): State<Database>,
    headers: HeaderMap,
    body: String,
) -> Response {
    let has_origin = headers.get("origin").is_some();

    match method {
        Method::GET => {
            let body_str = format!("healthy: dynamodb.{AWS_REGION}.amazonaws.com ");
            dynamo_response_raw(StatusCode::OK, &body_str)
        }
        Method::OPTIONS if has_origin => {
            // CORS preflight: return 200 with CORS headers
            let mut r = Response::builder()
                .status(StatusCode::OK)
                .body(Body::from(""))
                .unwrap();
            add_dynamo_headers(&mut r, b"");
            // Set content-length to 0 explicitly
            r.headers_mut().insert(
                HeaderName::from_static("content-length"),
                HeaderValue::from_static("0"),
            );
            r.headers_mut().insert(
                HeaderName::from_static("access-control-max-age"),
                HeaderValue::from_static("172800"),
            );
            // Echo back request headers and method if present
            if let Some(req_headers) = headers.get("access-control-request-headers") {
                r.headers_mut().insert(
                    HeaderName::from_static("access-control-allow-headers"),
                    req_headers.clone(),
                );
            }
            if let Some(req_method) = headers.get("access-control-request-method") {
                r.headers_mut().insert(
                    HeaderName::from_static("access-control-allow-methods"),
                    req_method.clone(),
                );
            }
            r
        }
        Method::POST => handle_request(uri, State(db), headers.clone(), body).await,
        _ => {
            // OPTIONS without Origin, DELETE, PUT, PATCH, etc.: all return 404.
            dynamo_response_raw(StatusCode::NOT_FOUND, NOT_FOUND_BODY)
        }
    }
}

/// Fallback for all unmatched routes: returns 404.
async fn handle_fallback() -> Response {
    dynamo_response_raw(StatusCode::NOT_FOUND, NOT_FOUND_BODY)
}

async fn shutdown_signal(
    suppress_informational_messages: bool,
    trigger: Option<tokio::sync::watch::Receiver<bool>>,
) {
    let triggered = async move {
        match trigger {
            // An error means the sender went away without firing, which is
            // not a request to stop.
            Some(mut rx) => {
                if rx.wait_for(|fired| *fired).await.is_err() {
                    std::future::pending::<()>().await;
                }
            }
            None => std::future::pending::<()>().await,
        }
    };
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm =
            signal(SignalKind::terminate()).expect("failed to install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {},
            _ = sigterm.recv() => {},
            () = triggered => {},
        }
    }
    #[cfg(not(unix))]
    {
        tokio::select! {
            r = tokio::signal::ctrl_c() => r.expect("failed to install CTRL+C handler"),
            () = triggered => {},
        }
    }
    if !suppress_informational_messages {
        crate::stderr_line(format_args!("\nShutting down..."));
    }
}

async fn handle_request(
    uri: Uri,
    State(db): State<Database>,
    headers: HeaderMap,
    body: String,
) -> Response {
    // Check Content-Type header - DynamoDB accepts both application/json and
    // application/x-amz-json-1.0, with optional parameters (e.g. ;charset=utf-8).
    // The response Content-Type echoes the base media type from the request.
    let raw_ct = headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");

    // Strip parameters and whitespace: "  application/json  ; charset=utf-8" → "application/json"
    let base_ct = raw_ct.split(';').next().unwrap_or("").trim();

    let is_amz_json = base_ct.eq_ignore_ascii_case(CONTENT_TYPE);
    let is_plain_json = base_ct.eq_ignore_ascii_case("application/json");

    // If neither recognised Content-Type AND there is a body, return 404.
    // A POST with no body (or empty body) and no Content-Type is still treated
    // as a DynamoDB request (DynamoDB accepts it and parses the empty body as JSON).
    if !is_amz_json && !is_plain_json && (!body.is_empty() || !raw_ct.is_empty()) {
        return dynamo_response_raw(StatusCode::NOT_FOUND, NOT_FOUND_BODY);
    }

    // Determine response content-type: echo the request's base media type.
    // application/x-amz-json-1.0 requests get that back; everything else gets application/json.
    let response_ct = if is_amz_json {
        CONTENT_TYPE
    } else {
        "application/json"
    };

    // A number token JSON doesn't allow is read as DynamoDB reads it: each one
    // stands in as a valid number for the parser, and the token's text is kept
    // for the request's integer members (see `number_tokens`). Nothing after
    // this awaits, so the table holds for the rest of the request.
    let (body, stand_ins) = match crate::number_tokens::stand_in_malformed_numbers(&body) {
        Some((replaced, stand_ins)) => {
            drop(body);
            (replaced, Some(stand_ins))
        }
        None => (body, None),
    };
    // The request is answered for the region it was signed for, which every
    // ARN in the answer names. The scope covers the whole answer, the checks
    // that run before dispatch included, and nothing inside it awaits, so the
    // region can't reach another request this thread goes on to answer.
    let region = auth::signing_region(&headers, &uri);
    // The address the client sent the request to, which DescribeEndpoints
    // gives back.
    let address = headers
        .get(axum::http::header::HOST)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
        .or_else(|| uri.authority().map(|a| a.to_string()));
    crate::region::with_region(region, || {
        crate::request_address::with_address(address, || {
            crate::number_tokens::with_stand_ins(stand_ins, || {
                answer(&uri, &db, &headers, body, response_ct)
            })
        })
    })
}

/// Answer a request whose content type has been accepted.
fn answer(
    uri: &Uri,
    db: &Database,
    headers: &HeaderMap,
    body: String,
    response_ct: &'static str,
) -> Response {
    // Try to parse body as JSON. DynamoDB requires a valid JSON object.
    // Non-JSON → SerializationException (no message). Valid JSON nested deeper
    // than the parser follows is still read, as DynamoDB reads it: see
    // `deep_nesting`.
    let mut too_deep = false;
    if !body.is_empty()
        && let Err(e) = crate::serde_errors::body_value(&body)
    {
        if crate::deep_nesting::is_depth_failure(&e) {
            too_deep = true;
        } else {
            return serialization_exception_bare(response_ct);
        }
    }

    // Check x-amz-target header
    // NOTE: empty body check happens after target resolution - DynamoDB returns
    // UnknownOperationException if no target, even with empty body.
    let target = match headers.get("x-amz-target").and_then(|v| v.to_str().ok()) {
        Some(t) => t,
        None => {
            // No target header - UnknownOperationException (no message)
            return unknown_operation_response(response_ct);
        }
    };

    let operation = target
        .strip_prefix(TARGET_PREFIX)
        .or_else(|| target.strip_prefix(STREAMS_TARGET_PREFIX));

    let operation = match operation {
        Some(op) if crate::dynamo_ops::is_known_operation(op) => op,
        _ => {
            // Unrecognised target prefix or unknown operation
            return unknown_operation_response(response_ct);
        }
    };

    // Validate authentication headers - DynamoDB checks auth after target resolution.
    if let Some(auth_error) = validate_auth(headers, uri, response_ct) {
        return auth_error;
    }

    // Empty body with a valid target → SerializationException (bare, no message).
    // DynamoDB requires a JSON body for all operations.
    if body.is_empty() {
        return serialization_exception_bare(response_ct);
    }

    tracing::debug!(operation, body_len = body.len(), "request");
    tracing::trace!(operation, body = %body, "request body");

    // PartiQL parameters fail on whichever fault DynamoDB's walk meets first
    // (see `deep_nesting::parameter_order`). A rewrite can leave the body
    // shallow enough to parse, so whether it is too deep is decided again.
    let body = match crate::deep_nesting::in_walk_order(operation, &body) {
        Some((rewritten, still_too_deep)) => {
            too_deep = still_too_deep;
            rewritten
        }
        None => body,
    };

    let result = if too_deep {
        match crate::deep_nesting::resolve(operation, &body) {
            crate::deep_nesting::DeepBody::Unreadable => {
                return serialization_exception_bare(response_ct);
            }
            crate::deep_nesting::DeepBody::Refuse(e) => Err(e),
            crate::deep_nesting::DeepBody::Run(rewritten) => dispatch(db, operation, &rewritten),
        }
    } else {
        dispatch(db, operation, &body)
    };

    match result {
        Ok(json) => {
            tracing::debug!(operation, body_len = json.len(), "response");
            tracing::trace!(operation, body = %json, "response body");
            dynamo_response(StatusCode::OK, response_ct, json)
        }
        Err(e) => {
            let status = StatusCode::from_u16(e.status_code()).unwrap_or(StatusCode::BAD_REQUEST);
            let json = e.to_json_for(operation);
            // An answer quoting a stand-in comes from a member that doesn't
            // read malformed tokens. It gets the answer the token got before
            // DynamoDB's reading of them was known.
            if crate::number_tokens::error_quotes_stand_in(&json) {
                return serialization_exception_bare(response_ct);
            }
            tracing::warn!(operation, status = %status, "error response");
            tracing::trace!(operation, body = %json, "error response body");
            dynamo_response(status, response_ct, json)
        }
    }
}

/// SerializationException with no message (just `__type`).
/// Used for JSON parse failures at the connection level.
fn serialization_exception_bare(content_type: &str) -> Response {
    let body = r#"{"__type":"com.amazon.coral.service#SerializationException"}"#.to_string();
    dynamo_response(StatusCode::BAD_REQUEST, content_type, body)
}

/// UnknownOperationException with no message (just `__type`).
fn unknown_operation_response(content_type: &str) -> Response {
    let body = r#"{"__type":"com.amazon.coral.service#UnknownOperationException"}"#.to_string();
    dynamo_response(StatusCode::BAD_REQUEST, content_type, body)
}

fn dispatch(db: &Database, operation: &str, body: &str) -> crate::Result<String> {
    // A number given where it fails the request whatever its value, for a
    // boolean or in an attribute value, is named by how it was written,
    // which serde_json forgets for some numbers.
    let body = crate::serde_errors::misread_numbers_as_written(body);
    let body = body.as_ref();
    // Pre-check JSON field types for operations that use serde_json::Value
    // internally. These checks must run before serde deserialisation because
    // serde_json::Value accepts any JSON type, so type mismatches on
    // list/struct fields would silently pass through.
    //
    // The request's values are read under the validation layer the operation
    // runs on, or the older layer for a request that holds a boolean written
    // as a string or a value with more than one member; the layer decides how
    // a value it refuses is worded. The operation runs to completion on this
    // thread (the database blocks on it), so the layer holds for the whole
    // call. The request is read from the body the checks return, which
    // rewrites a form DynamoDB reads by position to its object form.
    let checked = pre_check_and_read_layer(operation, body);
    let layer = checked.as_ref().map_or_else(
        |_| crate::validation::ValueLayer::for_operation(operation),
        |(_, l)| *l,
    );
    let result = checked.and_then(|(body, layer)| {
        crate::types::with_value_layer(layer, || dispatch_operation(db, operation, &body))
    });

    // DynamoDB wraps the request-validation family in the
    // "1 validation error detected: " envelope on PutItem, UpdateItem and
    // DeleteItem read on the current layer, and reports it bare everywhere
    // else. The wire-invisible EnvelopedValidation tag must never escape
    // dispatch. ExecuteStatement's condition failure carrying an item is
    // written in its own shape.
    result.map_err(|e| {
        let resolved = crate::validation::resolve_request_validation_on(operation, layer, e);
        crate::errors::for_operation(operation, resolved)
    })
}

fn dispatch_operation(db: &Database, operation: &str, body: &str) -> crate::Result<String> {
    match operation {
        "CreateTable" => {
            let req = deserialize(body)?;
            let resp = db.create_table(req)?;
            serialize(&resp)
        }
        "DeleteTable" => {
            let req = deserialize(body)?;
            let resp = db.delete_table(req)?;
            serialize(&resp)
        }
        "DescribeTable" => {
            let req = deserialize(body)?;
            let resp = db.describe_table(req)?;
            serialize(&resp)
        }
        "ListTables" => {
            let req = deserialize(body)?;
            let resp = db.list_tables(req)?;
            serialize(&resp)
        }
        "UpdateTable" => {
            let req = deserialize(body)?;
            let resp = db.update_table(req)?;
            serialize(&resp)
        }
        "PutItem" => {
            let req = deserialize(body)?;
            let resp = db.put_item(req)?;
            serialize(&resp)
        }
        "GetItem" => {
            let req = deserialize(body)?;
            let resp = db.get_item(req)?;
            serialize(&resp)
        }
        "DeleteItem" => {
            let req = deserialize(body)?;
            let resp = db.delete_item(req)?;
            serialize(&resp)
        }
        "UpdateItem" => {
            let req = deserialize(body)?;
            let resp = db.update_item(req)?;
            serialize(&resp)
        }
        "Query" => {
            let req = deserialize(body)?;
            let resp = db.query(req)?;
            serialize(&resp)
        }
        "Scan" => {
            let req = deserialize(body)?;
            let resp = db.scan(req)?;
            serialize(&resp)
        }
        "SearchVectors" => {
            let req = deserialize(body)?;
            let resp = db.search_vectors(req)?;
            serialize(&resp)
        }
        "BatchGetItem" => {
            let req = deserialize(body)?;
            let resp = db.batch_get_item(req)?;
            serialize(&resp)
        }
        "BatchWriteItem" => {
            let req = deserialize(body)?;
            let resp = db.batch_write_item(req)?;
            serialize(&resp)
        }
        "TransactWriteItems" => {
            let req = deserialize(body)?;
            let resp = db.transact_write_items(req)?;
            serialize(&resp)
        }
        "TransactGetItems" => {
            let req = deserialize(body)?;
            let resp = db.transact_get_items(req)?;
            serialize(&resp)
        }
        "ListStreams" => {
            let req = deserialize(body)?;
            let resp = db.list_streams(req)?;
            serialize(&resp)
        }
        "DescribeStream" => {
            let req = deserialize(body)?;
            let resp = db.describe_stream(req)?;
            serialize(&resp)
        }
        "GetShardIterator" => {
            let req = deserialize(body)?;
            let resp = db.get_shard_iterator(req)?;
            serialize(&resp)
        }
        "GetRecords" => {
            let req = deserialize(body)?;
            let resp = db.get_records(req)?;
            serialize(&resp)
        }
        "UpdateTimeToLive" => {
            let req = deserialize(body)?;
            let resp = db.update_time_to_live(req)?;
            serialize(&resp)
        }
        "DescribeTimeToLive" => {
            let req = deserialize(body)?;
            let resp = db.describe_time_to_live(req)?;
            serialize(&resp)
        }
        "ExecuteStatement" => {
            let req = deserialize(body)?;
            let resp = db.execute_statement(req)?;
            serialize(&resp)
        }
        "ExecuteTransaction" => {
            let req = deserialize(body)?;
            let resp = db.execute_transaction(req)?;
            serialize(&resp)
        }
        "BatchExecuteStatement" => {
            let req = deserialize(body)?;
            let resp = db.batch_execute_statement(req)?;
            serialize(&resp)
        }
        "TagResource" => {
            let req = deserialize(body)?;
            let resp = db.tag_resource(req)?;
            serialize(&resp)
        }
        "UntagResource" => {
            let req = deserialize(body)?;
            let resp = db.untag_resource(req)?;
            serialize(&resp)
        }
        "ListTagsOfResource" => {
            let req = deserialize(body)?;
            let resp = db.list_tags_of_resource(req)?;
            serialize(&resp)
        }
        "DescribeLimits" => {
            let req = deserialize(body)?;
            let resp = db.describe_limits(req)?;
            serialize(&resp)
        }
        "DescribeEndpoints" => {
            let req = deserialize(body)?;
            let resp = db.describe_endpoints(req)?;
            serialize(&resp)
        }
        "DescribeContributorInsights" => {
            let req = deserialize(body)?;
            let resp = db.describe_contributor_insights(req)?;
            serialize(&resp)
        }
        "UpdateContributorInsights" => {
            let req = deserialize(body)?;
            let resp = db.update_contributor_insights(req)?;
            serialize(&resp)
        }
        "ListContributorInsights" => {
            let req = deserialize(body)?;
            let resp = db.list_contributor_insights(req)?;
            serialize(&resp)
        }
        "PutResourcePolicy" => {
            let req = deserialize(body)?;
            let resp = db.put_resource_policy(req)?;
            serialize(&resp)
        }
        "GetResourcePolicy" => {
            let req = deserialize(body)?;
            let resp = db.get_resource_policy(req)?;
            serialize(&resp)
        }
        "DeleteResourcePolicy" => {
            let req = deserialize(body)?;
            let resp = db.delete_resource_policy(req)?;
            serialize(&resp)
        }
        "StartBulkPutItems" => {
            let req = deserialize(body)?;
            let resp = db.start_bulk_put_items(req)?;
            serialize(&resp)
        }
        "DescribeBulkOperation" => {
            let req = deserialize(body)?;
            let resp = db.describe_bulk_operation(req)?;
            serialize(&resp)
        }
        "ListBulkOperations" => {
            let req = deserialize(body)?;
            let resp = db.list_bulk_operations(req)?;
            serialize(&resp)
        }
        "CancelBulkOperation" => {
            let req = deserialize(body)?;
            let resp = db.cancel_bulk_operation(req)?;
            serialize(&resp)
        }
        "CreateBackup" => {
            let req = deserialize(body)?;
            let resp = db.create_backup(req)?;
            serialize(&resp)
        }
        "DescribeBackup" => {
            let req = deserialize(body)?;
            let resp = db.describe_backup(req)?;
            serialize(&resp)
        }
        "ListBackups" => {
            let req = deserialize(body)?;
            let resp = db.list_backups(req)?;
            serialize(&resp)
        }
        "DeleteBackup" => {
            let req = deserialize(body)?;
            let resp = db.delete_backup(req)?;
            serialize(&resp)
        }
        "RestoreTableFromBackup" => {
            let req = deserialize(body)?;
            let resp = db.restore_table_from_backup(req)?;
            serialize(&resp)
        }
        "DescribeContinuousBackups" => {
            let req = deserialize(body)?;
            let resp = db.describe_continuous_backups(req)?;
            serialize(&resp)
        }
        "UpdateContinuousBackups" => {
            let req = deserialize(body)?;
            let resp = db.update_continuous_backups(req)?;
            serialize(&resp)
        }
        "RestoreTableToPointInTime" => {
            let req = deserialize(body)?;
            let resp = db.restore_table_to_point_in_time(req)?;
            serialize(&resp)
        }
        _ => {
            // This should not be reachable because the dynamo_ops::is_known_operation
            // gate on the target match filters first, but handle it defensively.
            Err(crate::DynoxideError::SerializationException(
                "UnknownOperationException".to_string(),
            ))
        }
    }
}

/// Generate a DynamoDB-style request ID: 52 uppercase hex characters.
/// Real DynamoDB uses `[0-9A-Z]{52}`.
fn generate_request_id() -> String {
    use uuid::Uuid;
    // Generate two UUIDs and concat their uppercase hex (32 chars each → 64 chars, take 52)
    let u1 = Uuid::now_v7();
    let u2 = Uuid::now_v7();
    let hex = format!(
        "{}{}",
        u1.as_simple().to_string().to_ascii_uppercase(),
        u2.as_simple().to_string().to_ascii_uppercase()
    );
    hex[..52].to_string()
}

/// Compute CRC32 of response body and return as string.
fn compute_crc32(body: &[u8]) -> String {
    crc32fast::hash(body).to_string()
}

/// Add standard DynamoDB headers to a response: x-amzn-requestid, x-amz-crc32, content-length.
fn add_dynamo_headers(response: &mut Response, body_bytes: &[u8]) {
    let headers = response.headers_mut();
    headers.insert(
        HeaderName::from_static("x-amzn-requestid"),
        HeaderValue::from_str(&generate_request_id()).unwrap(),
    );
    headers.insert(
        HeaderName::from_static("x-amz-crc32"),
        HeaderValue::from_str(&compute_crc32(body_bytes)).unwrap(),
    );
    headers.insert(
        HeaderName::from_static("content-length"),
        HeaderValue::from_str(&body_bytes.len().to_string()).unwrap(),
    );
}

/// Build a response with proper DynamoDB headers (requestid, crc32, content-length).
fn dynamo_response(status: StatusCode, content_type: &str, body_str: String) -> Response {
    let body_bytes = body_str.as_bytes();
    let mut resp = Response::builder()
        .status(status)
        .header("content-type", content_type)
        .body(Body::from(body_str.clone()))
        .unwrap();
    add_dynamo_headers(&mut resp, body_bytes);
    resp
}

/// Build a response with proper DynamoDB headers for a raw byte body (e.g. HTML 404).
fn dynamo_response_raw(status: StatusCode, body_str: &str) -> Response {
    let body_bytes = body_str.as_bytes();
    let mut resp = Response::builder()
        .status(status)
        .body(Body::from(body_str.to_string()))
        .unwrap();
    add_dynamo_headers(&mut resp, body_bytes);
    resp
}

#[cfg(test)]
mod probe_address_tests {
    use super::probe_addresses;

    fn probes(addr: &str) -> Vec<String> {
        probe_addresses(addr.parse().unwrap())
            .iter()
            .map(|a| a.to_string())
            .collect()
    }

    #[test]
    fn localhost_in_either_family_probes_the_other() {
        assert_eq!(
            probes("127.0.0.1:8000"),
            ["127.0.0.1:8000", "0.0.0.0:8000", "[::1]:8000"]
        );
        assert_eq!(
            probes("[::1]:8000"),
            ["[::1]:8000", "[::]:8000", "127.0.0.1:8000"]
        );
    }

    /// No `localhost` client reaches 127.0.0.2, so a listener on `[::1]`
    /// can't take its requests.
    #[test]
    fn another_loopback_address_probes_only_its_own_family() {
        assert_eq!(probes("127.0.0.2:8000"), ["127.0.0.2:8000", "0.0.0.0:8000"]);
    }

    #[test]
    fn a_wildcard_probes_localhost_in_its_family() {
        assert_eq!(probes("0.0.0.0:8000"), ["0.0.0.0:8000", "127.0.0.1:8000"]);
        assert_eq!(probes("[::]:8000"), ["[::]:8000", "[::1]:8000"]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Error, ErrorKind};

    fn addr(port: u16) -> SocketAddr {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port)
    }

    #[test]
    fn a_probe_hit_gets_the_port_in_use_wording() {
        assert_eq!(
            port_in_use(8000, "detected listener on 127.0.0.1:8000"),
            "port 8000 is already in use (detected listener on 127.0.0.1:8000)"
        );
    }

    #[test]
    fn a_taken_fixed_port_gets_the_port_in_use_wording() {
        let message = bind_failure(addr(8000), Error::new(ErrorKind::AddrInUse, "in use"));
        assert!(
            message.starts_with("port 8000 is already in use (no listener answered"),
            "{message}"
        );
    }

    /// With port 0 the OS picks the port, so running out is not a conflict
    /// and must not look like one.
    #[test]
    fn port_zero_running_out_keeps_the_os_error() {
        let message = bind_failure(addr(0), Error::new(ErrorKind::AddrInUse, "in use"));
        assert_eq!(message, "in use");
    }

    #[test]
    fn a_permission_error_is_never_called_taken() {
        let message = bind_failure(addr(1), Error::new(ErrorKind::PermissionDenied, "denied"));
        assert!(!message.contains("already in use"), "{message}");
        assert!(message.starts_with("denied"), "{message}");
        assert_eq!(message.contains("excludedportrange"), cfg!(windows));
    }
}
