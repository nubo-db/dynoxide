//! MCP (Model Context Protocol) server for Dynoxide.
//!
//! Exposes DynamoDB operations as MCP tools, allowing coding agents to
//! interact with the local DynamoDB emulator through structured tool calls.

// A launcher may have stopped reading stderr by the time anything here
// writes to it, and `eprintln!` panics on that write. Use `crate::stderr_line`.
#![deny(clippy::print_stderr)]

mod auth;
mod errors;
mod server;

pub use auth::{
    AuthError, AuthMode, ResolvedAuth, first_run_message, is_loopback_host, resolve_auth,
};
pub use server::{ImportConcern, ImportNotice, ImportReport, McpConfig, McpServer};

use crate::Database;
use std::sync::Arc;

/// Start the MCP server over stdio transport.
///
/// This blocks until the client disconnects. All logging goes to stderr;
/// stdout is reserved for the JSON-RPC transport.
pub async fn serve_stdio(
    db: Database,
    config: McpConfig,
) -> Result<(), Box<dyn std::error::Error>> {
    use rmcp::{ServiceExt, transport::stdio};

    let server = McpServer::with_config(Arc::new(db), config)
        .serve(stdio())
        .await
        .map_err(|e| format!("MCP server error: {e}"))?;

    server.waiting().await?;
    Ok(())
}

/// Transport-level options for the MCP HTTP server.
///
/// Distinct from [`McpConfig`], which is per-session server behaviour cloned
/// into every connection. These are resolved once at startup: where to bind,
/// the bearer-token auth mode, and any operator-added `Host`/`Origin` allowlist
/// entries beyond loopback.
#[derive(Clone, Debug)]
pub struct HttpOptions {
    pub host: String,
    pub port: u16,
    pub auth: AuthMode,
    /// Extra hosts to accept beyond the loopback default. Each entry also adds
    /// a matching `http://<host>` origin. Empty preserves loopback-only.
    pub extra_allowed_hosts: Vec<String>,
}

/// Wrap a bare IPv6 literal in brackets for a URL authority. Leaves IPv4,
/// hostnames, and already-bracketed literals untouched.
fn bracket_ipv6(host: &str) -> String {
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]")
    } else {
        host.to_string()
    }
}

/// Largest MCP request body the HTTP transport accepts; rmcp answers anything
/// bigger with 413. rmcp's own default is 4 MiB. This matches the DynamoDB
/// listener's 16 MiB so a large `bulk_put_items` fits on either server.
const MAX_REQUEST_BODY_BYTES: usize = 16 * 1024 * 1024;

/// Format a `host:port` bind address, bracketing bare IPv6 literals.
fn format_bind_addr(host: &str, port: u16) -> String {
    format!("{}:{}", bracket_ipv6(host), port)
}

/// Start the MCP server over Streamable HTTP transport.
///
/// Binds to `opts.host:opts.port` and serves MCP at `/mcp`, behind the
/// bearer-token auth layer.
pub async fn serve_http(
    db: Database,
    opts: HttpOptions,
    config: McpConfig,
) -> Result<(), Box<dyn std::error::Error>> {
    serve_http_with_shutdown(db, opts, config, None).await
}

/// Start the MCP server over Streamable HTTP with an external shutdown signal.
pub async fn serve_http_with_shutdown(
    db: Database,
    opts: HttpOptions,
    config: McpConfig,
    shutdown: Option<tokio_util::sync::CancellationToken>,
) -> Result<(), Box<dyn std::error::Error>> {
    serve_http_with_options(db, opts, config, shutdown, crate::ServerOptions::default()).await
}

/// Start the MCP server over Streamable HTTP with an external shutdown signal
/// and explicit startup options.
///
/// [`crate::ServerOptions::quiet`] suppresses the listening line. Auth
/// warnings are printed by the caller and are not affected.
pub async fn serve_http_with_options(
    db: Database,
    opts: HttpOptions,
    config: McpConfig,
    shutdown: Option<tokio_util::sync::CancellationToken>,
    options: crate::ServerOptions,
) -> Result<(), Box<dyn std::error::Error>> {
    let listener = bind_http(&opts).await?;
    serve_http_on(listener, db, opts, config, shutdown, options).await
}

/// Bind the MCP HTTP listener at `opts.host:opts.port`, without serving yet.
/// See [`bind_http_to`].
#[doc(hidden)]
pub async fn bind_http(
    opts: &HttpOptions,
) -> Result<tokio::net::TcpListener, Box<dyn std::error::Error>> {
    bind_http_to(&opts.host, opts.port).await
}

/// Bind the MCP HTTP listener at `host:port`, without serving yet.
///
/// The binary binds the DynamoDB listener and then this one before it opens
/// the database or imports anything, so a listener that can't be bound stops
/// startup before any of that, and before the ready line. It takes the host
/// and port alone so it can run before the auth options are resolved. It
/// isn't part of the crate's promised API. Call it inside a Tokio runtime.
/// Dropping the listener gives the port back.
#[doc(hidden)]
pub async fn bind_http_to(
    host: &str,
    port: u16,
) -> Result<tokio::net::TcpListener, Box<dyn std::error::Error>> {
    let addr = format_bind_addr(host, port);
    // The shared exclusive-bind path gives this port the same Windows
    // hijack protection as the DynamoDB listener. Unix behaviour is
    // unchanged: tokio's bind also set SO_REUSEADDR there.
    let std_listener = crate::net::bind_exclusive_to(&addr).map_err(std::io::Error::other)?;
    Ok(tokio::net::TcpListener::from_std(std_listener)?)
}

/// Serve MCP over Streamable HTTP on a listener from [`bind_http`].
///
/// The listener decides the address: `opts.host` and `opts.port` aren't used
/// here, only the auth mode and the allowed hosts. It isn't part of the
/// crate's promised API.
#[doc(hidden)]
pub async fn serve_http_on(
    listener: tokio::net::TcpListener,
    db: Database,
    opts: HttpOptions,
    config: McpConfig,
    shutdown: Option<tokio_util::sync::CancellationToken>,
    options: crate::ServerOptions,
) -> Result<(), Box<dyn std::error::Error>> {
    use rmcp::transport::streamable_http_server::{
        StreamableHttpServerConfig, StreamableHttpService, session::local::LocalSessionManager,
    };

    let ct = shutdown.unwrap_or_default();
    let db = Arc::new(db);

    // Loopback defaults, plus any operator-added hosts (for non-loopback binds
    // reached by name). Each added host gets a matching http:// origin. The
    // origins say `:*` because rmcp deprecates entries without a port: they
    // match any port today but will match only port 80 in a later release,
    // which would refuse a browser page served from localhost:3000.
    let mut allowed_hosts: Vec<String> = vec!["localhost".into(), "127.0.0.1".into(), "::1".into()];
    let mut allowed_origins: Vec<String> =
        vec!["http://localhost:*".into(), "http://127.0.0.1:*".into()];
    for host in &opts.extra_allowed_hosts {
        allowed_hosts.push(host.clone());
        allowed_origins.push(format!("http://{}:*", bracket_ipv6(host)));
    }

    // load-bearing: rmcp's config struct is #[non_exhaustive], so struct-literal
    // init does not compile. Keep the field-reassign block.
    #[allow(clippy::field_reassign_with_default)]
    let http_config = {
        let mut c = StreamableHttpServerConfig::default();
        // Stateless, with one JSON body per response: no session to look up,
        // so every request is checked and answered on its own. Requests on
        // protocol 2026-07-28 are always served this way.
        c.legacy_session_mode = false;
        c.json_response = true;
        c.sse_keep_alive = None;
        c.cancellation_token = ct.clone();
        c.max_request_body_bytes = MAX_REQUEST_BODY_BYTES;
        // Explicit DNS rebinding defences. Stating the lists protects against an
        // rmcp default flip. Native clients pass because rmcp skips Origin
        // validation when the header is absent.
        // Bearer-token auth (the .layer below) is the primary control once the
        // bind widens; this allowlist is defense-in-depth for browser origins.
        c.allowed_hosts = allowed_hosts;
        c.allowed_origins = allowed_origins;
        c
    };

    let service: StreamableHttpService<McpServer, LocalSessionManager> = StreamableHttpService::new(
        {
            let db = db.clone();
            let config = config.clone();
            move || Ok(McpServer::with_config(db.clone(), config.clone()))
        },
        Default::default(),
        http_config,
    );

    // Auth runs outside rmcp's Host/Origin checks: unauthenticated callers get
    // 401 regardless of Host; a token holder spoofing Host still hits 403.
    // rmcp's 413 for a body over MAX_REQUEST_BODY_BYTES keeps its body and
    // headers, and takes the reason phrase the DynamoDB listener gives one.
    let router = axum::Router::new()
        .nest_service("/mcp", service)
        .layer(axum::middleware::from_fn_with_state(
            opts.auth.clone(),
            auth::enforce,
        ))
        .layer(axum::middleware::map_response(
            crate::net::name_413_as_dynamodb_does,
        ));
    let local_addr = listener.local_addr()?;

    if !options.suppresses_informational_messages() {
        crate::stderr_line(format_args!(
            "MCP HTTP server listening on http://{local_addr}/mcp"
        ));
    }

    // Don't use with_graceful_shutdown for the MCP transport: persistent
    // Streamable-HTTP sessions held open by MCP clients (Claude Code, Cursor,
    // etc.) don't close on their own, so the drain phase can hang
    // indefinitely. Race the cancellation against the serve future and drop
    // the serve future on cancel; the listener closes, this function returns,
    // and the surrounding tokio::join! in main.rs proceeds so the process
    // exits.
    use std::future::IntoFuture;
    let serve_fut = axum::serve(listener, router).into_future();
    tokio::select! {
        res = serve_fut => res?,
        _ = ct.cancelled_owned() => {}
    }

    Ok(())
}
