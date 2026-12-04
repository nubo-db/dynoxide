//! Dynoxide CLI binary.
//!
//! Supports subcommands:
//! - `dynoxide` or `dynoxide serve`: start the DynamoDB-compatible HTTP server
//! - `dynoxide mcp`: start the MCP server (enabled by default)
//! - `dynoxide import`: import DynamoDB Export data (enabled by default)
//! - `dynoxide healthcheck`: probe a running server for liveness (used by Docker HEALTHCHECK)

#[cfg(any(feature = "http-server", feature = "mcp-server"))]
use dynoxide::Database;

use std::path::PathBuf;

use clap::{Parser, Subcommand, ValueEnum};

#[cfg(any(feature = "http-server", feature = "mcp-server"))]
use tracing_subscriber::EnvFilter;

// CLI always uses vendored OpenSSL (`encryption` feature), never `encryption-cc`.
// Do NOT change these guards to `_has-encryption`: that's for the library API only.
#[cfg(all(feature = "encryption", feature = "http-server"))]
use zeroize::Zeroizing;

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum LogMode {
    /// Suppress informational startup and shutdown messages
    Quiet,
}

#[derive(Parser)]
#[command(

    name = "dynoxide",
    version = dynoxide::PRODUCT_VERSION,
    about = "A DynamoDB emulator, verified against AWS, backed by SQLite",
    after_help = after_help_text(),
    args_conflicts_with_subcommands = true,
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Commands>,

    // --- Top-level args for backward compatibility (no subcommand = serve) ---
    // These are only used when no subcommand is given, for backward compat
    // with `dynoxide --port 8000` style invocations. Combining one with an
    // explicit subcommand is a parse error (args_conflicts_with_subcommands
    // above): the subcommands take these options themselves, so accepting
    // both would silently drop the top-level value.
    /// Host to bind to
    #[arg(long, default_value = "127.0.0.1")]
    host: Option<String>,

    /// Port to listen on
    #[arg(short, long)]
    port: Option<u16>,

    /// Browser origin the DynamoDB listener answers besides pages on
    /// localhost, such as http://dev.example:3000 (repeatable). '*' answers
    /// every origin, which lets any page open in a browser on this machine
    /// reach the database
    #[cfg(feature = "http-server")]
    #[arg(long, value_name = "ORIGIN", value_parser = parse_cors_origin)]
    cors_allow_origin: Vec<String>,

    /// Path to SQLite database file (omit for in-memory)
    #[arg(long)]
    db_path: Option<String>,

    /// Path to file containing the encryption key (requires encryption feature)
    #[arg(long, value_name = "PATH")]
    encryption_key_file: Option<PathBuf>,

    /// Logging mode
    #[arg(long, value_enum, value_name = "MODE")]
    log: Option<LogMode>,

    /// Print one JSON line to stdout once the server is ready, and send log
    /// output to stderr, for launchers that start Dynoxide. See
    /// https://github.com/nubo-db/dynoxide/blob/main/docs/launcher.md
    #[arg(long)]
    ready_json: bool,

    /// Shut down gracefully when stdin closes, so the server stops with the
    /// process that started it. Don't pass it with stdin closed or at /dev/null
    #[arg(long)]
    exit_with_parent: bool,

    /// Make tables and indexes pass through DynamoDB's transient states
    /// (CREATING, UPDATING, DELETING) and refuse what DynamoDB refuses
    /// meanwhile. A state ends when the table is described, as an SDK waiter
    /// does. Off by default: a new table or index is ready at once
    #[arg(long, env = "DYNOXIDE_STRICT_TIMING", value_parser = clap::builder::FalseyValueParser::new())]
    strict_timing: bool,

    /// Folder that stands in for S3 for StartBulkPutItems: bucket `b` is the
    /// folder `b` inside it. Bulk put reads its input and writes its reports
    /// there, and nothing outside it. Must be an existing folder
    #[arg(
        long,
        value_name = "DIR",
        env = "DYNOXIDE_S3_ROOT",
        hide_env_values = true
    )]
    s3_root: Option<PathBuf>,

    /// Schema file (JSON with DescribeTable responses): scaffolds empty tables on startup
    #[cfg(feature = "import")]
    #[arg(long, value_name = "PATH")]
    schema: Option<PathBuf>,
}

#[cfg(any(feature = "http-server", feature = "mcp-server"))]
impl Cli {
    /// Whether this invocation prints the ready line, which reserves stdout
    /// for it.
    fn wants_ready_line(&self) -> bool {
        match &self.command {
            #[cfg(feature = "http-server")]
            None => self.ready_json,
            #[cfg(feature = "http-server")]
            Some(Commands::Serve(args)) => args.ready_json,
            _ => false,
        }
    }
}

#[derive(Subcommand)]
enum Commands {
    /// Start the DynamoDB-compatible HTTP server
    Serve(ServeArgs),

    /// Start the MCP (Model Context Protocol) server
    #[cfg(feature = "mcp-server")]
    Mcp(McpArgs),

    /// Import DynamoDB Export data into a Dynoxide database
    #[cfg(feature = "import")]
    Import(ImportArgs),

    /// Probe a running Dynoxide server for liveness (used by Docker HEALTHCHECK and Kubernetes probes)
    #[cfg(feature = "http-server")]
    Healthcheck(HealthcheckArgs),
}

/// Arguments for the `serve` subcommand.
#[derive(clap::Args)]
#[cfg_attr(not(feature = "http-server"), allow(dead_code))]
struct ServeArgs {
    /// Host to bind to
    #[arg(long, default_value = "127.0.0.1")]
    host: String,

    /// Port to listen on
    #[arg(short, long, default_value_t = 8000)]
    port: u16,

    /// Browser origin the DynamoDB listener answers besides pages on
    /// localhost, such as http://dev.example:3000 (repeatable). '*' answers
    /// every origin, which lets any page open in a browser on this machine
    /// reach the database
    #[cfg(feature = "http-server")]
    #[arg(long, value_name = "ORIGIN", value_parser = parse_cors_origin)]
    cors_allow_origin: Vec<String>,

    /// Path to SQLite database file (omit for in-memory)
    #[arg(long)]
    db_path: Option<String>,

    /// Path to file containing the encryption key (requires encryption feature)
    #[arg(long, value_name = "PATH")]
    encryption_key_file: Option<PathBuf>,

    /// Logging mode
    #[arg(long, value_enum, value_name = "MODE")]
    log: Option<LogMode>,

    /// Print one JSON line to stdout once the server is ready, and send log
    /// output to stderr, for launchers that start Dynoxide. See
    /// https://github.com/nubo-db/dynoxide/blob/main/docs/launcher.md
    #[arg(long)]
    ready_json: bool,

    /// Shut down gracefully when stdin closes, so the server stops with the
    /// process that started it. Don't pass it with stdin closed or at /dev/null
    #[arg(long)]
    exit_with_parent: bool,

    /// Make tables and indexes pass through DynamoDB's transient states
    /// (CREATING, UPDATING, DELETING) and refuse what DynamoDB refuses
    /// meanwhile. A state ends when the table is described, as an SDK waiter
    /// does. Off by default: a new table or index is ready at once
    #[arg(long, env = "DYNOXIDE_STRICT_TIMING", value_parser = clap::builder::FalseyValueParser::new())]
    strict_timing: bool,

    /// Folder that stands in for S3 for StartBulkPutItems: bucket `b` is the
    /// folder `b` inside it. Bulk put reads its input and writes its reports
    /// there, and nothing outside it. Must be an existing folder
    #[arg(
        long,
        value_name = "DIR",
        env = "DYNOXIDE_S3_ROOT",
        hide_env_values = true
    )]
    s3_root: Option<PathBuf>,

    /// Also start MCP server over Streamable HTTP (for Claude Code integration)
    #[cfg(feature = "mcp-server")]
    #[arg(long)]
    mcp: bool,

    /// Port for the MCP HTTP transport (default: 19280). Must differ from a
    /// fixed --port, even when left at its default
    #[cfg(feature = "mcp-server")]
    #[arg(long, default_value_t = 19280, requires = "mcp")]
    mcp_port: u16,

    /// MCP read-only mode: reject all write operations via MCP
    #[cfg(feature = "mcp-server")]
    #[arg(long, requires = "mcp")]
    mcp_read_only: bool,

    /// Path to a OneTable schema file for MCP data model context
    #[cfg(feature = "mcp-server")]
    #[arg(long, value_name = "PATH", requires = "mcp")]
    mcp_data_model: Option<PathBuf>,

    /// Host for the MCP HTTP transport (default: 127.0.0.1)
    #[cfg(feature = "mcp-server")]
    #[arg(long, default_value = "127.0.0.1", requires = "mcp")]
    mcp_host: String,

    /// Bearer token for the MCP HTTP transport. Overrides the persisted token.
    #[cfg(feature = "mcp-server")]
    #[arg(long, env = "DYNOXIDE_MCP_AUTH_TOKEN", hide_env_values = true)]
    mcp_token: Option<String>,

    /// Disable MCP HTTP authentication (loopback binds only)
    #[cfg(feature = "mcp-server")]
    #[arg(long, requires = "mcp")]
    mcp_no_auth: bool,

    /// Extra Host header value to accept on a non-loopback MCP bind (repeatable)
    #[cfg(feature = "mcp-server")]
    #[arg(long, value_name = "HOST", requires = "mcp")]
    mcp_allowed_host: Vec<String>,

    /// Schema file (JSON with DescribeTable responses): scaffolds empty tables on startup
    #[cfg(feature = "import")]
    #[arg(long, value_name = "PATH")]
    schema: Option<PathBuf>,
}

/// Arguments for the `healthcheck` subcommand.
///
/// Defaults match what the `serve` subcommand listens on. The Docker image's
/// HEALTHCHECK directive sets `DYNOXIDE_HEALTHCHECK_HOST` and
/// `DYNOXIDE_HEALTHCHECK_PORT` so users who override `CMD` can also override
/// the probe target with `-e DYNOXIDE_HEALTHCHECK_PORT=...`.
#[cfg(feature = "http-server")]
#[derive(clap::Args)]
struct HealthcheckArgs {
    /// Host to probe. Wildcard hosts (0.0.0.0, ::) are silently rewritten to loopback.
    #[arg(long, env = "DYNOXIDE_HEALTHCHECK_HOST", default_value = "127.0.0.1")]
    host: String,

    /// Port to probe.
    #[arg(long, env = "DYNOXIDE_HEALTHCHECK_PORT", default_value_t = 8000)]
    port: u16,

    /// Total deadline in seconds for the entire probe (resolve + connect + write + read).
    #[arg(long, default_value_t = 3)]
    timeout: u64,
}

/// Arguments for the `mcp` subcommand.
#[cfg(feature = "mcp-server")]
#[derive(clap::Args)]
struct McpArgs {
    /// Path to SQLite database file (omit for in-memory)
    #[arg(long)]
    db_path: Option<String>,

    /// Path to file containing the encryption key (requires encryption feature)
    #[arg(long, value_name = "PATH")]
    encryption_key_file: Option<PathBuf>,

    /// Logging mode
    #[arg(long, value_enum, value_name = "MODE")]
    log: Option<LogMode>,

    /// Use Streamable HTTP transport instead of stdio
    #[arg(long)]
    http: bool,

    /// Accepted only to refuse it with an explanation (see `run_mcp`)
    #[arg(long, hide = true)]
    ready_json: bool,

    /// Accepted only to refuse it with an explanation (see `run_mcp`)
    #[arg(long, hide = true)]
    exit_with_parent: bool,

    /// Host to bind the HTTP transport to (default: 127.0.0.1)
    #[arg(long, default_value = "127.0.0.1", requires = "http")]
    host: String,

    /// Port for the HTTP transport (default: 19280)
    #[arg(long, default_value_t = 19280)]
    port: u16,

    /// Bearer token for the HTTP transport. Overrides the persisted token.
    #[arg(long, env = "DYNOXIDE_MCP_AUTH_TOKEN", hide_env_values = true)]
    token: Option<String>,

    /// Disable HTTP authentication (loopback binds only)
    #[arg(long, requires = "http")]
    no_auth: bool,

    /// Extra Host header value to accept on a non-loopback bind (repeatable)
    #[arg(long, value_name = "HOST", requires = "http")]
    allowed_host: Vec<String>,

    /// Read-only mode: reject all write operations
    #[arg(long)]
    read_only: bool,

    /// Make tables and indexes pass through DynamoDB's transient states
    /// (CREATING, UPDATING, DELETING) and refuse what DynamoDB refuses
    /// meanwhile. A state ends when the table is described, as an SDK waiter
    /// does. Off by default: a new table or index is ready at once
    #[arg(long, env = "DYNOXIDE_STRICT_TIMING", value_parser = clap::builder::FalseyValueParser::new())]
    strict_timing: bool,

    /// Folder that stands in for S3 for StartBulkPutItems: bucket `b` is the
    /// folder `b` inside it. Bulk put reads its input and writes its reports
    /// there, and nothing outside it. Must be an existing folder
    #[arg(
        long,
        value_name = "DIR",
        env = "DYNOXIDE_S3_ROOT",
        hide_env_values = true
    )]
    s3_root: Option<PathBuf>,

    /// Maximum items returned by query/scan (caps the limit parameter; at least 1)
    #[arg(
        long,
        value_name = "N",
        value_parser = clap::builder::RangedU64ValueParser::<usize>::new().range(1..)
    )]
    max_items: Option<usize>,

    /// Maximum response size in bytes for query/scan
    #[arg(long, value_name = "BYTES")]
    max_size_bytes: Option<usize>,

    /// Path to a OneTable schema file for data model context
    #[arg(long, value_name = "PATH")]
    data_model: Option<PathBuf>,

    /// Maximum entities shown in MCP instructions summary (0 = suppress)
    #[arg(long, value_name = "N", default_value_t = 20)]
    data_model_summary_limit: usize,
}

/// Arguments for the `import` subcommand.
///
/// Operates in one of two mutually exclusive modes:
/// - **File mode** (`--output`): import to a SQLite file, then VACUUM and optionally compress.
/// - **Serve mode** (`--serve` or `--mcp`): import into an in-memory database, then start a server.
#[cfg(feature = "import")]
#[derive(clap::Args)]
struct ImportArgs {
    /// Source directory containing DynamoDB Export files
    #[arg(long)]
    source: std::path::PathBuf,

    /// Output SQLite database file path (mutually exclusive with --serve/--mcp)
    // Each flag only exists with its feature, and clap refuses to build the
    // command if a conflict names a missing one.
    #[cfg_attr(
        all(feature = "http-server", feature = "mcp-server"),
        arg(long, conflicts_with_all = ["serve", "mcp"])
    )]
    #[cfg_attr(
        all(feature = "http-server", not(feature = "mcp-server")),
        arg(long, conflicts_with = "serve")
    )]
    #[cfg_attr(
        all(not(feature = "http-server"), feature = "mcp-server"),
        arg(long, conflicts_with = "mcp")
    )]
    #[cfg_attr(not(any(feature = "http-server", feature = "mcp-server")), arg(long))]
    output: Option<std::path::PathBuf>,

    /// Schema file (JSON with DescribeTable responses)
    #[arg(long)]
    schema: std::path::PathBuf,

    /// Anonymisation rules TOML file
    #[arg(long)]
    rules: Option<std::path::PathBuf>,

    /// OneTable schema whose entity key templates rebuild pk, sk and GSI keys after anonymisation
    ///
    /// Also serves as the MCP data model when --mcp is set without --mcp-data-model.
    #[arg(long, value_name = "PATH")]
    data_model: Option<std::path::PathBuf>,

    /// Comma-separated list of table names to import (default: all)
    #[arg(long, value_delimiter = ',')]
    tables: Option<Vec<String>>,

    /// Compress output with zstd (requires --output)
    #[arg(long, requires = "output")]
    compress: bool,

    /// Overwrite existing output file
    #[arg(long)]
    force: bool,

    /// Leave out an item the import refuses, naming it, instead of aborting
    #[arg(long)]
    continue_on_error: bool,

    /// Exit 0 even when the import reports that an original value reached the
    /// output. Without it such a run exits 3, so a pipeline stops.
    #[arg(long)]
    accept_exposure: bool,

    /// Logging mode for the servers started by --serve or --mcp
    #[cfg(any(feature = "http-server", feature = "mcp-server"))]
    #[arg(long, value_enum, value_name = "MODE", conflicts_with = "output")]
    log: Option<LogMode>,

    /// For the servers started by --serve or --mcp: make tables and indexes
    /// pass through DynamoDB's transient states (CREATING, UPDATING, DELETING)
    /// and refuse what DynamoDB refuses meanwhile. The imported tables are
    /// ready at once either way. Off by default
    #[cfg(any(feature = "http-server", feature = "mcp-server"))]
    #[arg(long, env = "DYNOXIDE_STRICT_TIMING", value_parser = clap::builder::FalseyValueParser::new())]
    strict_timing: bool,

    /// For the servers started by --serve or --mcp: the folder that stands in
    /// for S3 for StartBulkPutItems. Must be an existing folder
    #[cfg(any(feature = "http-server", feature = "mcp-server"))]
    #[arg(
        long,
        value_name = "DIR",
        env = "DYNOXIDE_S3_ROOT",
        hide_env_values = true
    )]
    s3_root: Option<PathBuf>,

    /// After import, start an HTTP server with the imported data (in-memory)
    #[cfg(feature = "http-server")]
    #[arg(long, conflicts_with = "output")]
    serve: bool,

    /// Host to bind to when using --serve
    #[cfg(feature = "http-server")]
    #[arg(long, default_value = "127.0.0.1", requires = "serve")]
    host: String,

    /// Port to listen on when using --serve
    #[cfg(feature = "http-server")]
    #[arg(long, default_value_t = 8000, requires = "serve")]
    port: u16,

    /// Browser origin the DynamoDB listener answers besides pages on
    /// localhost when using --serve, such as http://dev.example:3000
    /// (repeatable). '*' answers every origin, which lets any page open in a
    /// browser on this machine reach the database
    #[cfg(feature = "http-server")]
    #[arg(long, value_name = "ORIGIN", value_parser = parse_cors_origin, requires = "serve")]
    cors_allow_origin: Vec<String>,

    /// After import, start an MCP server with the imported data (in-memory)
    ///
    /// Can be combined with --serve to run both HTTP and MCP servers.
    /// When used alone, starts a stdio MCP server.
    /// When used with --serve, starts an HTTP MCP server on --mcp-port.
    #[cfg(feature = "mcp-server")]
    #[arg(long, conflicts_with = "output")]
    mcp: bool,

    /// Port for the MCP HTTP server when using --serve --mcp together. Must differ
    /// from a fixed --port, even when left at its default
    #[cfg(feature = "mcp-server")]
    #[arg(long, default_value_t = 8100, requires = "mcp")]
    mcp_port: u16,

    /// Run MCP server in read-only mode (disable write operations)
    #[cfg(feature = "mcp-server")]
    #[arg(long, requires = "mcp")]
    mcp_read_only: bool,

    /// Path to a OneTable schema file for MCP data model context
    #[cfg(feature = "mcp-server")]
    #[arg(long, value_name = "PATH", requires = "mcp")]
    mcp_data_model: Option<PathBuf>,

    /// Host for the MCP HTTP transport when using --serve --mcp (default: 127.0.0.1)
    #[cfg(feature = "mcp-server")]
    #[arg(long, default_value = "127.0.0.1", requires = "mcp")]
    mcp_host: String,

    /// Bearer token for the MCP HTTP transport. Overrides the persisted token.
    #[cfg(feature = "mcp-server")]
    #[arg(long, env = "DYNOXIDE_MCP_AUTH_TOKEN", hide_env_values = true)]
    mcp_token: Option<String>,

    /// Disable MCP HTTP authentication (loopback binds only)
    #[cfg(feature = "mcp-server")]
    #[arg(long, requires = "mcp")]
    mcp_no_auth: bool,

    /// Extra Host header value to accept on a non-loopback MCP bind (repeatable)
    #[cfg(feature = "mcp-server")]
    #[arg(long, value_name = "HOST", requires = "mcp")]
    mcp_allowed_host: Vec<String>,
}

/// Check one `--cors-allow-origin` value as the arguments are parsed, so a
/// value the server would refuse stops the command before anything starts.
/// The library holds the rules; this asks it and keeps the text as given.
#[cfg(feature = "http-server")]
fn parse_cors_origin(value: &str) -> Result<String, String> {
    dynoxide::ServerOptions::default()
        .with_allowed_origins([value])
        .map(|_| value.to_owned())
}

/// Returns the after_help text. Encryption builds include key guidance.
fn after_help_text() -> &'static str {
    #[cfg(feature = "encryption")]
    {
        "Encryption:\n  \
         Generate a key:     openssl rand -hex 32 > key.hex\n  \
         Start encrypted:    dynoxide --db-path data.db --encryption-key-file key.hex\n  \
         Or via env var:     DYNOXIDE_ENCRYPTION_KEY=<key> dynoxide --db-path data.db\n\n\
         Connect your AWS SDK to http://<host>:<port>"
    }
    #[cfg(not(feature = "encryption"))]
    {
        "Connect your AWS SDK to http://<host>:<port>"
    }
}

// Compile error if no CLI feature is enabled: the binary needs at least one.
#[cfg(not(any(feature = "http-server", feature = "mcp-server", feature = "import")))]
compile_error!(
    "At least one of `http-server`, `mcp-server`, or `import` features must be enabled \
     to build the dynoxide binary."
);

#[cfg(any(feature = "http-server", feature = "mcp-server"))]
#[tokio::main]
async fn main() {
    // Parsed before the log subscriber is installed, because the command
    // decides where the log goes: stdout is reserved for the ready line under
    // `--ready-json`, and for JSON-RPC messages when MCP runs over stdio.
    let cli = Cli::parse();
    // A log write that fails, as one does once a killed launcher stops reading
    // stderr, is dropped. Reporting it would write to stderr again, and that
    // panics, which aborts the release build before the database closes.
    let logs = tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .log_internal_errors(false);
    if cli.wants_ready_line() || speaks_mcp_over_stdio(&cli) {
        logs.with_writer(std::io::stderr).init();
    } else {
        logs.init();
    }

    if let Err(e) = run(cli).await {
        let message = e.to_string();
        // Not eprintln!: with no one reading stderr it panics, and the release
        // build aborts instead of exiting with this status.
        dynoxide::stderr_line(format_args!("error: {message}"));
        std::process::exit(exit_status_for(&message));
    }
}

/// Exit status for a `serve` whose `--port` is already taken: a listener
/// answered on it, or binding it failed because it is in use. Distinct from 1
/// so a launcher that asked for a fixed port can say so without reading
/// stderr. `docs/launcher.md` documents it.
#[cfg(any(feature = "http-server", feature = "mcp-server"))]
const EXIT_PORT_IN_USE: i32 = 4;

/// The exit status for an error `run` returned. The DynamoDB listener reports
/// a taken port as `port N is already in use (...)`, and this crate's own
/// tests pin that wording, so matching it here is not matching OS text.
#[cfg(any(feature = "http-server", feature = "mcp-server"))]
fn exit_status_for(message: &str) -> i32 {
    let taken = message
        .strip_prefix("port ")
        .and_then(|rest| rest.split_once(" is already in use"))
        .is_some_and(|(port, _)| !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit()));
    if taken { EXIT_PORT_IN_USE } else { 1 }
}

// When only the import feature is enabled (no async runtime needed)
#[cfg(all(
    feature = "import",
    not(feature = "http-server"),
    not(feature = "mcp-server")
))]
fn main() {
    if let Err(e) = run_sync() {
        // Not eprintln!, which panics when no one reads stderr.
        dynoxide::stderr_line(format_args!("error: {e}"));
        std::process::exit(1);
    }
}

/// Give `db` the folder that stands in for S3, when one was named. A folder
/// that doesn't exist stops the server from starting, naming the path.
#[cfg(any(feature = "http-server", feature = "mcp-server"))]
fn with_s3_root(
    db: Database,
    s3_root: Option<&std::path::Path>,
) -> Result<Database, Box<dyn std::error::Error>> {
    match s3_root {
        Some(path) => Ok(db.with_s3_root(path)?),
        None => Ok(db),
    }
}

/// Whether this run serves MCP over stdin and stdout. Its stdout then carries
/// only JSON-RPC messages, so log lines have to go to stderr instead.
#[cfg(any(feature = "http-server", feature = "mcp-server"))]
fn speaks_mcp_over_stdio(cli: &Cli) -> bool {
    match &cli.command {
        #[cfg(feature = "mcp-server")]
        Some(Commands::Mcp(args)) => !args.http,
        #[cfg(all(feature = "mcp-server", feature = "import"))]
        Some(Commands::Import(args)) => {
            #[cfg(feature = "http-server")]
            let serve = args.serve;
            #[cfg(not(feature = "http-server"))]
            let serve = false;
            args.mcp && !serve
        }
        _ => false,
    }
}

#[cfg(any(feature = "http-server", feature = "mcp-server"))]
async fn run(cli: Cli) -> Result<(), Box<dyn std::error::Error>> {
    match cli.command {
        #[cfg(feature = "http-server")]
        Some(Commands::Serve(args)) => run_serve(args).await,

        #[cfg(feature = "mcp-server")]
        Some(Commands::Mcp(args)) => run_mcp(args).await,

        #[cfg(feature = "import")]
        Some(Commands::Import(args)) => run_import(args).await,

        #[cfg(feature = "http-server")]
        Some(Commands::Healthcheck(args)) => run_healthcheck(args),

        #[cfg(feature = "http-server")]
        None => {
            // Backward compatibility: no subcommand = serve with top-level args
            let args = ServeArgs {
                host: cli.host.unwrap_or_else(|| "127.0.0.1".to_string()),
                port: cli.port.unwrap_or(8000),
                #[cfg(feature = "http-server")]
                cors_allow_origin: cli.cors_allow_origin,
                db_path: cli.db_path,
                encryption_key_file: cli.encryption_key_file,
                log: cli.log,
                ready_json: cli.ready_json,
                exit_with_parent: cli.exit_with_parent,
                strict_timing: cli.strict_timing,
                s3_root: cli.s3_root,
                #[cfg(feature = "mcp-server")]
                mcp: false,
                #[cfg(feature = "mcp-server")]
                mcp_port: 19280,
                #[cfg(feature = "mcp-server")]
                mcp_read_only: false,
                #[cfg(feature = "mcp-server")]
                mcp_data_model: None,
                #[cfg(feature = "mcp-server")]
                mcp_host: "127.0.0.1".to_string(),
                #[cfg(feature = "mcp-server")]
                mcp_token: None,
                #[cfg(feature = "mcp-server")]
                mcp_no_auth: false,
                #[cfg(feature = "mcp-server")]
                mcp_allowed_host: Vec::new(),
                #[cfg(feature = "import")]
                schema: cli.schema,
            };
            run_serve(args).await
        }

        #[cfg(not(feature = "http-server"))]
        None => {
            dynoxide::stderr_line(format_args!(
                "No subcommand specified. Available subcommands:"
            ));
            #[cfg(feature = "mcp-server")]
            dynoxide::stderr_line(format_args!("  mcp       Start the MCP server"));
            #[cfg(feature = "import")]
            dynoxide::stderr_line(format_args!("  import    Import DynamoDB Export data"));
            std::process::exit(1);
        }

        #[allow(unreachable_patterns)]
        _ => unreachable!(),
    }
}

#[cfg(all(
    feature = "import",
    not(feature = "http-server"),
    not(feature = "mcp-server")
))]
fn run_sync() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();

    match cli.command {
        #[cfg(feature = "import")]
        Some(Commands::Import(args)) => run_import(args),

        None => {
            dynoxide::stderr_line(format_args!(
                "No subcommand specified. Available subcommands:"
            ));
            dynoxide::stderr_line(format_args!("  import    Import DynamoDB Export data"));
            std::process::exit(1);
        }
        #[allow(unreachable_patterns)]
        _ => unreachable!(),
    }
}

// ---------------------------------------------------------------------------
// Serve subcommand (http-server feature)
// ---------------------------------------------------------------------------

#[cfg(feature = "http-server")]
async fn run_serve(args: ServeArgs) -> Result<(), Box<dyn std::error::Error>> {
    #[cfg(feature = "mcp-server")]
    if args.mcp {
        refuse_shared_port(args.port, args.mcp_port)?;
    }

    #[cfg(not(feature = "encryption"))]
    reject_encryption_on_plain_build(args.encryption_key_file.as_ref())?;

    #[cfg(feature = "encryption")]
    let encryption_key =
        resolve_encryption_key(args.encryption_key_file.as_ref(), |k| std::env::var(k))?;

    #[cfg(feature = "encryption")]
    if encryption_key.is_some() && args.db_path.is_none() {
        return Err("encryption key provided but no --db-path specified.\n\
             Encryption requires a persistent database file. In-memory databases \
             are ephemeral and do not benefit from encryption at rest."
            .into());
    }

    // Before the database is opened or scaffolded, so a taken port leaves
    // nothing behind.
    #[cfg(feature = "mcp-server")]
    let (listener, mcp_listener) = bind_listeners(
        &args.host,
        args.port,
        args.mcp.then_some((args.mcp_host.as_str(), args.mcp_port)),
    )
    .await?;
    #[cfg(not(feature = "mcp-server"))]
    let listener = dynoxide::server::bind(&args.host, args.port).await?;

    let db = open_database(
        &args.db_path,
        {
            #[cfg(feature = "encryption")]
            {
                encryption_key.as_deref().map(|s| s.as_str())
            }
            #[cfg(not(feature = "encryption"))]
            {
                None::<&str>
            }
        },
        false,
    )?;

    #[cfg(feature = "import")]
    if let Some(schema_path) = &args.schema {
        let n = dynoxide::import::scaffold_from_schema(&db, schema_path)
            .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
        if !is_quiet(args.log) {
            dynoxide::stderr_line(format_args!("Scaffolded {} table(s) from schema", n));
        }
    }
    // After the scaffolding, so the tables a schema file makes at startup are
    // ready when the server is.
    let db = db.with_strict_timing(args.strict_timing);
    let db = with_s3_root(db, args.s3_root.as_deref())?;

    let mut server_options = dynamodb_server_options(args.log, &args.cors_allow_origin)?;
    if args.ready_json {
        server_options = server_options.with_ready_line();
    }
    if args.exit_with_parent {
        server_options = server_options.with_shutdown_trigger(watch_stdin_for_eof());
    }

    #[cfg(feature = "mcp-server")]
    if let Some(mcp_listener) = mcp_listener {
        let quiet = is_quiet(args.log);
        let mcp_data_model = load_data_model(args.mcp_data_model.as_ref(), quiet)?;
        let mcp_config = dynoxide::mcp::McpConfig {
            read_only: args.mcp_read_only,
            data_model: mcp_data_model,
            ..Default::default()
        };
        let opts = resolve_mcp_http_options(
            &args.mcp_host,
            args.mcp_port,
            args.mcp_token.clone(),
            args.mcp_no_auth,
            args.mcp_allowed_host.clone(),
        )?;
        let mcp_options = server_options.clone();

        if !quiet {
            dynoxide::stderr_line(format_args!(
                "Starting DynamoDB HTTP server on {}:{} + MCP server on {}:{}",
                args.host, args.port, args.mcp_host, args.mcp_port
            ));
        }

        return serve_dynamodb_and_mcp(
            listener,
            mcp_listener,
            db,
            server_options,
            opts,
            mcp_config,
            mcp_options,
        )
        .await;
    }

    let workers = db.clone();
    let served = dynoxide::server::serve_with_options(listener, db, server_options).await;
    stop_bulk_operations(&workers);
    served?;
    Ok(())
}

/// End the bulk operations `db` is running once its server has stopped, so
/// each reads as shut down at once rather than once its lease runs out.
#[cfg(any(feature = "http-server", feature = "mcp-server"))]
fn stop_bulk_operations(db: &Database) {
    if let Err(e) = db.stop_bulk_operations() {
        dynoxide::stderr_line(format_args!(
            "Couldn't end the running bulk operations: {e}"
        ));
    }
}

/// Bind the DynamoDB listener, then the MCP one if `mcp` names its host and
/// port, before any other work: a port that's taken or can't be bound then
/// stops startup before a database is opened or an import runs. DynamoDB
/// goes first, so its port checks can't see Dynoxide's own MCP listener.
///
/// Until serving starts, a client that connects waits in the listen queue
/// rather than being refused. A launcher waits for the ready line anyway.
#[cfg(all(feature = "http-server", feature = "mcp-server"))]
async fn bind_listeners(
    host: &str,
    port: u16,
    mcp: Option<(&str, u16)>,
) -> Result<(tokio::net::TcpListener, Option<tokio::net::TcpListener>), Box<dyn std::error::Error>>
{
    let listener = dynoxide::server::bind(host, port).await?;
    let mcp_listener = match mcp {
        Some((mcp_host, mcp_port)) => Some(dynoxide::mcp::bind_http_to(mcp_host, mcp_port).await?),
        None => None,
    };
    Ok((listener, mcp_listener))
}

/// Refuse one fixed port for both the DynamoDB and the MCP listener.
///
/// Whatever the hosts, sharing a port goes wrong somewhere: on macOS an MCP
/// listener on `127.0.0.1` binds beside a DynamoDB one on `0.0.0.0` and takes
/// its loopback requests, and on Linux the second bind fails. Port 0 is never
/// refused, since the OS picks a different port for each.
#[cfg(all(feature = "http-server", feature = "mcp-server"))]
fn refuse_shared_port(port: u16, mcp_port: u16) -> Result<(), String> {
    if port != 0 && port == mcp_port {
        return Err(format!(
            "--port and --mcp-port are both {port}; give the MCP server a port of its own with --mcp-port"
        ));
    }
    Ok(())
}

/// Serve the DynamoDB listener and the MCP listener together, for
/// `serve --mcp` and `import --serve --mcp`, on listeners [`bind_listeners`]
/// bound. When the DynamoDB side stops, it tells the MCP side to stop too.
#[cfg(all(feature = "http-server", feature = "mcp-server"))]
async fn serve_dynamodb_and_mcp(
    dynamo_listener: tokio::net::TcpListener,
    mcp_listener: tokio::net::TcpListener,
    db: Database,
    options: dynoxide::ServerOptions,
    mcp_opts: dynoxide::mcp::HttpOptions,
    mcp_config: dynoxide::mcp::McpConfig,
    mcp_options: dynoxide::ServerOptions,
) -> Result<(), Box<dyn std::error::Error>> {
    let mcp_db = db.clone();
    let workers = db.clone();
    let mcp_shutdown = tokio_util::sync::CancellationToken::new();
    let mcp_shutdown_clone = mcp_shutdown.clone();
    // Biased, so the DynamoDB side is always polled first and its listening
    // and ready lines come before the MCP listening line.
    let (http_result, mcp_result) = tokio::join!(
        biased;
        async {
            let r = dynoxide::server::serve_with_options(dynamo_listener, db, options).await;
            // The DynamoDB server stopped: tell MCP to shut down too.
            mcp_shutdown_clone.cancel();
            r
        },
        dynoxide::mcp::serve_http_on(
            mcp_listener,
            mcp_db,
            mcp_opts,
            mcp_config,
            Some(mcp_shutdown),
            mcp_options,
        ),
    );
    stop_bulk_operations(&workers);
    http_result?;
    mcp_result?;
    Ok(())
}

/// Read stdin until it closes, on a thread of its own, and return a trigger
/// that fires then.
///
/// A plain thread rather than `tokio::io::stdin`: tokio reads stdin with a
/// blocking read it can't cancel, which can hold up runtime shutdown until
/// stdin closes, so a SIGTERM would hang while the pipe is still open. The
/// process doesn't wait for this thread when `main` returns.
#[cfg(feature = "http-server")]
fn watch_stdin_for_eof() -> tokio::sync::watch::Receiver<bool> {
    use std::io::{ErrorKind, Read};

    let (closed, trigger) = tokio::sync::watch::channel(false);
    std::thread::Builder::new()
        .name("stdin-watch".into())
        .spawn(move || {
            let mut stdin = std::io::stdin().lock();
            let mut discard = [0u8; 1024];
            loop {
                match stdin.read(&mut discard) {
                    Ok(0) => break,
                    Ok(_) => {}
                    Err(e) if e.kind() == ErrorKind::Interrupted => {}
                    // Any other error means nothing more will arrive.
                    Err(_) => break,
                }
            }
            let _ = closed.send(true);
        })
        .expect("failed to start the stdin watcher thread");
    trigger
}

/// Whether `--log` asks for quiet mode, for the lines this binary prints
/// itself.
#[cfg(any(feature = "http-server", feature = "mcp-server"))]
fn is_quiet(log: Option<LogMode>) -> bool {
    log == Some(LogMode::Quiet)
}

/// What `--log` asks of the servers. Every command that starts one maps the
/// flag here, so a new mode is added in one place.
#[cfg(any(feature = "http-server", feature = "mcp-server"))]
fn server_options(log: Option<LogMode>) -> dynoxide::ServerOptions {
    if is_quiet(log) {
        dynoxide::ServerOptions::quiet()
    } else {
        dynoxide::ServerOptions::default()
    }
}

/// What `--log` and `--cors-allow-origin` ask of the DynamoDB listener. Every
/// command that starts one builds its options here, so none can leave the
/// origins out.
#[cfg(feature = "http-server")]
fn dynamodb_server_options(
    log: Option<LogMode>,
    cors_allow_origin: &[String],
) -> Result<dynoxide::ServerOptions, String> {
    server_options(log).with_allowed_origins(cors_allow_origin)
}

/// Reject encryption key sources on non-encryption builds with a helpful error.
#[cfg(all(
    any(feature = "http-server", feature = "mcp-server"),
    not(feature = "encryption")
))]
fn reject_encryption_on_plain_build(
    key_file: Option<&PathBuf>,
) -> Result<(), Box<dyn std::error::Error>> {
    if key_file.is_some() {
        return Err(
            "--encryption-key-file requires dynoxide built with encryption support.\n\
             Install with: cargo install dynoxide-rs --no-default-features \
             --features encrypted-server"
                .into(),
        );
    }

    if std::env::var("DYNOXIDE_ENCRYPTION_KEY")
        .ok()
        .filter(|k| !k.is_empty())
        .is_some()
    {
        return Err("DYNOXIDE_ENCRYPTION_KEY is set but this binary was built \
             without encryption support.\n\
             Install with: cargo install dynoxide-rs --no-default-features \
             --features encrypted-server"
            .into());
    }
    Ok(())
}

/// Load a data model from a schema file, if provided. `quiet` suppresses the
/// line saying what was loaded.
#[cfg(feature = "mcp-server")]
fn load_data_model(
    path: Option<&PathBuf>,
    quiet: bool,
) -> Result<Option<dynoxide::schema::DataModel>, Box<dyn std::error::Error>> {
    match path {
        Some(p) => {
            let model = dynoxide::schema::onetable::parse_onetable_file(p)
                .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
            if !quiet {
                dynoxide::stderr_line(format_args!(
                    "Loaded data model: {} ({} entities)",
                    model.schema_format,
                    model.entities.len()
                ));
            }
            Ok(Some(model))
        }
        None => Ok(None),
    }
}

/// Open the database, selecting the right constructor based on path and encryption key.
///
/// With `read_only` a file is opened read-only, so the open writes nothing to
/// it: a file an earlier release wrote is read as it is where it can be, and
/// refused where an upgrade must change it first, as for a read-only file.
#[cfg(any(feature = "http-server", feature = "mcp-server"))]
fn open_database(
    db_path: &Option<String>,
    #[allow(unused_variables)] encryption_key: Option<&str>,
    read_only: bool,
) -> Result<Database, Box<dyn std::error::Error>> {
    let Some(path) = db_path else {
        return Ok(Database::memory()?);
    };
    let target = if read_only {
        read_only_uri(path)?
    } else {
        path.clone()
    };
    #[cfg(feature = "encryption")]
    if let Some(key) = encryption_key {
        check_db_not_plaintext(path)?;
        return Database::new_encrypted(&target, key)
            .map_err(|e| wrap_encrypted_open_error(e, path));
    }
    Ok(Database::new(&target)?)
}

/// The SQLite URI that opens the database at `path` read-only. A `path` that
/// is a `file:` URI already gains `mode=ro`; any other must name a file that
/// is there, since a read-only open can't create one.
#[cfg(any(feature = "http-server", feature = "mcp-server"))]
fn read_only_uri(path: &str) -> Result<String, Box<dyn std::error::Error>> {
    if path.starts_with("file:") {
        let (uri, fragment) = path.split_at(path.find('#').unwrap_or(path.len()));
        let joiner = if uri.contains('?') { '&' } else { '?' };
        return Ok(format!("{uri}{joiner}mode=ro{fragment}"));
    }
    if !std::path::Path::new(path).is_file() {
        return Err(format!(
            "--read-only opens an existing database file, and there is none at {path}. \
             Leave out --read-only to create one."
        )
        .into());
    }
    Ok(file_uri(path, cfg!(windows))?)
}

/// The read-only `file:` URI for the file at `path`, a Windows path when
/// `windows` is set.
#[cfg(any(feature = "http-server", feature = "mcp-server"))]
fn file_uri(path: &str, windows: bool) -> Result<String, String> {
    let given = path;
    let mut path = path;
    if windows {
        // A verbatim path to a drive names the file the rest of it names.
        if let Some(rest) = path.strip_prefix(r"\\?\")
            && rest.as_bytes().get(1) == Some(&b':')
        {
            path = rest;
        }
        // SQLite's URIs have no documented form for a network share or a
        // device: an authority other than `localhost` is an error, and an
        // absolute path begins with a drive.
        if path.starts_with(r"\\") || path.starts_with("//") {
            return Err(format!(
                "--read-only can't open a network or device path such as {given}. \
                 Give the file's path on a drive letter, mapping the share to one if \
                 need be, or leave out --read-only."
            ));
        }
    }
    // `%`, `?` and `#` mean something in a URI, so they are escaped, and a
    // Windows path's backslashes become the slashes a URI separates with.
    let mut escaped = String::with_capacity(path.len());
    for c in path.chars() {
        match c {
            '%' => escaped.push_str("%25"),
            '?' => escaped.push_str("%3F"),
            '#' => escaped.push_str("%23"),
            '\\' if windows => escaped.push('/'),
            c => escaped.push(c),
        }
    }
    // A path starting with `/` takes an empty authority, so one starting `//`
    // isn't read as naming a host. A Windows path starting with a drive
    // letter takes it too, then the `/` before the drive SQLite expects.
    let drive = windows && {
        let bytes = escaped.as_bytes();
        bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':'
    };
    let authority = if escaped.starts_with('/') {
        "//"
    } else if drive {
        "///"
    } else {
        ""
    };
    Ok(format!("file:{authority}{escaped}?mode=ro"))
}

/// Check if an existing database file is unencrypted before attempting
/// encrypted open. New databases (file does not exist) proceed normally.
#[cfg(feature = "encryption")]
fn check_db_not_plaintext(path: &str) -> Result<(), Box<dyn std::error::Error>> {
    let Ok(mut file) = std::fs::File::open(path) else {
        return Ok(()); // file doesn't exist yet -- new DB, proceed
    };
    let mut header = [0u8; 16];
    if std::io::Read::read_exact(&mut file, &mut header).is_ok() && &header == b"SQLite format 3\0"
    {
        return Err(format!(
            "{path} is an unencrypted database. Encryption cannot be \
             added to an existing database in place. To start fresh \
             with encryption, use a new file path."
        )
        .into());
    }
    Ok(()) // file exists but doesn't have plaintext SQLite header -- may be encrypted
}

/// Wrap errors from Database::new_encrypted() with CLI-friendly messages.
#[cfg(feature = "encryption")]
fn wrap_encrypted_open_error(
    err: dynoxide::DynoxideError,
    path: &str,
) -> Box<dyn std::error::Error> {
    let msg = err.to_string();
    if msg.contains("not a database") || msg.contains("NotADatabase") {
        format!(
            "failed to open encrypted database at {path} -- \
             check that your encryption key is correct.\n\
             If this is a new database, ensure the path is writable."
        )
        .into()
    } else {
        Box::new(err)
    }
}

// ---------------------------------------------------------------------------
// Healthcheck subcommand (http-server feature)
// ---------------------------------------------------------------------------

/// Entry point for the `healthcheck` subcommand.
///
/// Runs `do_healthcheck`, prints any error to stderr, and exits with the
/// status code that the Docker `HEALTHCHECK` directive contracts on:
/// 0 on success, non-zero on any failure. Never returns.
#[cfg(feature = "http-server")]
fn run_healthcheck(args: HealthcheckArgs) -> ! {
    match do_healthcheck(args) {
        Ok(()) => std::process::exit(0),
        Err(e) => {
            dynoxide::stderr_line(format_args!("healthcheck: {e}"));
            std::process::exit(1);
        }
    }
}

/// Probe an HTTP endpoint for a 200 response.
///
/// Implementation is std-only (no tokio, no reqwest) so the binary's
/// healthcheck path stays light and the scratch container has nothing extra
/// to load. The single `--timeout` argument is a total wall-clock deadline,
/// not a per-operation timeout: each of resolve, connect, write, and read
/// shares the same budget so the worst case is one timeout, not three.
#[cfg(feature = "http-server")]
fn do_healthcheck(args: HealthcheckArgs) -> Result<(), String> {
    use std::io::{Read, Write};
    use std::net::{TcpStream, ToSocketAddrs};
    use std::time::{Duration, Instant};

    // Wildcard hosts cannot be probed; rewrite to loopback. This makes the
    // env-var path safe when an operator copies their `serve --host 0.0.0.0`
    // value into `DYNOXIDE_HEALTHCHECK_HOST`.
    let probe_host = match args.host.as_str() {
        "0.0.0.0" => {
            dynoxide::stderr_line(format_args!(
                "healthcheck: rewriting wildcard host 0.0.0.0 to 127.0.0.1 for probe"
            ));
            "127.0.0.1".to_string()
        }
        "::" | "[::]" => {
            dynoxide::stderr_line(format_args!(
                "healthcheck: rewriting wildcard host {} to ::1 for probe",
                args.host
            ));
            "::1".to_string()
        }
        h => h.to_string(),
    };

    let total = Duration::from_secs(args.timeout);
    let started = Instant::now();
    let remaining = || total.saturating_sub(started.elapsed());

    // IPv6 literal addresses must be bracketed for the SocketAddr parser.
    let addr_str = if probe_host.contains(':') && !probe_host.starts_with('[') {
        format!("[{probe_host}]:{}", args.port)
    } else {
        format!("{probe_host}:{}", args.port)
    };
    let sock_addr = addr_str
        .to_socket_addrs()
        .map_err(|e| format!("resolve {addr_str}: {e}"))?
        .next()
        .ok_or_else(|| format!("no addresses for {addr_str}"))?;

    let connect_budget = remaining();
    if connect_budget.is_zero() {
        return Err("timeout exceeded before connect".into());
    }
    let mut stream = TcpStream::connect_timeout(&sock_addr, connect_budget)
        .map_err(|e| format!("connect {sock_addr}: {e}"))?;

    let write_budget = remaining();
    if write_budget.is_zero() {
        return Err("timeout exceeded before write".into());
    }
    stream
        .set_write_timeout(Some(write_budget))
        .map_err(|e| format!("set_write_timeout: {e}"))?;

    let request = format!(
        "GET / HTTP/1.1\r\nHost: {host}:{port}\r\nConnection: close\r\n\r\n",
        host = probe_host,
        port = args.port,
    );
    stream
        .write_all(request.as_bytes())
        .map_err(|e| format!("write request: {e}"))?;

    let read_budget = remaining();
    if read_budget.is_zero() {
        return Err("timeout exceeded before read".into());
    }
    stream
        .set_read_timeout(Some(read_budget))
        .map_err(|e| format!("set_read_timeout: {e}"))?;

    // Read until first \r\n. TcpStream::read may return only a partial status
    // line on a single call (especially over loopback under load), so loop
    // until the terminator appears or the cap is reached. 512 bytes is more
    // than any well-formed status line and guards against a malformed peer.
    let mut buf = Vec::with_capacity(64);
    let mut byte = [0u8; 1];
    loop {
        if buf.len() >= 512 {
            return Err("status line exceeded 512 bytes".into());
        }
        let n = stream
            .read(&mut byte)
            .map_err(|e| format!("read status: {e}"))?;
        if n == 0 {
            return Err("connection closed before status line".into());
        }
        buf.push(byte[0]);
        if buf.ends_with(b"\r\n") {
            break;
        }
    }
    let status_line = std::str::from_utf8(&buf)
        .map_err(|e| format!("status line not utf-8: {e}"))?
        .trim_end_matches("\r\n");

    if status_line.starts_with("HTTP/1.1 200") || status_line.starts_with("HTTP/1.0 200") {
        Ok(())
    } else {
        Err(format!("unexpected status: {status_line}"))
    }
}

// ---------------------------------------------------------------------------
// MCP subcommand (mcp-server feature)
// ---------------------------------------------------------------------------

/// Resolve the auth mode and build HTTP transport options for an MCP HTTP
/// server. Emits the one-time first-run token guidance or the auth-disabled
/// warning to stderr. Startup guards (off-loopback requires a token, --no-auth
/// is loopback-only) surface as errors from `resolve_auth`.
#[cfg(feature = "mcp-server")]
fn resolve_mcp_http_options(
    host: &str,
    port: u16,
    cli_token: Option<String>,
    no_auth: bool,
    extra_allowed_hosts: Vec<String>,
) -> Result<dynoxide::mcp::HttpOptions, Box<dyn std::error::Error>> {
    use dynoxide::mcp::{self, AuthMode};

    let resolved = mcp::resolve_auth(mcp::is_loopback_host(host), cli_token, no_auth, None)?;

    match &resolved.mode {
        AuthMode::Disabled => {
            dynoxide::stderr_line(format_args!(
                "WARNING: MCP auth disabled (--no-auth, loopback only). \
                 Any local process on this machine can call this server."
            ));
        }
        AuthMode::Enabled(token) if resolved.first_run => {
            if let Some(path) = &resolved.token_path {
                let authority = if host.contains(':') && !host.starts_with('[') {
                    format!("[{host}]:{port}")
                } else {
                    format!("{host}:{port}")
                };
                let url = format!("http://{authority}/mcp");
                dynoxide::stderr_line(format_args!(
                    "{}",
                    mcp::first_run_message(&url, token, path)
                ));
            }
        }
        AuthMode::Enabled(_) => {}
    }

    Ok(mcp::HttpOptions {
        host: host.to_string(),
        port,
        auth: resolved.mode,
        extra_allowed_hosts,
    })
}

/// Why `dynoxide mcp` turns down a launcher flag. The flags belong to the
/// DynamoDB HTTP server, which `dynoxide mcp` doesn't start.
#[cfg(feature = "mcp-server")]
fn refuse_launcher_flag_on_mcp(flag: &str, http: bool) -> String {
    if http {
        format!(
            "`dynoxide mcp --http` does not take {flag}: it applies to the DynamoDB \
             HTTP server. Use `dynoxide serve --mcp {flag}` to run both."
        )
    } else {
        format!(
            "`dynoxide mcp` does not take {flag}: in stdio mode, stdin and stdout \
             carry the MCP protocol, and the server already exits when stdin closes. \
             Use `dynoxide serve {flag}` for the DynamoDB HTTP server."
        )
    }
}

#[cfg(feature = "mcp-server")]
async fn run_mcp(args: McpArgs) -> Result<(), Box<dyn std::error::Error>> {
    for (given, flag) in [
        (args.ready_json, "--ready-json"),
        (args.exit_with_parent, "--exit-with-parent"),
    ] {
        if given {
            return Err(refuse_launcher_flag_on_mcp(flag, args.http).into());
        }
    }

    #[cfg(not(feature = "encryption"))]
    reject_encryption_on_plain_build(args.encryption_key_file.as_ref())?;

    #[cfg(feature = "encryption")]
    let encryption_key =
        resolve_encryption_key(args.encryption_key_file.as_ref(), |k| std::env::var(k))?;

    #[cfg(feature = "encryption")]
    if encryption_key.is_some() && args.db_path.is_none() {
        return Err("encryption key provided but no --db-path specified.\n\
             Encryption requires a persistent database file."
            .into());
    }

    // Before the database is opened, as `serve` does, so a port that can't be
    // bound leaves no new database file behind.
    let listener = if args.http {
        Some(dynoxide::mcp::bind_http_to(&args.host, args.port).await?)
    } else {
        None
    };

    let db = open_database(
        &args.db_path,
        {
            #[cfg(feature = "encryption")]
            {
                encryption_key.as_deref().map(|s| s.as_str())
            }
            #[cfg(not(feature = "encryption"))]
            {
                None::<&str>
            }
        },
        args.read_only,
    )?;

    let db = db.with_strict_timing(args.strict_timing);
    let db = with_s3_root(db, args.s3_root.as_deref())?;

    let data_model = load_data_model(args.data_model.as_ref(), is_quiet(args.log))?;

    let mcp_config = dynoxide::mcp::McpConfig {
        read_only: args.read_only,
        max_items: args.max_items,
        max_size_bytes: args.max_size_bytes,
        data_model,
        data_model_summary_limit: args.data_model_summary_limit,
        import: None,
    };

    let workers = db.clone();
    let served = if let Some(listener) = listener {
        let opts = resolve_mcp_http_options(
            &args.host,
            args.port,
            args.token.clone(),
            args.no_auth,
            args.allowed_host.clone(),
        )?;
        dynoxide::mcp::serve_http_on(
            listener,
            db,
            opts,
            mcp_config,
            None,
            server_options(args.log),
        )
        .await
    } else {
        dynoxide::mcp::serve_stdio(db, mcp_config).await
    };
    stop_bulk_operations(&workers);
    served
}

// ---------------------------------------------------------------------------
// Import subcommand (import feature)
// ---------------------------------------------------------------------------

#[cfg(feature = "import")]
/// Exit code for a run that finished but left an original value in the output.
/// Distinct from 1 so a pipeline can tell it from an import that failed.
const EXIT_EXPOSURE: i32 = 3;

/// Print the summary, then stop the pipeline if the run reported that real
/// data reached the output. An anonymising import that says so and then exits
/// 0 is a run whose failure looks exactly like its success.
#[cfg(feature = "import")]
fn finish_import(summary: &dynoxide::import::ImportSummary, accept_exposure: bool) {
    print_import_summary(summary);
    if summary.exposures.is_empty() || accept_exposure {
        return;
    }
    dynoxide::stderr_line(format_args!(""));
    dynoxide::stderr_line(format_args!(
        "{} of the warnings above say an original value reached the output:",
        summary.exposures.len()
    ));
    for exposure in &summary.exposures {
        dynoxide::stderr_line(format_args!("  - {exposure}"));
    }
    dynoxide::stderr_line(format_args!(""));
    dynoxide::stderr_line(format_args!(
        "Exiting {EXIT_EXPOSURE}. Fix the rules, or pass --accept-exposure if this is expected."
    ));
    std::process::exit(EXIT_EXPOSURE);
}

/// The view of the summary an MCP agent gets. The summary itself is printed
/// to stderr, which an MCP client keeps from the agent, so this is what tells
/// the agent whether the data was anonymised cleanly.
#[cfg(all(feature = "import", feature = "mcp-server"))]
fn import_report(
    summary: &dynoxide::import::ImportSummary,
    accept_exposure: bool,
) -> dynoxide::mcp::ImportReport {
    use dynoxide::import::Concern;
    use dynoxide::mcp::{ImportConcern, ImportNotice, ImportReport};

    ImportReport {
        tables: summary.tables.len(),
        items: summary.total_items,
        skipped: summary.total_skipped,
        refused: summary.total_refused,
        notices: summary
            .notices
            .iter()
            .map(|n| ImportNotice {
                concern: match n.concern {
                    Concern::Exposure => ImportConcern::Exposure,
                    Concern::Caution => ImportConcern::Caution,
                },
                message: n.message.clone(),
            })
            .collect(),
        exposures_accepted: accept_exposure && !summary.exposures.is_empty(),
    }
}

#[cfg(feature = "import")]
fn print_import_summary(summary: &dynoxide::import::ImportSummary) {
    dynoxide::stderr_line(format_args!(""));
    dynoxide::stderr_line(format_args!("Import complete:"));
    dynoxide::stderr_line(format_args!("  Tables: {}", summary.tables.len()));
    dynoxide::stderr_line(format_args!("  Items:  {}", summary.total_items));
    if summary.total_skipped > 0 {
        dynoxide::stderr_line(format_args!("  Skipped: {}", summary.total_skipped));
    }
    if summary.total_refused > 0 {
        dynoxide::stderr_line(format_args!(
            "  Refused: {} (left out under --continue-on-error; each is named below)",
            summary.total_refused
        ));
    }
    if let Some(ref path) = summary.output_path {
        dynoxide::stderr_line(format_args!("  Output: {}", path.display()));
    }

    if !summary.warnings.is_empty() {
        dynoxide::stderr_line(format_args!(""));
        dynoxide::stderr_line(format_args!("Warnings:"));
        for w in &summary.warnings {
            dynoxide::stderr_line(format_args!("  - {w}"));
        }
    }
}

/// Build an ImportCommand from CLI args.
#[cfg(feature = "import")]
fn build_import_command(args: &ImportArgs) -> dynoxide::import::ImportCommand {
    dynoxide::import::ImportCommand {
        source: args.source.clone(),
        output: args.output.clone(),
        schema: args.schema.clone(),
        rules: args.rules.clone(),
        data_model: args.data_model.clone(),
        tables: args.tables.clone(),
        compress: args.compress,
        force: args.force,
        continue_on_error: args.continue_on_error,
    }
}

/// Import subcommand: async version (when http-server or mcp-server is available).
/// Supports --serve and --mcp for import-then-serve workflows.
#[cfg(all(
    feature = "import",
    any(feature = "http-server", feature = "mcp-server")
))]
async fn run_import(args: ImportArgs) -> Result<(), Box<dyn std::error::Error>> {
    // Before the import, which can take a while, since the arguments alone
    // show the servers can't start.
    #[cfg(all(feature = "http-server", feature = "mcp-server"))]
    if args.serve && args.mcp {
        refuse_shared_port(args.port, args.mcp_port)?;
    }

    #[cfg(feature = "http-server")]
    let wants_serve = args.serve;
    #[cfg(not(feature = "http-server"))]
    let wants_serve = false;

    #[cfg(feature = "mcp-server")]
    let wants_mcp = args.mcp;
    #[cfg(not(feature = "mcp-server"))]
    let wants_mcp = false;

    let quiet = is_quiet(args.log);

    if wants_serve || wants_mcp {
        // Bound before the import, which can take a while, so a taken port
        // stops the run before any of it.
        // The DynamoDB listener, and the MCP one with --mcp.
        #[cfg(all(feature = "http-server", feature = "mcp-server"))]
        let served = if wants_serve {
            Some(
                bind_listeners(
                    &args.host,
                    args.port,
                    wants_mcp.then_some((args.mcp_host.as_str(), args.mcp_port)),
                )
                .await?,
            )
        } else {
            None
        };
        #[cfg(all(feature = "http-server", not(feature = "mcp-server")))]
        let served = if wants_serve {
            Some((dynoxide::server::bind(&args.host, args.port).await?, ()))
        } else {
            None
        };

        // In-memory mode: import then serve
        let db = with_s3_root(Database::memory()?, args.s3_root.as_deref())?;
        let cmd = build_import_command(&args);
        let summary = dynoxide::import::run_into(&db, cmd)?;
        // The gate runs before any server is built. Serving is the one
        // outcome worse than writing a file, because the real values are
        // handed out on request rather than sitting in a file nobody opened.
        finish_import(&summary, args.accept_exposure);
        // After the import, so the imported tables are ready when the server
        // is.
        let db = db.with_strict_timing(args.strict_timing);
        // The import report always prints; this only separates it from the
        // server output that follows, which quiet mode suppresses.
        if !quiet {
            dynoxide::stderr_line(format_args!(""));
        }

        // Both --serve and --mcp: run HTTP + MCP concurrently
        #[cfg(all(feature = "http-server", feature = "mcp-server"))]
        if let Some((listener, Some(mcp_listener))) = served {
            let mcp_data_model = load_data_model(
                args.mcp_data_model.as_ref().or(args.data_model.as_ref()),
                quiet,
            )?;
            let mcp_config = dynoxide::mcp::McpConfig {
                read_only: args.mcp_read_only,
                data_model: mcp_data_model,
                import: Some(import_report(&summary, args.accept_exposure)),
                ..Default::default()
            };
            let opts = resolve_mcp_http_options(
                &args.mcp_host,
                args.mcp_port,
                args.mcp_token.clone(),
                args.mcp_no_auth,
                args.mcp_allowed_host.clone(),
            )?;
            if !quiet {
                dynoxide::stderr_line(format_args!(
                    "Starting DynamoDB HTTP server on {}:{} + MCP server on {}:{}",
                    args.host, args.port, args.mcp_host, args.mcp_port
                ));
            }

            return serve_dynamodb_and_mcp(
                listener,
                mcp_listener,
                db,
                dynamodb_server_options(args.log, &args.cors_allow_origin)?,
                opts,
                mcp_config,
                server_options(args.log),
            )
            .await;
        }

        #[cfg(feature = "http-server")]
        if let Some((listener, _)) = served {
            let options = dynamodb_server_options(args.log, &args.cors_allow_origin)?;
            let workers = db.clone();
            let result = dynoxide::server::serve_with_options(listener, db, options).await;
            stop_bulk_operations(&workers);
            result?;
            return Ok(());
        }

        #[cfg(feature = "mcp-server")]
        if wants_mcp {
            let mcp_data_model = load_data_model(
                args.mcp_data_model.as_ref().or(args.data_model.as_ref()),
                quiet,
            )?;
            let mcp_config = dynoxide::mcp::McpConfig {
                read_only: args.mcp_read_only,
                data_model: mcp_data_model,
                import: Some(import_report(&summary, args.accept_exposure)),
                ..Default::default()
            };
            let workers = db.clone();
            let result = dynoxide::mcp::serve_stdio(db, mcp_config).await;
            stop_bulk_operations(&workers);
            result?;
            return Ok(());
        }
    } else if args.output.is_some() {
        // File mode (current behavior)
        let cmd = build_import_command(&args);
        let summary = dynoxide::import::run(cmd)?;
        finish_import(&summary, args.accept_exposure);
    } else {
        return Err("Either --output or --serve/--mcp is required.\n\
             Use --output <path> to write a database file, or\n\
             --serve to start an HTTP server with the imported data."
            .into());
    }

    Ok(())
}

/// Import subcommand: sync version (import feature only, no server features).
#[cfg(all(
    feature = "import",
    not(feature = "http-server"),
    not(feature = "mcp-server")
))]
fn run_import(args: ImportArgs) -> Result<(), Box<dyn std::error::Error>> {
    if args.output.is_none() {
        return Err(
            "--output is required. (Build with http-server or mcp-server feature \
             for --serve/--mcp support.)"
                .into(),
        );
    }

    let cmd = build_import_command(&args);
    let summary = dynoxide::import::run(cmd)?;
    finish_import(&summary, args.accept_exposure);
    Ok(())
}

// ---------------------------------------------------------------------------
// Encryption key resolution (encryption builds only)
// ---------------------------------------------------------------------------

#[cfg(feature = "encryption")]
fn resolve_encryption_key(
    key_file: Option<&PathBuf>,
    env_fn: impl Fn(&str) -> Result<String, std::env::VarError>,
) -> Result<Option<Zeroizing<String>>, Box<dyn std::error::Error>> {
    let from_file = match key_file {
        Some(path) => Some(read_key_file(path)?),
        None => None,
    };

    let from_env = env_fn("DYNOXIDE_ENCRYPTION_KEY")
        .ok()
        .filter(|k| !k.is_empty())
        .map(Zeroizing::new);

    match (from_file, from_env) {
        (Some(_), Some(_)) => Err(format!(
            "both --encryption-key-file ({}) and DYNOXIDE_ENCRYPTION_KEY are set. \
             Provide only one key source.",
            key_file.unwrap().display()
        )
        .into()),
        (Some(key), None) | (None, Some(key)) => {
            validate_key(&key)?;
            Ok(Some(key))
        }
        (None, None) => Ok(None),
    }
}

#[cfg(feature = "encryption")]
fn read_key_file(path: &std::path::Path) -> Result<Zeroizing<String>, Box<dyn std::error::Error>> {
    let metadata = std::fs::metadata(path)
        .map_err(|e| format!("cannot read key file {}: {e}", path.display()))?;

    if !metadata.is_file() {
        return Err(format!("key file {} is not a regular file", path.display()).into());
    }

    if metadata.len() > 1024 {
        return Err(format!(
            "key file {} is {} bytes (max 1024). \
             A valid key file contains only a 64-character hex string.",
            path.display(),
            metadata.len()
        )
        .into());
    }

    // Warn on open permissions (Unix). Uses metadata from the path;
    // acceptable for a warning (not a security gate).
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = metadata.permissions().mode();
        if mode & 0o077 != 0 {
            dynoxide::stderr_line(format_args!(
                "warning: key file {} has open permissions (mode {:04o}), \
                 consider chmod 600",
                path.display(),
                mode & 0o777,
            ));
        }
    }

    // Read into Zeroizing<Vec<u8>> to ensure buffer is zeroized on drop
    let raw_bytes = Zeroizing::new(
        std::fs::read(path).map_err(|e| format!("cannot read key file {}: {e}", path.display()))?,
    );

    let raw_str = std::str::from_utf8(&raw_bytes)
        .map_err(|_| format!("key file {} is not valid UTF-8", path.display()))?;

    Ok(Zeroizing::new(raw_str.trim().to_string()))
    // raw_bytes (Zeroizing<Vec<u8>>) is zeroized when dropped here
}

#[cfg(feature = "encryption")]
fn validate_key(key: &str) -> Result<(), Box<dyn std::error::Error>> {
    if key.is_empty() {
        return Err("encryption key is empty".into());
    }

    // Detect common mistake: PEM file
    if key.starts_with("-----BEGIN") {
        return Err("key file appears to contain a PEM certificate/key. \
             Dynoxide requires a raw 64-character hex string. \
             Generate one with: openssl rand -hex 32"
            .into());
    }

    if key.len() != 64 {
        return Err(format!(
            "encryption key must be exactly 64 hex characters (got {}). \
             Generate a key with: openssl rand -hex 32",
            key.len()
        )
        .into());
    }

    if !key.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err("encryption key contains non-hex characters. \
             Only 0-9 and a-f are allowed."
            .into());
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    #[cfg(feature = "encryption")]
    use super::*;

    /// A Windows path takes the form SQLite's URI documentation gives for
    /// one, `file:///C:/...`, with forward slashes.
    #[cfg(any(feature = "http-server", feature = "mcp-server"))]
    #[test]
    fn a_read_only_uri_names_a_windows_file_as_sqlite_documents() {
        let uri = |path, windows| super::file_uri(path, windows).unwrap();
        assert_eq!(
            uri(r"C:\Users\a b\data 100%.db", true),
            "file:///C:/Users/a b/data 100%25.db?mode=ro"
        );
        assert_eq!(uri(r"dir\data#1.db", true), "file:dir/data%231.db?mode=ro");
        assert_eq!(uri("/tmp/a?b.db", false), "file:///tmp/a%3Fb.db?mode=ro");
        assert_eq!(uri(r"C:\x.db", false), r"file:C:\x.db?mode=ro");
        // A verbatim path names the same file as the path after its prefix.
        assert_eq!(
            uri(r"\\?\C:\Users\a\data.db", true),
            "file:///C:/Users/a/data.db?mode=ro"
        );
        // On Unix a path starting `//` is an ordinary absolute path.
        assert_eq!(
            uri("//srv/share/data.db", false),
            "file:////srv/share/data.db?mode=ro"
        );
    }

    /// SQLite's URI documentation gives no form for a network path: an
    /// authority other than `localhost` is an error, and an absolute path
    /// begins with a drive. So a UNC path, plain or verbatim, and a device
    /// path are refused under `--read-only` in words that say what to do.
    #[cfg(any(feature = "http-server", feature = "mcp-server"))]
    #[test]
    fn a_read_only_uri_refuses_a_windows_network_path() {
        for path in [
            r"\\server\share\data.db",
            "//server/share/data.db",
            r"\\?\UNC\server\share\data.db",
            r"\\.\C:\data.db",
        ] {
            let refused = super::file_uri(path, true).expect_err(path);
            assert!(
                refused.contains("network or device path") && refused.contains(path),
                "{refused}"
            );
        }
    }

    /// clap checks the command's definition only when it's built in a debug
    /// build, and refuses one that names a flag this build doesn't have. Every
    /// feature build runs this, so each finds that out here rather than on
    /// someone's first `import`.
    #[test]
    fn the_command_line_is_valid_in_this_build() {
        use clap::CommandFactory;
        super::Cli::command().debug_assert();
    }

    /// The server's own wording for a taken port maps to 4; anything else,
    /// including a near miss or a taken `--mcp-port`, stays 1.
    #[cfg(any(feature = "http-server", feature = "mcp-server"))]
    #[test]
    fn only_the_taken_port_wording_exits_4() {
        use super::{EXIT_PORT_IN_USE, exit_status_for};
        for taken in [
            "port 8000 is already in use (detected listener on 127.0.0.1:8000)",
            "port 8000 is already in use (no listener answered, but Address in use). On Windows, a server stopped moments ago can hold the port until its connections close.",
        ] {
            assert_eq!(exit_status_for(taken), EXIT_PORT_IN_USE, "{taken}");
        }
        for other in [
            "failed to bind 127.0.0.1:8001: Address already in use (os error 48)",
            "Permission denied (os error 13)",
            "port abc is already in use (x)",
            "port  is already in use (x)",
            "error: port 8000 is already in use (x)",
            "the port 8000 is already in use",
            "",
            "--port and --mcp-port are both 8000; give the MCP server a port of its own with --mcp-port",
        ] {
            assert_eq!(exit_status_for(other), 1, "{other:?}");
        }
    }

    #[cfg(all(feature = "http-server", feature = "mcp-server"))]
    #[test]
    fn only_a_shared_fixed_port_is_refused() {
        use super::refuse_shared_port;
        for (port, mcp_port) in [(0, 0), (8000, 0), (0, 8000), (8000, 8001)] {
            assert!(
                refuse_shared_port(port, mcp_port).is_ok(),
                "{port} {mcp_port}"
            );
        }
        let err = refuse_shared_port(8000, 8000).unwrap_err();
        assert!(err.contains("--port and --mcp-port are both 8000"), "{err}");
    }

    mod cli_parse_tests {
        use super::super::*;

        #[test]
        fn top_level_args_are_rejected_alongside_a_subcommand() {
            for argv in [
                vec!["dynoxide", "--db-path", "data.db", "serve"],
                vec!["dynoxide", "--port", "8893", "serve"],
                vec!["dynoxide", "--host", "0.0.0.0", "serve"],
                vec!["dynoxide", "--encryption-key-file", "key.hex", "serve"],
                vec!["dynoxide", "--ready-json", "serve"],
                vec!["dynoxide", "--exit-with-parent", "serve"],
            ] {
                assert!(
                    Cli::try_parse_from(&argv).is_err(),
                    "expected parse error for {argv:?}, top-level args must not be \
                     silently dropped when a subcommand is given"
                );
            }
        }

        #[cfg(feature = "mcp-server")]
        #[test]
        fn top_level_args_are_rejected_alongside_mcp_subcommand() {
            assert!(Cli::try_parse_from(["dynoxide", "--db-path", "data.db", "mcp"]).is_err());
        }

        // A cap of 0 would refuse every query and scan an agent sent, as a Limit
        // of 0 it never asked for, so it is refused as the server starts.
        #[cfg(feature = "mcp-server")]
        #[test]
        fn mcp_max_items_must_be_at_least_one() {
            assert!(Cli::try_parse_from(["dynoxide", "mcp", "--max-items", "0"]).is_err());
            assert!(Cli::try_parse_from(["dynoxide", "mcp", "--max-items", "1"]).is_ok());
        }

        // Only a stdio MCP server keeps stdout for JSON-RPC alone, so only it
        // sends log output to stderr.
        #[cfg(all(feature = "mcp-server", feature = "import"))]
        #[test]
        fn only_a_stdio_mcp_server_logs_to_stderr() {
            let stdio = |argv: &[&str]| speaks_mcp_over_stdio(&Cli::try_parse_from(argv).unwrap());
            assert!(stdio(&["dynoxide", "mcp"]));
            assert!(!stdio(&["dynoxide", "mcp", "--http"]));
            assert!(stdio(&[
                "dynoxide", "import", "--source", "x", "--schema", "s", "--mcp"
            ]));
            #[cfg(feature = "http-server")]
            assert!(!stdio(&[
                "dynoxide", "import", "--source", "x", "--schema", "s", "--mcp", "--serve"
            ]));
            assert!(!stdio(&["dynoxide", "serve"]));
            assert!(!stdio(&["dynoxide"]));
        }

        #[test]
        fn bare_subcommand_still_parses() {
            assert!(Cli::try_parse_from(["dynoxide", "serve"]).is_ok());
        }

        #[test]
        fn top_level_args_still_parse_without_a_subcommand() {
            let cli = Cli::try_parse_from(["dynoxide", "--port", "8893", "--db-path", "data.db"])
                .unwrap();
            assert!(cli.command.is_none());
            assert_eq!(cli.port, Some(8893));
            assert_eq!(cli.db_path.as_deref(), Some("data.db"));
        }

        #[test]
        fn subcommand_level_args_still_parse() {
            let cli = Cli::try_parse_from(["dynoxide", "serve", "--port", "8893"]).unwrap();
            match cli.command {
                Some(Commands::Serve(args)) => assert_eq!(args.port, 8893),
                _ => panic!("expected serve subcommand"),
            }
        }

        #[test]
        fn help_describes_an_emulator_verified_against_aws() {
            use clap::CommandFactory;
            let help = Cli::command().render_help().to_string();
            assert!(
                help.contains("DynamoDB emulator, verified against AWS"),
                "--help should describe Dynoxide as an emulator verified against AWS:\n{help}"
            );
            assert!(
                !help.contains("drop-in"),
                "--help still calls Dynoxide a drop-in replacement:\n{help}"
            );
        }

        #[test]
        fn quiet_log_mode_parses_for_both_serve_forms() {
            let cli = Cli::try_parse_from(["dynoxide", "--log", "quiet"]).unwrap();
            assert_eq!(cli.log, Some(LogMode::Quiet));

            let cli = Cli::try_parse_from(["dynoxide", "serve", "--log", "quiet"]).unwrap();
            match cli.command {
                Some(Commands::Serve(args)) => assert_eq!(args.log, Some(LogMode::Quiet)),
                _ => panic!("expected serve subcommand"),
            }
        }

        #[test]
        fn unsupported_log_modes_are_rejected() {
            for argv in [
                vec!["dynoxide", "--quiet"],
                vec!["dynoxide", "serve", "--quiet"],
                vec!["dynoxide", "--log", "loud"],
                vec!["dynoxide", "serve", "--log", "loud"],
            ] {
                assert!(
                    Cli::try_parse_from(&argv).is_err(),
                    "expected parse error for {argv:?}"
                );
            }
        }

        #[cfg(feature = "mcp-server")]
        #[test]
        fn quiet_log_mode_parses_for_mcp() {
            let cli = Cli::try_parse_from(["dynoxide", "mcp", "--log", "quiet"]).unwrap();
            match cli.command {
                Some(Commands::Mcp(args)) => assert_eq!(args.log, Some(LogMode::Quiet)),
                _ => panic!("expected mcp subcommand"),
            }
            assert!(Cli::try_parse_from(["dynoxide", "mcp", "--log", "loud"]).is_err());
        }

        #[cfg(all(
            feature = "import",
            any(feature = "http-server", feature = "mcp-server")
        ))]
        #[test]
        fn quiet_log_mode_parses_for_import_in_serve_mode() {
            let base = ["dynoxide", "import", "--source", "s", "--schema", "f.json"];

            #[cfg(feature = "http-server")]
            {
                let argv = [&base[..], &["--serve", "--log", "quiet"]].concat();
                let cli = Cli::try_parse_from(argv).unwrap();
                match cli.command {
                    Some(Commands::Import(args)) => assert_eq!(args.log, Some(LogMode::Quiet)),
                    _ => panic!("expected import subcommand"),
                }
                let argv = [&base[..], &["--serve", "--log", "loud"]].concat();
                assert!(Cli::try_parse_from(argv).is_err());
            }

            #[cfg(feature = "mcp-server")]
            {
                let argv = [&base[..], &["--mcp", "--log", "quiet"]].concat();
                assert!(Cli::try_parse_from(argv).is_ok());
            }
        }

        /// The flag that makes an import serve its tables in this build:
        /// `--serve` when it has the HTTP server, `--mcp` when it has only MCP.
        #[cfg(all(feature = "import", feature = "http-server"))]
        const IMPORT_SERVER_FLAG: &str = "--serve";
        #[cfg(all(
            feature = "import",
            feature = "mcp-server",
            not(feature = "http-server")
        ))]
        const IMPORT_SERVER_FLAG: &str = "--mcp";

        #[test]
        fn strict_timing_parses_on_every_command_that_serves() {
            let cli = Cli::try_parse_from(["dynoxide", "--strict-timing"]).unwrap();
            assert!(cli.strict_timing);
            assert!(!Cli::try_parse_from(["dynoxide"]).unwrap().strict_timing);

            let cli = Cli::try_parse_from(["dynoxide", "serve", "--strict-timing"]).unwrap();
            match cli.command {
                Some(Commands::Serve(args)) => assert!(args.strict_timing),
                _ => panic!("expected serve subcommand"),
            }

            #[cfg(feature = "mcp-server")]
            {
                let cli = Cli::try_parse_from(["dynoxide", "mcp", "--strict-timing"]).unwrap();
                match cli.command {
                    Some(Commands::Mcp(args)) => assert!(args.strict_timing),
                    _ => panic!("expected mcp subcommand"),
                }
            }

            #[cfg(all(
                feature = "import",
                any(feature = "http-server", feature = "mcp-server")
            ))]
            {
                let argv = [
                    "dynoxide",
                    "import",
                    "--source",
                    "s",
                    "--schema",
                    "f.json",
                    IMPORT_SERVER_FLAG,
                    "--strict-timing",
                ];
                match Cli::try_parse_from(argv).unwrap().command {
                    Some(Commands::Import(args)) => assert!(args.strict_timing),
                    _ => panic!("expected import subcommand"),
                }
            }

            // The health check serves nothing, so it has no such flag.
            assert!(Cli::try_parse_from(["dynoxide", "healthcheck", "--strict-timing"]).is_err());
        }

        #[test]
        fn s3_root_parses_on_every_command_that_serves() {
            let folder = std::path::Path::new("/data/s3");
            let cli = Cli::try_parse_from(["dynoxide", "--s3-root", "/data/s3"]).unwrap();
            assert_eq!(cli.s3_root.as_deref(), Some(folder));

            let cli = Cli::try_parse_from(["dynoxide", "serve", "--s3-root", "/data/s3"]).unwrap();
            match cli.command {
                Some(Commands::Serve(args)) => assert_eq!(args.s3_root.as_deref(), Some(folder)),
                _ => panic!("expected serve subcommand"),
            }

            #[cfg(feature = "mcp-server")]
            {
                let cli =
                    Cli::try_parse_from(["dynoxide", "mcp", "--s3-root", "/data/s3"]).unwrap();
                match cli.command {
                    Some(Commands::Mcp(args)) => assert_eq!(args.s3_root.as_deref(), Some(folder)),
                    _ => panic!("expected mcp subcommand"),
                }
            }

            #[cfg(all(
                feature = "import",
                any(feature = "http-server", feature = "mcp-server")
            ))]
            {
                let argv = [
                    "dynoxide",
                    "import",
                    "--source",
                    "s",
                    "--schema",
                    "f.json",
                    IMPORT_SERVER_FLAG,
                    "--s3-root",
                    "/data/s3",
                ];
                match Cli::try_parse_from(argv).unwrap().command {
                    Some(Commands::Import(args)) => {
                        assert_eq!(args.s3_root.as_deref(), Some(folder))
                    }
                    _ => panic!("expected import subcommand"),
                }
            }

            // The health check serves nothing, so it has no such flag.
            assert!(Cli::try_parse_from(["dynoxide", "healthcheck", "--s3-root", "/x"]).is_err());
        }

        /// `--log` only changes what a started server prints, so on a file
        /// import it would be accepted and then ignored. Refuse it instead.
        #[cfg(all(
            feature = "import",
            any(feature = "http-server", feature = "mcp-server")
        ))]
        #[test]
        fn import_log_conflicts_with_output() {
            let argv = [
                "dynoxide", "import", "--source", "s", "--schema", "f.json", "--output", "out.db",
                "--log", "quiet",
            ];
            let err = match Cli::try_parse_from(argv) {
                Ok(_) => panic!("--log with --output should be a parse error"),
                Err(e) => e.to_string(),
            };
            assert!(
                err.contains("--output") && err.contains("--log"),
                "the error should name both flags: {err}"
            );
        }

        #[cfg(feature = "http-server")]
        #[test]
        fn cors_allow_origin_repeats_on_serve() {
            let cli = Cli::try_parse_from([
                "dynoxide",
                "serve",
                "--cors-allow-origin",
                "http://a.example",
                "--cors-allow-origin",
                "http://b.example:3000",
            ])
            .unwrap();
            match cli.command {
                Some(Commands::Serve(args)) => assert_eq!(
                    args.cors_allow_origin,
                    ["http://a.example", "http://b.example:3000"]
                ),
                _ => panic!("expected serve subcommand"),
            }

            let cli = Cli::try_parse_from(["dynoxide", "serve"]).unwrap();
            match cli.command {
                Some(Commands::Serve(args)) => assert!(args.cors_allow_origin.is_empty()),
                _ => panic!("expected serve subcommand"),
            }
        }

        /// The bare form copies its arguments into the ones `serve` takes by
        /// hand, so a flag can parse here and still never reach the server.
        /// This pins the parse; `tests/cors_allow_origin_flag.rs` starts the
        /// bare form and pins that the server acts on it.
        #[cfg(feature = "http-server")]
        #[test]
        fn cors_allow_origin_parses_without_a_subcommand() {
            let cli = Cli::try_parse_from([
                "dynoxide",
                "--cors-allow-origin",
                "http://a.example",
                "--cors-allow-origin",
                "*",
            ])
            .unwrap();
            assert!(cli.command.is_none());
            assert_eq!(cli.cors_allow_origin, ["http://a.example", "*"]);

            assert!(
                Cli::try_parse_from([
                    "dynoxide",
                    "--cors-allow-origin",
                    "http://a.example",
                    "serve"
                ])
                .is_err(),
                "a top-level value must not be dropped when a subcommand is given"
            );
        }

        #[cfg(all(feature = "http-server", feature = "import"))]
        #[test]
        fn cors_allow_origin_on_import_needs_serve() {
            let base = ["dynoxide", "import", "--source", "s", "--schema", "f.json"];

            let argv = [&base[..], &["--serve", "--cors-allow-origin", "*"]].concat();
            match Cli::try_parse_from(argv).unwrap().command {
                Some(Commands::Import(args)) => assert_eq!(args.cors_allow_origin, ["*"]),
                _ => panic!("expected import subcommand"),
            }

            let argv = [&base[..], &["--cors-allow-origin", "*"]].concat();
            let err = match Cli::try_parse_from(argv) {
                Ok(_) => panic!("--cors-allow-origin without --serve should be a parse error"),
                Err(e) => e.to_string(),
            };
            assert!(err.contains("--serve"), "{err}");
        }

        #[cfg(feature = "http-server")]
        #[test]
        fn a_cors_allow_origin_value_that_is_not_an_origin_is_refused_by_name() {
            for value in ["dev.example", "http://dev.example/app", "null", ""] {
                for argv in [
                    vec!["dynoxide", "serve", "--cors-allow-origin", value],
                    vec!["dynoxide", "--cors-allow-origin", value],
                ] {
                    let err = match Cli::try_parse_from(&argv) {
                        Ok(_) => panic!("expected a parse error for {argv:?}"),
                        Err(e) => e.to_string(),
                    };
                    assert!(
                        err.contains(&format!("'{value}'")) && err.contains("--cors-allow-origin"),
                        "the error for {argv:?} should name the value and the flag: {err}"
                    );
                }
            }
        }

        /// `mcp` never starts the DynamoDB listener, so the flag would be
        /// accepted and then do nothing.
        #[cfg(feature = "mcp-server")]
        #[test]
        fn mcp_does_not_take_cors_allow_origin() {
            assert!(Cli::try_parse_from(["dynoxide", "mcp", "--http"]).is_ok());
            assert!(
                Cli::try_parse_from(["dynoxide", "mcp", "--http", "--cors-allow-origin", "*"])
                    .is_err()
            );
        }

        #[cfg(feature = "http-server")]
        #[test]
        fn help_lists_cors_allow_origin_on_every_command_that_starts_the_listener() {
            use clap::CommandFactory;

            let mut root = Cli::command();
            let mut commands = vec!["serve"];
            if cfg!(feature = "import") {
                commands.push("import");
            }
            for name in commands {
                let help = root
                    .find_subcommand_mut(name)
                    .unwrap_or_else(|| panic!("no {name} subcommand"))
                    .render_help()
                    .to_string();
                assert!(
                    help.contains("--cors-allow-origin <ORIGIN>"),
                    "{name}:\n{help}"
                );
            }
            let help = root.render_help().to_string();
            assert!(help.contains("--cors-allow-origin <ORIGIN>"), "{help}");

            #[cfg(feature = "mcp-server")]
            {
                let help = root
                    .find_subcommand_mut("mcp")
                    .unwrap()
                    .render_help()
                    .to_string();
                assert!(!help.contains("--cors-allow-origin"), "{help}");
            }
        }

        /// Environment variables whose value is safe to show in `--help`.
        /// Every other env-backed flag must hide its value, because clap
        /// prints the current value next to the flag by default.
        const ENV_VALUES_SHOWN_IN_HELP: &[&str] = &[
            "DYNOXIDE_HEALTHCHECK_HOST",
            "DYNOXIDE_HEALTHCHECK_PORT",
            "DYNOXIDE_STRICT_TIMING",
        ];

        fn env_backed_args(cmd: &clap::Command, path: &str, out: &mut Vec<(String, String, bool)>) {
            for arg in cmd.get_arguments() {
                if let Some(env) = arg.get_env() {
                    out.push((
                        format!("{path} --{}", arg.get_id()),
                        env.to_string_lossy().into_owned(),
                        arg.is_hide_env_values_set(),
                    ));
                }
            }
            for sub in cmd.get_subcommands() {
                env_backed_args(sub, &format!("{path} {}", sub.get_name()), out);
            }
        }

        #[test]
        fn every_env_backed_flag_hides_its_value_unless_allowed() {
            use clap::CommandFactory;

            let mut args = Vec::new();
            env_backed_args(&Cli::command(), "dynoxide", &mut args);
            // Only the HTTP server and the MCP server have env-backed flags. In
            // those builds an empty list means the walk found nothing.
            if cfg!(any(feature = "http-server", feature = "mcp-server")) {
                assert!(!args.is_empty(), "expected env-backed flags to check");
            }
            for (flag, env, hidden) in &args {
                assert!(
                    *hidden || ENV_VALUES_SHOWN_IN_HELP.contains(&env.as_str()),
                    "{flag} reads {env} but `--help` would print its value; add \
                     `hide_env_values = true`, or list {env} as safe to show"
                );
            }
        }
    }

    #[cfg(feature = "encryption")]
    mod validate_key_tests {
        use super::*;

        #[test]
        fn valid_key() {
            let key = "a".repeat(64);
            assert!(validate_key(&key).is_ok());
        }

        #[test]
        fn valid_key_mixed_case() {
            let key = "aAbBcCdDeEfF0123456789aAbBcCdDeEfF0123456789aAbBcCdDeEfF01234567";
            assert!(validate_key(key).is_ok());
        }

        #[test]
        fn empty_key() {
            let err = validate_key("").unwrap_err();
            assert!(err.to_string().contains("empty"));
        }

        #[test]
        fn pem_key() {
            let err = validate_key("-----BEGIN PRIVATE KEY-----\nfoo").unwrap_err();
            assert!(err.to_string().contains("PEM"));
        }

        #[test]
        fn wrong_length_short() {
            let key = "abcdef1234567890";
            let err = validate_key(key).unwrap_err();
            let msg = err.to_string();
            assert!(msg.contains("64 hex characters"));
            assert!(msg.contains("(got 16)"));
        }

        #[test]
        fn wrong_length_long() {
            let key = "a".repeat(128);
            let err = validate_key(&key).unwrap_err();
            assert!(err.to_string().contains("(got 128)"));
        }

        #[test]
        fn non_hex_characters() {
            let key = "g".repeat(64);
            let err = validate_key(&key).unwrap_err();
            assert!(err.to_string().contains("non-hex"));
        }
    }

    #[cfg(feature = "encryption")]
    mod read_key_file_tests {
        use super::*;
        use std::io::Write;

        #[test]
        fn valid_key_file() {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("key.hex");
            std::fs::write(&path, "a".repeat(64)).unwrap();
            let key = read_key_file(&path).unwrap();
            assert_eq!(key.len(), 64);
        }

        #[test]
        fn key_file_with_trailing_newline() {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("key.hex");
            let mut f = std::fs::File::create(&path).unwrap();
            writeln!(f, "{}", "b".repeat(64)).unwrap();
            let key = read_key_file(&path).unwrap();
            assert_eq!(key.len(), 64);
            assert_eq!(&*key, &"b".repeat(64));
        }

        #[test]
        fn key_file_with_leading_and_trailing_whitespace() {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("key.hex");
            std::fs::write(&path, format!("  {} \n", "c".repeat(64))).unwrap();
            let key = read_key_file(&path).unwrap();
            assert_eq!(key.len(), 64);
        }

        #[test]
        fn oversized_key_file() {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("big.hex");
            std::fs::write(&path, "a".repeat(2048)).unwrap();
            let err = read_key_file(&path).unwrap_err();
            let msg = err.to_string();
            assert!(msg.contains("2048 bytes"));
            assert!(msg.contains("max 1024"));
        }

        #[test]
        fn nonexistent_key_file() {
            let path = PathBuf::from("/tmp/dynoxide-test-nonexistent-key-file");
            let err = read_key_file(&path).unwrap_err();
            assert!(err.to_string().contains("cannot read key file"));
        }

        #[test]
        fn directory_as_key_file() {
            let dir = tempfile::tempdir().unwrap();
            let err = read_key_file(dir.path()).unwrap_err();
            assert!(err.to_string().contains("not a regular file"));
        }

        #[test]
        fn non_utf8_key_file() {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("key.hex");
            std::fs::write(&path, [0xFF, 0xFE, 0xFD]).unwrap();
            let err = read_key_file(&path).unwrap_err();
            assert!(err.to_string().contains("not valid UTF-8"));
        }
    }

    #[cfg(feature = "encryption")]
    mod resolve_key_tests {
        use super::*;

        /// Env reader that simulates the variable not being set.
        fn env_not_set(_: &str) -> Result<String, std::env::VarError> {
            Err(std::env::VarError::NotPresent)
        }

        /// Returns an env reader that yields the given value.
        fn env_with(val: &str) -> impl Fn(&str) -> Result<String, std::env::VarError> {
            let owned = val.to_string();
            move |_| Ok(owned.clone())
        }

        #[test]
        fn no_key_sources() {
            let result = resolve_encryption_key(None, env_not_set).unwrap();
            assert!(result.is_none());
        }

        #[test]
        fn key_from_file_only() {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("key.hex");
            std::fs::write(&path, "a".repeat(64)).unwrap();
            let result = resolve_encryption_key(Some(&path), env_not_set).unwrap();
            assert!(result.is_some());
            assert_eq!(result.unwrap().len(), 64);
        }

        #[test]
        fn key_from_env_only() {
            let result = resolve_encryption_key(None, env_with(&"a".repeat(64))).unwrap();
            assert!(result.is_some());
            assert_eq!(result.unwrap().len(), 64);
        }

        #[test]
        fn both_sources_errors() {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("key.hex");
            std::fs::write(&path, "a".repeat(64)).unwrap();

            let err = resolve_encryption_key(Some(&path), env_with(&"b".repeat(64))).unwrap_err();
            let msg = err.to_string();
            assert!(msg.contains("both"));
            assert!(msg.contains("--encryption-key-file"));
            assert!(msg.contains("DYNOXIDE_ENCRYPTION_KEY"));
        }

        #[test]
        fn empty_env_var_is_ignored() {
            let result = resolve_encryption_key(None, env_with("")).unwrap();
            assert!(result.is_none());
        }
    }

    #[cfg(feature = "encryption")]
    mod check_db_tests {
        use super::*;
        use dynoxide::Database;

        #[test]
        fn nonexistent_file_ok() {
            assert!(check_db_not_plaintext("/tmp/dynoxide-nonexistent-db-test").is_ok());
        }

        #[test]
        fn unencrypted_db_detected() {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("plain.db");
            // Create a real unencrypted SQLite database
            let _db = Database::new(path.to_str().unwrap()).unwrap();
            drop(_db);
            let err = check_db_not_plaintext(path.to_str().unwrap()).unwrap_err();
            let msg = err.to_string();
            assert!(msg.contains("unencrypted database"));
            assert!(msg.contains("new file path"));
        }

        #[test]
        fn non_sqlite_file_passes() {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("random.db");
            std::fs::write(&path, b"this is not a sqlite file at all").unwrap();
            assert!(check_db_not_plaintext(path.to_str().unwrap()).is_ok());
        }

        #[test]
        fn small_file_passes() {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("tiny.db");
            std::fs::write(&path, b"tiny").unwrap();
            // File is too small to have full header -- read_exact fails, returns Ok
            assert!(check_db_not_plaintext(path.to_str().unwrap()).is_ok());
        }
    }
}
