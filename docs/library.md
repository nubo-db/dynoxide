# Using Dynoxide as a Rust library

```rust
use dynoxide::Database;

// In-memory (for tests)
let db = Database::memory().unwrap();

// Persistent (backed by SQLite file)
let db = Database::new("data.db").unwrap();

// Encrypted (requires `encryption` feature)
// cargo add dynoxide-rs --no-default-features --features encryption
let db = Database::new_encrypted("data.db", "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f").unwrap();
```

The first time Dynoxide 1.9.0 (`dynoxide-rs` 5.0.0) opens a file an earlier
release wrote, and can write to it, it moves the file to schema version 18:
it copies the file's secondary index tables into a new layout and writes
every item again, so `Database::new` takes longer on a large file. After that,
1.3.0 to 1.8.x refuse the file with `this database was written by a newer
version of Dynoxide`, and earlier releases must not open it. Copy the file
first if you might go back. [Upgrading to 1.9.0](installation.md#upgrading-to-190)
has the details. Crate 5.0.0 also changes the Rust API; the same section
summarises it.

With the `encryption` or `encryption-cc` feature, SQLCipher keeps SQLite's
temporary files in memory, so that upgrade holds in memory what other builds
write to temporary files: about 207 bytes for each row of the file's largest
index while it is copied (41 MB for 200,000 rows), and about 75 bytes for each
item of a table while its items are written again. If the process is killed
for running out of memory, the next open does that index or table again and
needs the same memory, so give it the room before opening a large encrypted file.

Operations use DynamoDB-compatible request/response types:

```rust
use dynoxide::Database;
use serde_json::json;

let db = Database::memory().unwrap();

// Create a table
let req = serde_json::from_value(json!({
    "TableName": "Users",
    "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
    "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
    "BillingMode": "PAY_PER_REQUEST"
})).unwrap();
db.create_table(req).unwrap();

// Put an item
let req = serde_json::from_value(json!({
    "TableName": "Users",
    "Item": {"pk": {"S": "user#1"}, "name": {"S": "Alice"}}
})).unwrap();
db.put_item(req).unwrap();

// Query
let req = serde_json::from_value(json!({
    "TableName": "Users",
    "KeyConditionExpression": "pk = :pk",
    "ExpressionAttributeValues": {":pk": {"S": "user#1"}}
})).unwrap();
let resp = db.query(req).unwrap();
```

## Serving HTTP from your own program

With the `http-server` feature (on by default), `server::serve_with_shutdown`
serves the DynamoDB API on a listener you bind, until a future you supply
resolves. It then stops accepting, closes idle keep-alive connections, lets
running requests finish and returns, so the database is released when it does.

From crate 4.1.0, bind the listener with `server::bind`. It refuses a port
another listener already answers on, the same way `server::start` and the
`dynoxide` binary do, and binds exclusively on Windows. A listener you bind
yourself skips both checks.

```rust
use dynoxide::Database;

#[tokio::main]
async fn main() -> Result<(), String> {
    let db = Database::new("data.db").map_err(|e| e.to_string())?;
    let listener = dynoxide::server::bind("127.0.0.1", 8000).await?;
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();

    // Hand `stop` to whatever decides when to shut down.
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_secs(60)).await;
        let _ = stop.send(());
    });

    dynoxide::server::serve_with_shutdown(listener, db, async {
        let _ = stopped.await;
    })
    .await
}
```

It installs no signal handler; `server::start` and `server::serve_with_options`
are the ones that stop on Ctrl-C or SIGTERM. The rustdoc on
`serve_with_shutdown` covers what to expect when a request never finishes and
when a file-backed database's files are deleted straight after.

### Browser origins

A browser names the page a request came from in the `Origin` header. Every
function in `server` that serves answers such a request only when the origin
is a loopback one: `http` or `https`, with the host `localhost`, `127.0.0.1`
or `[::1]`, on any port. Any other origin gets a `403` before an operation
runs. A request with no `Origin`, which is every SDK and CLI, is served as
before.
[The HTTP server page](http-server.md#calling-dynoxide-from-a-browser-page)
has the detail.

From crate 4.2.0, `ServerOptions::with_allowed_origins` adds origins to that
set, and `server::serve_with_options` serves a listener from `server::bind`
with them:

```rust
use dynoxide::{Database, ServerOptions};

#[tokio::main]
async fn main() -> Result<(), String> {
    let db = Database::new("data.db").map_err(|e| e.to_string())?;
    let listener = dynoxide::server::bind("127.0.0.1", 8000).await?;
    let options = ServerOptions::default()
        .with_allowed_origins(["http://dev.example:3000"])?;

    dynoxide::server::serve_with_options(listener, db, options).await
}
```

Each value is one origin with no path, and a value that isn't one gives an
`Err` naming it. `"*"` answers every origin, as crates before 4.2.0 did, and
any page open in a browser on the machine can then reach the database.

`serve_with_options` serves the way the `dynoxide` binary does:

- it prints `Dynoxide listening on http://<address>` to stderr, unless the
  options came from `ServerOptions::quiet()`;
- it installs handlers for Ctrl-C and, on Unix, SIGTERM;
- it returns only when one of those signals arrives, or when the watch
  channel given to `ServerOptions::with_shutdown_trigger` holds `true`.

`server::start_with_options` binds and then does the same. If you need your
own shutdown future, or can't have signal handlers installed, keep
`serve_with_shutdown`. It answers the loopback origins only.

## Testing with Embedded Mode

Each test gets a fully isolated database with no shared state:

```rust
#[test]
fn test_user_creation() {
    let db = Database::memory().unwrap();

    // Set up table
    db.create_table(/* ... */).unwrap();

    // Test your logic
    db.put_item(/* ... */).unwrap();
    let result = db.get_item(/* ... */).unwrap();

    assert!(result.item.is_some());
    // db is dropped automatically - nothing to clean up
}
```

There's no Docker, no port to fight over and no need for table name prefixes, so tests run in parallel without any coordination.

A table is ready as soon as `create_table` returns, and an index as soon as the `update_table` that adds it returns. To have them pass through DynamoDB's `CREATING`, `UPDATING` and `DELETING` states instead, and refuse what DynamoDB refuses meanwhile, build the database with strict timing on:

```rust
let db = Database::memory().unwrap().with_strict_timing(true);
```

Each state ends when the table is described with `describe_table`, or after a few other requests about the table, never after a delay. `db.strict_timing()` reads the setting back, and clones of a database share it. [Strict timing](compatibility-summary.md#strict-timing) lists what each state answers.

## Bulk put

With the `bulk-put` feature (on by default), `Database::with_s3_root` sets
the folder that stands in for S3, and `start_bulk_put_items` loads files from
it into a table on a thread of its own:

```rust
use dynoxide::Database;
use dynoxide::actions::describe_bulk_operation::DescribeBulkOperationRequest;
use dynoxide::actions::start_bulk_put_items::{
    InputS3Configuration, OutputS3Configuration, StartBulkPutItemsRequest,
};

fn load(db: &Database) -> dynoxide::errors::Result<()> {
    let started = db.start_bulk_put_items(StartBulkPutItemsRequest {
        client_token: Some("load-1".into()),
        table_name: Some("Things".into()),
        input_s3_configuration: Some(InputS3Configuration {
            s3_bucket: Some("landing".into()),
            s3_key_prefix: Some("exports/".into()),
            input_format: Some("DYNAMODB_JSON".into()),
            ..Default::default()
        }),
        output_s3_configuration: Some(OutputS3Configuration {
            s3_bucket: Some("reports".into()),
            output_type: Some(vec!["ERROR".into()]),
            ..Default::default()
        }),
        ..Default::default()
    })?;
    let arn = started.bulk_operation_description.bulk_operation_arn;
    loop {
        let described = db.describe_bulk_operation(DescribeBulkOperationRequest {
            bulk_operation_arn: Some(arn.clone()),
        })?;
        let status = described.bulk_operation_description.bulk_operation_status;
        if status != "IN_PROGRESS" && status != "CANCELLING" {
            println!("{status}");
            return Ok(());
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
}

fn main() -> dynoxide::errors::Result<()> {
    let db = Database::new("data.db")?.with_s3_root("./s3")?;
    load(&db)?;
    db.stop_bulk_operations()
}
```

The call returns once the operation is recorded, with it `IN_PROGRESS`. The
thread needs no async runtime, and it holds a clone of the database, so the
file stays open while an operation runs even after you've dropped every
handle. Call `stop_bulk_operations` before dropping the last one: it asks
each of this database's operations to stop, waits up to five seconds for
them, and leaves each one `FAILED` with a message saying Dynoxide shut down.
That includes stopping a server you serve with `serve_with_shutdown`, which
doesn't call it for you, since the database may still be in use after the
server has stopped. An operation that isn't stopped is left to its
60-second lease when the process ends. [Bulk put](bulk-put.md) covers the
folder, the formats, the reports and what differs from DynamoDB.

## Feature flags

| Flag | Default | Description |
|------|---------|-------------|
| `native-sqlite` | Yes | Bundles plain SQLite. No OpenSSL. |
| `http-server` | Yes | Adds axum-based HTTP server exposing the DynamoDB JSON API. |
| `mcp-server` | Yes | Adds MCP server for coding agents (stdio and Streamable HTTP transports). |
| `import` | Yes | Adds `dynoxide import` CLI for importing DynamoDB Export data with anonymisation. |
| `bulk-put` | Yes, through `bulk-put-ion` | Reads bulk put input in DynamoDB JSON from a local folder that stands in for S3, plain or compressed with GZIP or ZSTD. Native only. |
| `bulk-put-ion` | Yes | `bulk-put` plus input in Amazon Ion text, which adds the `ion-rs` dependency. |
| `cli` | Yes | Gates the `dynoxide` binary, with its argument parser (clap) and log subscriber (`tracing-subscriber`). The binary also needs `http-server`, `mcp-server` or `import`. `import` turns `cli` on; `http-server` and `mcp-server` don't, so a library that embeds a server compiles neither dependency and keeps its own logging setup. |
| `wasm-sqlite` | No | wasm32 browser backend (@sqlite.org/sqlite-wasm over OPFS). Mutually exclusive with the native backends and the CLI, so it needs `default-features = false`. See [the wasm build](wasm.md). |
| `encryption` | No | Bundles SQLCipher + vendored OpenSSL. Adds `Database::new_encrypted()` for encryption at rest. |
| `encryption-cc` | No | Like `encryption` but uses Apple CommonCrypto instead of bundled OpenSSL. For macOS and iOS builds. |
| `encrypted-server` | No | Convenience: enables `encryption` + `http-server` + `cli`. |
| `encrypted-server-cc` | No | Convenience: enables `encryption-cc` + `http-server` + `cli`. |
| `encrypted-full` | No | Convenience: enables `encryption` + `http-server` + `mcp-server` + `import` + `cli` + `bulk-put-ion`. |
| `full` | - | Alias for default features (backward compatibility). |

`native-sqlite`, `encryption` and `wasm-sqlite` are **mutually exclusive** - they select different SQLite backends. `wasm-sqlite` additionally excludes the CLI, server, MCP and bulk put features, which are native-only. Cargo adds the default features to whatever you list, so naming one of these on its own is not enough: `features = ["wasm-sqlite"]` still enables `native-sqlite` and the CLI from the defaults, and the build stops on a `compile_error!` saying so. Always pair a non-default backend with `default-features = false`. To use encryption:

```toml
dynoxide-rs = { version = "5.0", default-features = false, features = ["encryption"] }
```

**Workspace note:** Cargo unifies features across a workspace. If any crate depends on `dynoxide-rs` with default features (getting `native-sqlite`) and another uses `encryption`, both activate and the build fails. Use `default-features = false` on all `dynoxide-rs` dependencies in the workspace.

