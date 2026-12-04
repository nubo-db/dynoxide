# WebAssembly

Dynoxide compiles to `wasm32-unknown-unknown` and runs in the browser. The same engine that backs the native build runs against the official [@sqlite.org/sqlite-wasm](https://github.com/sqlite/sqlite-wasm) build of SQLite over a wasm-bindgen bridge, with the database persisted to [OPFS](https://developer.mozilla.org/en-US/docs/Web/API/File_System_API/Origin_private_file_system) (the origin private file system).

Both backends issue the same SQL. The native and wasm code share one set of query builders, so a query fixed on one is fixed on both.

The wasm build is a scored target in the same conformance suite that backs the native build, and its current results are published alongside every other target. The bulk put operations are the only operations the native engine serves that it doesn't, and the suite skips them rather than failing them. `docs/versioning.md` names what the suite does and doesn't exercise.

A build made with `--no-default-features --features wasm-sqlite` exposes `dynoxide::WASM_BACKEND` (`true`) so you can tell which path you're on.

**What works:**

- creating, deleting, describing and listing tables
- updating tables: adding or deleting a GSI (existing rows are backfilled into the new index), and changing provisioned throughput, billing mode, table class, on-demand throughput and deletion protection
- putting, getting, deleting and updating items
- query and scan
- batch reads and writes (`BatchGetItem`, `BatchWriteItem`) and transactions (`TransactGetItems`, `TransactWriteItems`)
- PartiQL (`ExecuteStatement`, `BatchExecuteStatement`, `ExecuteTransaction`), including `RETURNING` and `ClientRequestToken` idempotency
- vector indexes, with `SearchVectors` over all three distance functions
- streams (`ListStreams`, `DescribeStream`, `GetShardIterator`, `GetRecords`), turned on by `CreateTable` or `UpdateTable`
- time to live (`UpdateTimeToLive`, `DescribeTimeToLive`)
- tags, on `CreateTable` and through `TagResource`, `UntagResource` and `ListTagsOfResource`
- on-demand backups and point-in-time recovery, restores included
- resource policies, Contributor Insights, `DescribeLimits` and `DescribeEndpoints`

These work over base tables and both secondary index types (GSI and LSI). Index maintenance is atomic with the base write, as on native, and that includes vector shadow tables.

**What doesn't:**

- The bulk put operations (`StartBulkPutItems`, `DescribeBulkOperation`, `ListBulkOperations`, `CancelBulkOperation`) read from a local folder, which the browser doesn't have. They answer with an `UnsupportedOperation` envelope.
- Nothing deletes expired items. Time to live is recorded and described, but the Worker has no sweep, so an expired item stays until something deletes it. The native HTTP server doesn't sweep either; a native caller runs `Database::sweep_ttl` or the MCP `sweep_ttl` tool.
- A stream is read by polling `GetRecords`. The Worker doesn't push records to the page.
- `DescribeEndpoints` through `dispatchHttp` gives `localhost`, as the Rust API does, where the native server gives the address the request was sent to.
- The Rust API's database stats and `vacuum` aren't available on the wasm backend. They aren't DynamoDB operations, so the Worker doesn't expose them.

Vector search is the same engine as native: exact brute-force KNN, the same `f32` storage, the same scoring and the same tie break, so a query answers identically either side. The candidate load for a search is a single bridge crossing rather than one per entry. A database persisted before the vector column existed is migrated on open, so an OPFS database created by an older build keeps working and gains vector search.

One fidelity note on what *is* supported: adding a GSI is synchronous. The new index is immediately `ACTIVE` and immediately usable, where AWS reports it `CREATING` and backfills in the background. The backfilled data matches; only the lifecycle is compressed. This is the same behaviour as the native build at its defaults. Either build can be asked to report DynamoDB's transient states for tables and indexes ([strict timing](compatibility-summary.md#strict-timing)): pass `strictTiming: true` to `new EngineClient()`, or `strictTiming: true` in the `open` payload. Rust code that embeds `WasmDatabase` directly can call `with_strict_timing(true)` on it.

A vector index added through `UpdateTable` is different. It:

- reports `CREATING` first, and holds the base table at `UPDATING` while it allocates
- refuses searches for a window that outlasts its own `ACTIVE`
- holds off a `DeleteTable` while it creates
- refuses to be cancelled until it's past allocating

The backfill still runs synchronously, so the data is complete before the window opens. The window reproduces AWS's lifecycle rather than the work behind it, and lasts tens of seconds rather than AWS's minutes. On both builds, a vector index created as part of `CreateTable` reports `ACTIVE` at once.

Because of that window, a naive readiness check fails here too, not only against AWS. A vector index on real DynamoDB reports `ACTIVE` before it will answer a search, and the `Backfilling` field disappears rather than turning `false`, so the obvious wait conditions either pass too early or never finish. `docs/compatibility-summary.md` has the detail and a check that works on both.

The engine runs in a Web Worker (OPFS's synchronous file handles are Worker-only), and the page talks to it over a message channel. It needs no special server headers (no COOP/COEP cross-origin isolation), so it works on ordinary static hosting.

Keeping secondary indexes in step with a write means a delete and a re-insert per GSI and per LSI, and on wasm each of those statements would be a bridge crossing. Instead, the maintenance for one write (or one delete) goes as a single ordered batch through the `exec_script` bridge primitive: one crossing for the whole GSI fan-out and one for the LSI fan-out. A table with no indexes crosses zero extra times. Native runs the same fan-out in-process, so it has no crossings to save.

## Persistence and durability

The database lives in OPFS, reached through the official OPFS SAHPool VFS (a pool of synchronous access handles). Some browsers can't provide those handles, such as a Firefox private window or an older Safari. There the engine falls back to an in-memory database that works for the session but doesn't survive a reload. `open` reports which mode you got as `persistenceMode`, so you can warn the user.

An OPFS database an earlier engine wrote is upgraded when this release opens it, as a native file is: it moves to schema version 18, its secondary index tables are copied into a new layout and every item is written again, so the first `open` takes longer on a large database. After that, the engines from 1.3.0 to 1.8.x refuse it with `this database was written by a newer version of Dynoxide`, so a page can't go back to one of those without losing the database. [Upgrading to 1.9.0](installation.md#upgrading-to-190) has the details.

Each database name gets its own OPFS directory and its own pool of file handles, so opening several databases on one page never makes them contend for a shared pool. Opening the *same* database a second time while another tab or client still holds it fails with a clear "OPFS is busy" error. It doesn't quietly fork to a private in-memory copy, which would split reads from writes and lose everything on reload. The error doesn't stick: once the holder releases the database, a later open of the same name succeeds. Closing a database releases its access handles (without destroying the data) so another tab can pick it up.

The wasm path runs in rollback-journal mode, not WAL. The SAHPool VFS doesn't implement WAL's shared-memory interface, so `PRAGMA journal_mode = WAL` is a no-op there and SQLite keeps a rollback journal. That costs no atomicity: the backend funnels every write through a single connection it serialises, so it never needs the concurrent readers WAL buys, and each commit flushes through the synchronous handle. (The native build enables WAL because it has the concurrency to gain from it.)

`ClientRequestToken` idempotency runs the same ten-minute window as the native build: a same-token `TransactWriteItems` or `ExecuteTransaction` replays inside it and re-executes after. What differs is where the cache lives. It belongs to the database handle, so each `open()` starts with an empty one, even when re-opening the same name in the same Worker. The native server keeps one for as long as the process runs.

Integers round-trip at full 64-bit width: a value past 2^53 crosses the bridge as a BigInt rather than losing precision as a JavaScript double. DynamoDB number attributes travel as text inside the item JSON regardless, so this only touches the engine's own integer columns.

## Building and shipping it

`npm install` then `npm run build:wasm` produces a self-contained `dist/` (use `build:wasm:dev` to skip wasm-opt for speed):

```bash
npm install
npm run build:wasm
```

`dist/` holds the two `.wasm` files, the bundled Worker and a small manifest. The `.wasm` files are kept separate so they cache independently of the JS bundle:

| File | Size | What |
|---|---|---|
| `dynoxide_bg.wasm` | ~1.9 MB | the engine (release, wasm-opt) |
| `sqlite3.wasm` | ~865 KB | SQLite (the official @sqlite.org/sqlite-wasm build) |
| `dynoxide-worker.js` | ~230 KB | the bundled Web Worker (engine glue + bridge, fully minified) |
| `manifest.json` | <1 KB | engine version, contract version, file list |

About 3 MB raw, but that's not the number that reaches a browser. The `.wasm` and the Worker JS all compress well, so served with gzip it's around 1.2 MB over the wire, and brotli takes it lower again - turn one of them on at the host (most CDNs do by default). The `.wasm` files are immutable, so they cache hard after the first load. The SAHPool VFS is synchronous, so the engine needs neither the larger Asyncify async build nor `SharedArrayBuffer`.

Drop `dist/` on any origin that's a [secure context](https://developer.mozilla.org/en-US/docs/Web/Security/Secure_Contexts) - HTTPS in production, or `localhost` for development. OPFS needs a secure context, but **no COOP/COEP headers and no cross-origin isolation**, so plain static hosting works. (SQLite in the browser usually needs cross-origin isolation, because the common technique makes an async storage API look synchronous via `SharedArrayBuffer`. Dynoxide avoids that by running the official synchronous OPFS SAHPool VFS inside a Worker, where synchronous file handles are available directly.) One header does matter: if you set a Content-Security-Policy it must allow `'wasm-unsafe-eval'`, or the engine won't instantiate. Serve the `.wasm` as `application/wasm` while you're at it.

## The embed contract

Spawn the bundle as a module Worker and drive it over `postMessage`; the two `.wasm` files must sit next to `dynoxide-worker.js`, which is where the build puts them. The Worker speaks one coarse RPC: a message in, a reply out, correlated by an `id` you supply.

```text
in:   { id, op, payload, contractVersion? }
out:  { id, ok: true,  result }      // result is a JSON string
      { id, ok: false, error }       // error is a JSON string
```

Four ops carry the engine:

- `open` - `payload: { name, ephemeral?, strictTiming? }` opens (or reopens) the OPFS-backed database and resolves with the contract descriptor, `{ contractVersion, capabilities, persistenceMode }`. `ephemeral: true` forces an in-memory session, and `strictTiming: true` switches strict timing on for the session. Call it once before any operation.
- `execute` - `payload: { op, request }` runs one DynamoDB operation, where `op` is the operation name (`PutItem`, `Query`, `Scan`, ...) and `request` is a plain DynamoDB-JSON object. It resolves with the response JSON and rejects with an error envelope (the same `__type`/`message` shape the native HTTP server speaks). Ask `capabilities` for the supported set rather than guessing; anything outside it comes back as an `UnsupportedOperation` envelope.
- `dispatchHttp` - `payload: { target, body }` resolves one whole DynamoDB HTTP request, where `target` is the raw `X-Amz-Target` header (or `null`) and `body` is the raw request body. It resolves with `{ status, body }` for a transport to write verbatim. Where `execute` takes an already-resolved operation, this hands the engine the request as it arrived, so target resolution, body parsing, and the unimplemented-operation response all happen in the engine. A protocol rejection comes back as a status rather than a rejected promise; only calling it before `open` rejects.
- `capabilities` and `contractVersion` - the supported op list and the engine's contract version, for a client that wants them without opening a database.

`contractVersion` stamps the envelope shape, not the engine version. Adding an op is additive and leaves it alone; changing the request, response, or error envelope bumps it. Stamp your messages with the version you built against and the Worker rejects a mismatch loudly, so a stale embed fails with a clear error instead of mis-parsing a newer engine. The shipped version sits in `manifest.json` and is what `open` echoes back.

The harness under `harness/` is a working example, and it loads the same bundled Worker a production consumer would:

```bash
npm run build:wasm
python3 -m http.server 8081
# then open http://localhost:8081/harness/
```

It opens the engine, creates a table, writes a few rows, then runs a query and a filtered scan against the OPFS-backed database so you can see `ScannedCount` come back higher than `Count`. Because it drives the shipping bundle rather than a parallel build, a green harness means the shipping artefact works. (The older smoke ops live behind `npm run build:wasm:harness`, which adds them on top of the same Worker.)

## Serving it over HTTP, for testing only

**This is test infrastructure, not a way to run dynoxide.** It exists so the
[Parity Suite](https://paritysuite.org) can reach the browser build over a
socket. If you want a DynamoDB endpoint to develop against, use the native
build - it is faster, persists, implements far more, and is what the `dynoxide`
binary, npm package and container image all give you. This server is
deliberately not distributed in any of them.

The engine has no wire protocol of its own, so nothing that speaks
DynamoDB over a socket can reach it directly. `npm run wasm:serve` puts an
endpoint in front: it drives the shipping `dist/` bundle in a headless Chromium
it manages itself and serves DynamoDB JSON-1.0 on a local port, so an AWS SDK
client cannot tell it from the native build.

```bash
npm run build:wasm
npm run wasm:serve                # port 8003, --port to change it
```

It installs its own browser on first run, so the only prerequisite is a built
bundle. A caller needs the endpoint and nothing else.

```bash
aws dynamodb list-tables --endpoint-url http://localhost:8003
```

It carries one browser page's worth of concurrency and no TLS.

Two things about it are deliberate:

- **The engine owns the wire envelope.** `dispatchHttp` decides what a malformed
  body, a missing target, or an unimplemented operation returns, and the bridge
  writes back whatever it gets. There is one implementation of the protocol, not
  one per transport, so the HTTP surface cannot drift from the native server's.
- **Each start is a clean database.** The session opens `ephemeral`, so a run
  never inherits state. Test suites that create fixtures up front and never
  reset would otherwise collide with the previous run's tables. It also means
  this path does not exercise OPFS; the browser specs under `tests/browser`
  cover persistence, and this covers the DynamoDB surface.

An operation the wasm build does not implement returns HTTP 501 with an
`UnsupportedOperation` envelope, so a conformance runner can tell "out of scope"
from "implemented and wrong" without guessing. A request is answered for the
region it was signed for, which every ARN and each stream record's `awsRegion`
names, as on the native server. `tests/bridge` drives the whole path over a
socket; run it with `npm run test:bridge`.

## The engine package

Rather than build the engine yourself, you can depend on the same artefacts as an npm package, `@dynoxide/wasm-engine`. `npm run build:wasm` assembles it under `npm/wasm-engine/` - the Worker, the two `.wasm`, the manifest, and an `EngineClient` that owns the RPC above so you deal in objects, not `postMessage` envelopes:

```js
import { EngineClient } from "@dynoxide/wasm-engine";

const client = new EngineClient();        // resolves the Worker beside the package
await client.ready();

await client.execute("CreateTable", { /* ... */ });
const { Items } = await client.execute("Query", { /* ... */ });
```

`new EngineClient()` with no arguments resolves the Worker next to the package, and the Worker resolves the `.wasm` next to itself, so a bundler that copies the package's files - or a plain static deploy of them - needs no configuration. Serving the assets from a CDN or another origin? Pass `assetBase` (the directory they sit in) or `workerUrl` (the exact Worker URL).

The package also exports `EngineError` (the typed rejection, carrying the engine's `__type` on `.type`) and `CONTRACT_VERSION`. The client checks that version against the engine on boot and fails loudly on a mismatch, so a pinned consumer never mis-reads a newer engine. Hosting matches `dist/`: a secure context, no COOP/COEP, a CSP that allows `'wasm-unsafe-eval'`, and `.wasm` served as `application/wasm`. `npm install @dynoxide/wasm-engine` gets the current release, or pin the exact version.

