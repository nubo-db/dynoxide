# Installation

## npm

```sh
npm install --save-dev dynoxide
```

Or run directly without installing:

```sh
npx dynoxide --port 8000
```

## pip (Python)

```sh
pip install dynoxide
```

The wheel carries the binary for your platform, so nothing is downloaded when
it runs. It adds a `dynoxide` command, `dynoxide.start()` for starting a server
from Python, and pytest fixtures. See the
[package README](https://github.com/nubo-db/dynoxide/blob/main/python/README.md).

## Homebrew (macOS and Linux)

```sh
brew install nubo-db/tap/dynoxide
```

Homebrew 6.0.0 added [tap trust](https://docs.brew.sh/Tap-Trust). The fully-qualified command above still installs fine, because Homebrew trusts a named formula at install time. The tap stays untrusted after that, though, so `brew upgrade` will skip Dynoxide and `brew doctor` will flag the tap. Trust it once:

```sh
# Trust just Dynoxide - lets brew upgrade see it again
brew trust --formula nubo-db/tap/dynoxide

# Or trust the whole tap - also clears the brew doctor warning
brew trust nubo-db/tap
```

## Pre-built binaries

Download from [GitHub Releases](https://github.com/nubo-db/dynoxide/releases) for Linux (x86_64, aarch64), macOS (Intel, Apple Silicon), and Windows.

```sh
# Example: Linux x86_64
curl -fsSL https://github.com/nubo-db/dynoxide/releases/latest/download/dynoxide-x86_64-unknown-linux-musl.tar.gz | tar xz
sudo mv dynoxide /usr/local/bin/
```

To check the archive before unpacking it, download it with the release's
`sha256sums.txt` and verify it first:

```sh
base=https://github.com/nubo-db/dynoxide/releases/latest/download
curl -fsSLO "$base/dynoxide-x86_64-unknown-linux-musl.tar.gz"
curl -fsSLO "$base/sha256sums.txt"
sha256sum -c --ignore-missing sha256sums.txt   # macOS: shasum -a 256 -c --ignore-missing sha256sums.txt
tar xzf dynoxide-x86_64-unknown-linux-musl.tar.gz
```

[Verifying a release](RELEASING.md#verifying-a-release) covers the other
artefacts.

## Cargo

```sh
cargo install dynoxide-rs

# With encryption support (SQLCipher + vendored OpenSSL)
cargo install dynoxide-rs --no-default-features --features encrypted-full
```

## As a library (Rust)

```toml
[dependencies]
# Minimal - just the embedded database, no server or CLI dependencies
dynoxide-rs = { version = "5.0", default-features = false, features = ["native-sqlite"] }

# Or with encryption:
# dynoxide-rs = { version = "5.0", default-features = false, features = ["encryption"] }
```

## Upgrading to 1.9.0

**Database files move to schema version 18 when 1.9.0 first opens them
writable, and the open copies their secondary index tables into a new
layout and writes every item again.** After that, 1.3.0 to 1.8.x refuse
them and leave them as they are. 1.2.x and earlier don't check a file's
schema version at all, so they must not open it.

Before upgrading:

1. Stop every older Dynoxide process using the file, such as a server left
   running in another terminal or a test run's background process. The check
   that refuses a newer file runs only when a process opens it, so a process
   that already has it open would carry on writing to it in the old way, and
   its writes that put an entry into a secondary index fail once that index
   has been copied. Once 1.9.0 turns point-in-time recovery on for a table,
   such a process also fails every write to that table, with SQLite's
   `no such function: dynoxide_journal_ms`.
2. Copy the file (and its `-wal` file, if there is one) if you might need to
   go back to an older release.

On a healthy file the upgrade adds two columns to `_tables` and two tables:
`_dynoxide::streams`, which records each table's stream, and
`_dynoxide::restore_journal`, which stays empty until point-in-time recovery
is turned on for a table. Stream records keep their rows, and
`_stream_records` gains an index and a `created_at_ms` column, which a record
already there is left without: on a file of 1,000,000 stream records that took
about half a second and added 24 MB. Each GSI and LSI table an earlier release made is copied
into a table keyed on the digest that orders rows sharing an index key, which
also holds the digest of each row's partition key. Every item is then written
again with the whole digest of its partition key, which a Scan orders it by,
and each table, GSI and LSI gets an index in that order. Only
a file damaged by a CreateTable before 1.8.1 that failed half way gets more:
new, empty tables for the table that was left listed, and rebuilt indexes
where two indexes whose names differ only in case shared one SQLite table.

The open takes longer the more items and index rows the file holds: about 3
seconds for a 255 MB file of 200,000 items with a GSI and an LSI on one laptop,
and longer on a busy machine. The server prints a line to stderr that
starts `Dynoxide is upgrading this database` before it begins and answers
nothing until it is done. The npm and Python launchers wait for it instead of
giving up at their ready timeout. The copy needs free space of about 3.1 times
the size of the largest index beside the database while it runs, and about 207
bytes for each row of that index where SQLite keeps temporary files. Writing a
table's items again needs about 1.7 times the size of the table, and about 75
bytes for each item where SQLite keeps temporary files. Builds with encryption
keep temporary files in memory, so there those are memory the process needs
(see [encryption](library.md)). If it is stopped part way, the next open
carries on.

A file opened read-only, such as one bundled with an app or kept as a CI
fixture, opens as it is if it's healthy, 1.5.0 or later last opened it
writable, and it holds no item, no table in it has or had a stream and it has
no secondary index an earlier release made. Any other is refused and left as it is, with a message saying to open it writable
once to upgrade it and naming the tables whose indexes need copying or whose
items need writing again. For that writable open, the `-wal` and `-shm` files
beside the database need to be writable too.

**Depending on the `dynoxide-rs` crate?** It's now 5.0.0.
`GetShardIteratorRequest`, `TableDescription`, `StreamDescription`,
`CreateGsiAction`, `GlobalSecondaryIndexDescription` and `TableClassSummary`
gained fields, so a struct literal of one needs the new field or
`..Default::default()`. `import::ImportSummary` and `import::TableImportResult`
have no `Default`, so a literal of either must set `total_refused` or
`items_refused`. `Database::create_table` refuses a request with neither
`billing_mode` nor `provisioned_throughput`, as CreateTable over the wire does:
set `billing_mode` to `Some("PAY_PER_REQUEST".into())` for an on-demand table.
`delete_table`'s description leaves the key schema, attribute definitions,
creation time and indexes empty, so read them with `describe_table` first. The
storage layer takes the stored SQLite names of a table and its indexes, and a
table created by 1.9.0 is stored under an encoded name, so SQL run through
`Storage::conn()` reads it from `TableMetadata::data_table()`. `TableMetadata`
is `#[non_exhaustive]`. The changelog's Breaking (Rust API) section lists each
change.

## Upgrading to 1.7.0

**Database files move to schema version 12 when 1.7.0 first opens them
writable.** After that, 1.3.0 to 1.6.0 will refuse them, so copy a file first
if you might go back. That writable open gives items written before 0.9.5 the
hash prefix a fresh write would, so a parallel scan finds them.

A read-only open leaves a file with nothing to fill at version 11, and refuses
one with items to fill until it has been opened writable once. For that
writable open, the `-wal` and `-shm` files beside the database need to be
writable too.

**Depending on the `dynoxide-rs` crate?** It's now 4.0.0. `rusqlite` moves to
0.43, so code that passes `Storage::conn()` or `DynoxideError::SqliteError` to
or from its own `rusqlite` needs 0.43 too. The minimum supported Rust version
is now 1.89. The changelog's Breaking (Rust API) section lists each change.

## Upgrading to 1.3.0

**Database files are upgraded to schema version 11 when 1.3.0 first opens
them**, and older versions can't undo that. The upgrade only changes what an
older Dynoxide reads in two cases: a global secondary index with a multi-attribute key, whose
entries are rebuilt, and a table with a vector index, whose stored item sizes
are recomputed. If a file has either and you might go back to 1.2.x, copy it
first: 1.2.x doesn't check a file's schema version, so it would open the file
and read those indexes or sizes wrongly. From 1.3.0 on, a file written by a
newer Dynoxide is refused rather than opened.

**Behaviour moved towards DynamoDB's in a lot of places**: validation messages
and the order checks run in, PartiQL limits and NextToken rules, legacy filter
handling, and what transactions report when they're cancelled. Requests
DynamoDB refuses that 1.2.1 accepted are now refused too, so a test that relied
on the old leniency may need updating. The changelog's Behaviour changes and
Fixed sections list each one.

**Depending on the `dynoxide-rs` crate?** It's now 3.0.0. The `expressions` and
`partiql` modules are no longer public. `ParameterizedStatement`,
`ExecuteStatementRequest` and `BatchStatementError` gained fields, so struct
literals of them need the new field or `..Default::default()`. The minimum
supported Rust version stays 1.88. The changelog's Breaking (Rust API) section
lists each change.

## Upgrading to 1.0.0

The largest behaviour change the project has shipped. Unlike the 0.12.x and
0.9.x notes below, this one affects anyone running the binary, not just library
consumers. [CHANGELOG.md](../CHANGELOG.md) groups the full list under Behaviour
changes; the shapes to expect are:

**Running the binary or the container?** Requests that used to be accepted are
now rejected, matching DynamoDB: item-size ceilings on `UpdateItem` and the
PartiQL write surfaces, `ReturnConsumedCapacity` validation, and several
index-qualified PartiQL `SELECT` forms. Consumed capacity figures move, so a
test asserting exact values needs updating. A PartiQL `UPDATE` or `DELETE` can
now match rows it previously skipped, because its `WHERE` clause runs through
the same matcher as `SELECT`.

**Depending on the `dynoxide-rs` crate?** The MSRV is now 1.88. `WASM_PREVIEW`
is renamed `WASM_BACKEND`. `storage_backend::StorageBackend` is sealed, so it
can still be named and used as a bound but no longer implemented outside the
crate. Several public types gained fields and became `#[non_exhaustive]`, and a
few signatures changed; the changelog's Breaking (Rust API) section lists each
one.

**Pinning.** Behaviour moves inside 1.x, because conformance fixes ship as
patches (as minors up to 1.8.0). [versioning.md](versioning.md) explains the
trade and how to pin an exact version if you would rather it held still.

## Upgrading to 0.12.x

Source-breaking for library consumers only. The DynamoDB wire API and the
CLI, server and MCP surfaces are unchanged, so anyone running the binary can
upgrade without reading further.

**Depending on the `dynoxide-rs` crate?** Two public types gained fields and
became `#[non_exhaustive]`:

- **`partiql::parser::Statement`** - the `Update` and `Delete` variants carry a
  `returning` field. Code that constructs or exhaustively matches them needs `..`.
- **`actions::batch_execute_statement::BatchStatementResponse`** - gained a
  `table_name` field, same treatment.

## Upgrading from 0.9.x

0.10.0 is a breaking release, but most of the breaks are library-only. The [CHANGELOG](../CHANGELOG.md) has the full list.

**Running the binary** (Homebrew, npm, the release archives, or the Docker image)? One change affects you:

- **MCP over HTTP now requires a bearer token.** Existing HTTP-transport clients break until they send an `Authorization: Bearer <token>` header. A loopback bind generates and persists a token on first run; a non-loopback bind will not start without one (`--mcp-token` or `DYNOXIDE_MCP_AUTH_TOKEN`). The stdio transport is unaffected, and plain `dynoxide serve` (DynamoDB only, no MCP) is unchanged. See [MCP Server](mcp.md).

**Depending on the `dynoxide-rs` crate?** Also note:

- **`DynoxideError` is now `#[non_exhaustive]`.** Code that matches it exhaustively needs a `_ =>` arm.
- **`Database` is now generic, `Database<S>`.** The parameter defaults to the native backend, so code that names `Database` keeps compiling; a new `NativeDatabase` alias names that default explicitly.
- **Embedding the MCP HTTP server:** `dynoxide::mcp::serve_http` and `serve_http_with_shutdown` take an `HttpOptions` struct (bind host, auth mode, allowed hosts) in place of a bare port.

## GitHub Actions

```yaml
- uses: nubo-db/dynoxide/action@v1.9.1
  with:
    snapshot-url: https://example.com/test-data.db.zst  # optional
    port: 8000
```

See [action/action.yml](../action/action.yml) for all inputs and outputs.

## Docker

A drop-in replacement for `amazon/dynamodb-local` in containerised test suites, with the same DynamoDB-compatible API, a faster start and a 10 MB image, about 5 MB to pull. The image is packaged as a test fixture, and running it as a production database on Kubernetes is out of scope.

```sh
docker run --rm -p 8000:8000 ghcr.io/nubo-db/dynoxide
```

With persistent storage:

```sh
docker run --rm -p 8000:8000 \
  -v "$(pwd)/data:/data" \
  ghcr.io/nubo-db/dynoxide \
  serve --host 0.0.0.0 --port 8000 --db-path /data/dynoxide.sqlite
```

Image tags follow the version: `dynoxide:1.9.1` is exact, `dynoxide:1.9` floats
across patches, and `dynoxide:1` floats across the whole 1.x line. Both floating
tags receive conformance fixes, which change behaviour within a major and, from
1.8.1, ship as patches. Pin the exact tag to hold behaviour still. See
`docs/versioning.md`.

The image runs as root by default, matching `amazon/dynamodb-local`, so bind mounts on Linux work without `--user`. The canonical image lives at `ghcr.io/nubo-db/dynoxide`. Mirrors are pushed to `docker.io/nubodb/dynoxide` and `public.ecr.aws/nubo-db/dynoxide` on a best-effort basis. SLSA provenance and SBOM attestations are published to GHCR only, so pull from GHCR if you want to verify provenance.

If you override `CMD` to bind to a different port, set the healthcheck target with environment variables so the container's `HEALTHCHECK` follows:

```sh
docker run -e DYNOXIDE_HEALTHCHECK_PORT=9000 ghcr.io/nubo-db/dynoxide serve --port 9000
```

`DYNOXIDE_HEALTHCHECK_HOST` and `DYNOXIDE_HEALTHCHECK_PORT` are part of the documented public interface and won't be renamed in a patch or minor release.

The container probes itself every 250ms until it first reports healthy, then
every 30 seconds. Dynoxide boots in milliseconds, so the first quick probe is
normally the only one needed, and waiting on the healthcheck instead of polling
the port takes well under a second. The ten-second start period is headroom
for a loaded host; a healthy container doesn't use it. Needs Docker Engine 25.0
or newer. See [Testcontainers](testcontainers.md) for
how to wait on it from a test suite.

The first start against a `--db-path` file an earlier release wrote upgrades
the file before the server answers (see [Upgrading to 1.9.0](#upgrading-to-190)).
On a large file that can outlast the ten-second start period and then three
failed probes, 30 seconds apart. The container then
reports unhealthy, and a `depends_on` with `condition: service_healthy` or
`docker compose up --wait` gives up on it, though the upgrade carries on.
For that first start, give the container a longer start period, with
`docker run --health-start-period=10m` or in Compose:

```yaml
    healthcheck:
      test: ["CMD", "/usr/local/bin/dynoxide", "healthcheck"]
      start_period: 10m
      start_interval: 250ms
```

A container still reports healthy at its first passing probe, so a long
start period doesn't slow a quick start.

### Docker Compose

The image's own healthcheck is enough for `depends_on` to wait until Dynoxide
answers, so the service needs no `healthcheck` block of its own:

```yaml
services:
  dynamodb:
    image: ghcr.io/nubo-db/dynoxide
    ports:
      - "8000:8000"
    # To keep data between runs, uncomment both of these:
    # command: serve --host 0.0.0.0 --port 8000 --db-path /data/dynoxide.sqlite
    # volumes:
    #   - ./data:/data

  app:
    build: .
    environment:
      AWS_ENDPOINT_URL_DYNAMODB: http://dynamodb:8000
      AWS_REGION: us-east-1
      AWS_DEFAULT_REGION: us-east-1
      AWS_ACCESS_KEY_ID: dynoxide
      AWS_SECRET_ACCESS_KEY: dynoxide
    depends_on:
      dynamodb:
        condition: service_healthy
```

`docker compose up --wait` returns once the healthcheck passes.

### Verifying the image

Each release's image carries SLSA provenance and an SBOM on GHCR. To check an
image was built from this repository by its release workflow:

```sh
gh attestation verify oci://ghcr.io/nubo-db/dynoxide:<version> --owner nubo-db
```

[Verifying a release](RELEASING.md#verifying-a-release) covers the binaries
and npm packages too.

### Running as nonroot

To run as a nonroot uid instead:

```sh
docker run --rm -p 8000:8000 --user 65532:65532 ghcr.io/nubo-db/dynoxide
```

Persistent mode under nonroot needs a host-owned bind mount, since the in-image `/data` is owned by root:

```sh
docker run --rm -p 8000:8000 \
  --user "$(id -u):$(id -g)" \
  -v "$(pwd)/data:/data" \
  ghcr.io/nubo-db/dynoxide \
  serve --host 0.0.0.0 --port 8000 --db-path /data/dynoxide.sqlite
```

The default in-memory mode needs no flags whether root or nonroot. The uid 65532 is the well-known nonroot uid used by Google's distroless images; pick any uid you prefer with `--user <uid>:<gid>`.

### MCP over HTTP in Docker

The default image serves DynamoDB only. To also expose the [MCP](mcp.md) Streamable HTTP transport, override the command to start it on `0.0.0.0` and supply a bearer token. The token is **mandatory** for any non-loopback bind. Pass it in the `DYNOXIDE_MCP_AUTH_TOKEN` environment variable rather than with `--mcp-token`, which keeps it out of shell history and `ps`:

```sh
TOKEN=$(openssl rand -base64 24)

docker run --rm -p 8000:8000 -p 19280:19280 \
  -e DYNOXIDE_MCP_AUTH_TOKEN="$TOKEN" \
  ghcr.io/nubo-db/dynoxide \
  serve --host 0.0.0.0 --port 8000 \
        --mcp --mcp-host 0.0.0.0 --mcp-port 19280
```

DynamoDB is then reachable on `http://localhost:8000` and MCP on `http://localhost:19280/mcp`. Point an HTTP-transport MCP client at the latter with an `Authorization: Bearer <token>` header. See [MCP Server](mcp.md) for the client config shape.

A few things to know:

- **The token is not optional.** Omit it and the container exits immediately with `a non-loopback MCP bind requires an explicit token`. The default `docker run ghcr.io/nubo-db/dynoxide` stays DynamoDB-only because a token-less `0.0.0.0` MCP bind cannot boot.
- **Reaching MCP from another container** by service name (rather than `localhost`) needs that name added to the Host allowlist: `--mcp-allowed-host <name>` (e.g. `--mcp-allowed-host dynoxide`). The `-p`-mapped `localhost` access above needs nothing extra.
- **`--network host`** (Linux only) is an alternative to `-p`, but it bypasses Docker network isolation and binds MCP directly on the host's network interface, reachable from the LAN, not just the host. Prefer `-p` unless you specifically need host networking.

