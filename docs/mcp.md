# MCP Server

Dynoxide includes an [MCP](https://modelcontextprotocol.io) server that exposes DynamoDB operations as tools for coding agents (Claude Code, Cursor, etc.).

## stdio transport (default)

```sh
dynoxide mcp
dynoxide mcp --db-path data.db
```

## Streamable HTTP transport

```sh
dynoxide mcp --http --port 19280
```

The HTTP transport requires a bearer token on every request. On a loopback
bind with no token supplied, dynoxide generates one on first run and saves it
to a per-user config file (`~/.config/dynoxide/mcp-token` on Linux,
`~/Library/Application Support/dynoxide/mcp-token` on macOS). That first run
prints a ready-to-paste client snippet; later runs reuse the token silently.
Supply your own with `--token` or the `DYNOXIDE_MCP_AUTH_TOKEN` environment
variable (the flag wins if both are set).

| Flag | Purpose |
|------|---------|
| `--host <HOST>` | Bind address (default `127.0.0.1`). Non-loopback binds require an explicit token. |
| `--token <TOKEN>` / `DYNOXIDE_MCP_AUTH_TOKEN` | Use a fixed token instead of the persisted one. |
| `--allowed-host <HOST>` | Accept an additional `Host` header by name (repeatable); needed for non-loopback access by hostname. |
| `--no-auth` | Disable authentication. Loopback binds only; prints a warning. |

Use the environment variable or the persisted file rather than `--token` for
anything beyond one-shot debugging, because flag values leak into shell history
and `ps`. To rotate the token, delete the persisted file (or change
`DYNOXIDE_MCP_AUTH_TOKEN`) and restart. There's no rotation mechanism, by
design.

On the `serve` subcommand the equivalent flags are prefixed
(`--mcp-host`, `--mcp-token`, `--mcp-no-auth`, `--mcp-allowed-host`) because
`serve` already owns `--host`/`--port` for the DynamoDB server.

To run the HTTP transport from the container image, see
[MCP over HTTP in Docker](installation.md#mcp-over-http-in-docker).

### HTTP client configuration

Point an HTTP-transport MCP client at the endpoint and send the token in an
`Authorization` header:

```json
{
  "mcpServers": {
    "dynoxide": {
      "type": "http",
      "url": "http://127.0.0.1:19280/mcp",
      "headers": { "Authorization": "Bearer <TOKEN>" }
    }
  }
}
```

## Claude Code configuration

Add to your `mcp.json`:

```json
{
  "mcpServers": {
    "dynoxide": {
      "command": "dynoxide",
      "args": ["mcp"]
    }
  }
}
```

Or with a persistent database:

```json
{
  "mcpServers": {
    "dynoxide": {
      "command": "dynoxide",
      "args": ["mcp", "--db-path", "dev.db"]
    }
  }
}
```

With a OneTable data model for single-table designs:

```json
{
  "mcpServers": {
    "dynoxide": {
      "command": "dynoxide",
      "args": ["mcp", "--db-path", "dev.db", "--data-model", "onetable.json"]
    }
  }
}
```

## Available tools (55)

| Category | Tools |
|----------|-------|
| Tables | `list_tables`, `describe_table`, `create_table`, `delete_table`, `update_table` |
| Items | `get_item`, `put_item`, `update_item`, `delete_item` |
| Batch | `batch_get_item`, `batch_write_item`, `bulk_put_items` |
| Bulk put | `start_bulk_put_items`, `describe_bulk_operation`, `list_bulk_operations`, `cancel_bulk_operation` |
| Query | `query`, `scan` |
| Vector search | `search_vectors` |
| Transactions | `transact_get_items`, `transact_write_items` |
| PartiQL | `execute_partiql`, `batch_execute_partiql`, `execute_transaction_partiql` |
| TTL | `update_time_to_live`, `describe_time_to_live`, `sweep_ttl` |
| Tags | `tag_resource`, `untag_resource`, `list_tags_of_resource` |
| Streams | `list_streams`, `describe_stream`, `get_shard_iterator`, `get_records` |
| Contributor insights | `describe_contributor_insights`, `update_contributor_insights`, `list_contributor_insights` |
| Resource policies | `put_resource_policy`, `get_resource_policy`, `delete_resource_policy` |
| Backups | `create_backup`, `describe_backup`, `list_backups`, `delete_backup`, `restore_table_from_backup` |
| Point-in-time recovery | `describe_continuous_backups`, `update_continuous_backups`, `restore_table_to_point_in_time` |
| Account | `describe_limits`, `describe_endpoints` |
| Snapshots | `create_snapshot`, `restore_snapshot`, `list_snapshots`, `delete_snapshot` |
| Info | `get_database_info` |

`create_table` makes the table on demand when it is given neither
`billing_mode` nor `provisioned_throughput` and no index has a throughput
with units. An index throughput of 0 and 0, as an on-demand table's
describe gives, counts as none and is dropped. Given a
`provisioned_throughput`, the table is provisioned. When only an index has
units, the table is refused for its missing throughput. DynamoDB, and
Dynoxide's own API, refuse a CreateTable with neither.

`get_shard_iterator` takes `shard_iterator_type` `AT_TIMESTAMP` with
`timestamp`, in seconds since the epoch with a fraction, and starts at the
first record written at or after that time. It gives the same answers as
GetShardIterator over HTTP: see [Reading from a
time](streams.md#reading-from-a-time).

## Bulk put

`start_bulk_put_items` loads DynamoDB JSON or Ion files from the folder given
by `--s3-root` (or `DYNOXIDE_S3_ROOT`) into a table in the background, as
DynamoDB's StartBulkPutItems loads them from S3. It returns the operation
`IN_PROGRESS` at once; `describe_bulk_operation` shows its counts and final
status, `list_bulk_operations` lists the recent ones and
`cancel_bulk_operation` stops one. The two S3 configurations are JSON objects
in DynamoDB's member names:

```json
{
  "table_name": "Things",
  "input_s3_configuration": {"S3Bucket": "landing", "S3KeyPrefix": "exports/", "InputFormat": "DYNAMODB_JSON"},
  "output_s3_configuration": {"S3Bucket": "reports", "OutputType": ["ERROR"]}
}
```

`client_token` is optional here, and a new one is made when it's left out.
`--read-only` refuses `start_bulk_put_items` and `cancel_bulk_operation`.

`bulk_put_items` is a different tool: it writes up to 10,000 items given in
the call straight away, overwriting, with no stream records unless
`record_streams` is set. Use it for items
an agent already has, and `start_bulk_put_items` for files.
[Bulk put](bulk-put.md) covers the folder, the formats and the reports.

## Strict timing

By default a table is ready as soon as `create_table` returns and a GSI as soon as the `update_table` that adds it returns, so an agent can use either in its next call. Start the server with `--strict-timing`, or with `DYNOXIDE_STRICT_TIMING=1` in its environment, and both pass through DynamoDB's transient states instead, with the refusals DynamoDB gives meanwhile. That is for checking that code waits where it has to. The rest of this section applies only with the setting on.

A table from `create_table` is `CREATING` until `describe_table` has been called for it twice: the first call shows `status` `CREATING` and the second `ACTIVE`. Until then the item tools answer `Requested resource not found`, and `update_table` and `delete_table` answer `Table is being created: <name>`. After `delete_table`, the first `describe_table` shows the table `DELETING` and the second no longer finds it. A second `delete_table` in between answers `Table is being deleted: <name>`, and a `create_table` of the name answers `Table already exists: <name>`.

A GSI added through `update_table` is reported `CREATING`, and a `query` or `scan` of it answers `The table does not have the specified index: <name>` until `describe_table` has been called for the table twice. The first call shows the index with `index_status` `CREATING` and the table `UPDATING`, and the second shows both `ACTIVE`. Reads work from then on. Until that second call, no other GSI can be created or deleted, the new one can't be deleted, and `delete_table` answers `Cannot delete table while indexes are being created, updated, or deleted.` A GSI created as part of `create_table` is ready when its table is.

A change to a table's provisioned throughput is held in a similar way: a second one answers `Table IOPS are currently being updated`, and `delete_table` answers `Table: <name> is in the process of being updated.`, until `describe_table` has been called once.

Each wait also ends at the eighth other call about the table, so a refused call sent again gets through in the end, and a table that an item tool has been told is gone after `delete_table` is not found by `describe_table` either. Calling `describe_table` twice is the quickest way through. [Strict timing](compatibility-summary.md#strict-timing) in the compatibility summary lists every answer.

Two settings are limited by the clock, and no call lifts either limit. Like the waits above, these limits apply only with `--strict-timing`. `update_table` changes a table's class twice in 30 days and answers the third change with `Updates to TableClass are limited to 2 times in 30 day(s).` `update_time_to_live` turns time to live on or off once an hour, and answers a call inside the hour after a change that would turn it on or off again with `Time to live has been modified multiple times within a fixed interval`. A call that would change nothing is refused in any case, as `TimeToLive is already enabled` or `already disabled`. The times are stored with the table, so restarting the server doesn't clear them. A new table starts with none.

## Vector indexes

An agent can create a vector index and search it without a wire client. `create_table` takes `vector_indexes`, `update_table` takes `vector_index_updates` to add or remove one, `describe_table` reports them alongside the GSIs, and `search_vectors` runs the search.

An index added to a live table through `update_table` isn't searchable straight away. A `search_vectors` against it answers `Cannot search backfilling vector index: <name>`, and keeps answering that for a while after `describe_table` reports the index `ACTIVE`. Waiting for the status isn't enough: retry the search and treat the refusal as "not yet".

Two other limits apply while the index is being added:

- The table can't be dropped while the index reports `CREATING`. That lifts before the search refusal does, so a successful `delete_table` doesn't show that a search would have worked.
- Cancelling the index is refused for a short window first, and the refusal names the phase to retry in.

An index created as part of `create_table` is searchable at once and needs none of this.

The search is exact brute-force KNN over the whole index, so the top-k it returns is the true top-k. That's one of four ways vector search will never match AWS, and each of them can make a test pass here and fail there. `docs/compatibility-summary.md` sets all four out. `COSINE` and `EUCLIDEAN` score as distances, where a self match is 0; `DOT_PRODUCT` scores as a similarity and can be negative. The vector attribute is left out of results unless a projection expression names it, and then it comes back whatever the index projects, as it does on AWS. A table carrying a vector index has to be `PAY_PER_REQUEST`.

The tools are thin wrappers over the same engine the wire surface uses, so an agent sees the same behaviour and the same error text a DynamoDB client would. A tool's arguments arrive already parsed, so the order they were written in, and any name written twice, are lost. Where DynamoDB would report whichever of two faults was written first, a tool may report the other one.

## Consumed capacity

The tools that wrap a DynamoDB read or write take an optional `return_consumed_capacity`, with the values `ReturnConsumedCapacity` takes on the wire: `TOTAL`, `INDEXES` or `NONE`. That covers the item tools, `query`, `scan`, `search_vectors`, `batch_get_item`, `batch_write_item`, both transaction tools and the three PartiQL tools. Leaving it out is the same as `NONE`: the reply is unchanged. Any other value is refused with DynamoDB's validation error.

With `TOTAL` or `INDEXES` the reply gains a `ConsumedCapacity` key, spelt in PascalCase like the rest of the reply, holding the figures the DynamoDB API returns for the same request. `get_item` with `TOTAL`:

```json
{
  "Item": {"pk": {"S": "user#1"}, "email": {"S": "alice@example.com"}},
  "ConsumedCapacity": {"TableName": "Users", "CapacityUnits": 0.5}
}
```

`INDEXES` breaks the total down by table and index. A `put_item` on a table with one GSI:

```json
{
  "ConsumedCapacity": {
    "TableName": "Users",
    "CapacityUnits": 2.0,
    "Table": {"CapacityUnits": 1.0},
    "GlobalSecondaryIndexes": {"byEmail": {"CapacityUnits": 1.0}}
  }
}
```

The single-item tools, `query`, `scan` and `execute_partiql` return one object. The batch and transaction tools, `batch_execute_partiql` and `execute_transaction_partiql` return an array with one entry per table, as DynamoDB does: `"ConsumedCapacity": [{"TableName": "Users", "CapacityUnits": 0.5}]`. `search_vectors` reports `VectorSearchRequestBytes` rather than capacity units.

When `--max-items` caps a `query` or `scan`, the figure is for the capped read, because that is the read that ran. On `query`, `scan` and `search_vectors` the block counts towards `--max-size-bytes`, so a page that only just fitted can be refused once capacity is asked for.

## Item collection metrics

`put_item`, `update_item`, `delete_item`, `batch_write_item` and `transact_write_items` take an optional `return_item_collection_metrics`, with the values `ReturnItemCollectionMetrics` takes on the wire: `SIZE` or `NONE`. With `SIZE`, the reply to a write to a table that has a local secondary index gains an `ItemCollectionMetrics` key. On `batch_write_item` and `transact_write_items` it holds an entry for each item collection the call wrote to, grouped under the table's name:

```json
{
  "ItemCollectionMetrics": {
    "Orders": [{"ItemCollectionKey": {"pk": {"S": "user#1"}}, "SizeEstimateRangeGB": [0.0, 1.0]}]
  }
}
```

On `put_item`, `update_item` and `delete_item` it is the one item collection the write touched:

```json
{
  "ItemCollectionMetrics": {"ItemCollectionKey": {"pk": {"S": "user#1"}}, "SizeEstimateRangeGB": [0.0, 1.0]}
}
```

On `batch_write_item` a call with `SIZE` whose tables have no local secondary index gets `"ItemCollectionMetrics": {}`, as DynamoDB answers. Leaving it out is the same as `NONE`, and any other value is refused with DynamoDB's validation error.

## Failed conditions

`put_item`, `update_item`, `delete_item` and `execute_partiql` take an optional `return_values_on_condition_check_failure`, with the values `ReturnValuesOnConditionCheckFailure` takes on the wire: `ALL_OLD` or `NONE`. With `ALL_OLD`, a write whose condition fails comes back as a `ConditionalCheckFailedException` tool error that also carries the item the condition was evaluated against, under `item`:

```json
{
  "error_type": "ConditionalCheckFailedException",
  "message": "The conditional request failed",
  "retryable": false,
  "item": {"pk": {"S": "user#1"}, "version": {"N": "3"}}
}
```

On `execute_partiql` that covers an UPDATE or DELETE whose WHERE condition is false for an item that exists. Leaving the argument out is the same as `NONE`, and any other value is refused with DynamoDB's validation error.

## Logging

`--log quiet` suppresses the `MCP HTTP server listening on ...` line and the
`Loaded data model` line, on both transports and on `serve --mcp`. The warning
printed when authentication is disabled and the message showing a newly
generated token still print, as do errors.

```sh
dynoxide mcp --http --log quiet
```

## Safety options

```sh
# Read-only mode - rejects all write operations
dynoxide mcp --read-only --db-path prod-snapshot.db

# Limit query/scan results
dynoxide mcp --max-items 100 --max-size-bytes 65536
```

`dynoxide mcp --read-only` with `--db-path` opens the file read-only, so the
server changes nothing in it, the upgrade an open of a file from an earlier
release would run included. The file must already exist. On Windows it must
be on a drive letter: a network share (`\\server\share\...`) or a device path
is refused, as SQLite has no read-only form for one. A snapshot, or any other
copy made with `VACUUM INTO`, is read as it is. A file that needs
that upgrade before it can be read is refused with a message saying to open it
writable once, as a read-only file is; see the
[changelog](../CHANGELOG.md) for which files need it. Without `--db-path` the
read-only server runs on an empty in-memory database. `dynoxide serve --mcp
--mcp-read-only` and `dynoxide import --mcp --mcp-read-only` still open the
database writable, since the HTTP server or the import writes to it; only the
agent's tools are refused writes.

## Snapshots

The MCP server supports database snapshots for safe experimentation:

- `create_snapshot` - saves a point-in-time copy of the database
- `restore_snapshot` - rolls back to a previous snapshot
- `list_snapshots` - lists available snapshots
- Auto-snapshot before `delete_table` (last 10 kept automatically)

## Data Model Context

For single-table designs, raw DynamoDB metadata (`pk` is type `S`, `GSI1` exists) tells an agent almost nothing. The `--data-model` flag loads a [OneTable](https://doc.onetable.io/) schema so the agent sees entity names, key templates, GSI mappings, and type discriminator attributes.

```sh
dynoxide mcp --data-model schema.json
dynoxide mcp --data-model schema.json --db-path data.db
```

The data model is context-only - dynoxide does not validate writes against the schema. See [docs/mcp-data-model.md](mcp-data-model.md) for the full format reference, options, and examples.

## Serving an import

`dynoxide import --mcp` loads a DynamoDB export into memory and serves it over stdio, so an agent can work on a copy of real data that disappears with the process. With `--rules`, the data is anonymised on the way in and the run is gated on the result. If an original value reached the output, the import exits 3 before any server starts; `--accept-exposure` lets it serve anyway. `--mcp-read-only` applies here as it does to `dynoxide mcp --read-only`, so the copy can be served without letting the agent write to it. The [exit codes](import.md#exit-codes) section of the import docs sets out what counts as an exposure.

The agent does not see the import's stderr, so the server tells it instead. The instructions name the import and its counts, and `get_database_info` returns an `import` object with the counts of tables, items, lines skipped and items refused under `--continue-on-error`, every notice with its concern (`exposure` or `caution`), and whether exposures were accepted. Read it before treating the data as anonymised.
