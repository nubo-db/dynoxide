# Differences from DynamoDB

Dynoxide aims to answer every request the way DynamoDB does, and the
[conformance suite](https://paritysuite.org) measures how close it gets. This
page lists the places it knowingly doesn't, so you can tell a known difference
from a bug. The [compatibility summary](compatibility-summary.md) has the
detail behind each one.

## Operations it doesn't have

Dynoxide serves every DynamoDB operation that makes sense on one machine. The
rest are cloud infrastructure: global
tables and their replica auto scaling, Kinesis streaming, and table import
and export. Calling one returns `UnknownOperationException`. The
[full list](compatibility-summary.md#not-implemented) is in the compatibility
summary.

## Behaviour that differs because it's one process

- **Every read is strongly consistent.** SQLite is consistent anyway, so
  `ConsistentRead` doesn't change what a read returns, and you can't reproduce a
  stale, eventually consistent read. It is still checked and counted as
  DynamoDB does: a consistent read reports twice the read capacity, and a query
  or scan on a global secondary index refuses it.
- **Transactions never conflict.** There's no concurrent contention inside one
  process, so `TransactionConflictException` and
  `TransactionInProgressException` don't happen.
- **Streams have one shard.** `DescribeStream` returns a single shard, and its
  `ExclusiveStartShardId` and `Limit` are accepted and ignored.
- **Data isn't split by credentials or region.** DynamoDB Local keeps a
  separate database per access key and region unless you pass `-sharedDb`.
  Dynoxide has one database, so a table created under one set of credentials
  is visible under any other.
- **Signatures aren't checked.** SigV4 auth material has to be present and
  well formed, in the `Authorization` header or the query string, but any
  credentials are accepted.
- **Browser pages are answered from loopback origins only, unless you allow
  more.** DynamoDB answers a request from any origin, and so does DynamoDB
  Local, whose `-cors` option
  [defaults to `*`](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/DynamoDBLocal.UsageNotes.html).
  From 1.8.2, Dynoxide answers a request with an `Origin` header only when
  the origin is `http` or `https` on `localhost`, `127.0.0.1` or `[::1]`, and
  refuses any other with `403`. DynamoDB can answer every origin because it
  verifies every signature. Dynoxide doesn't, so the origin is all it has to
  tell your own page from any other page open in the browser.
  `--cors-allow-origin` adds origins, and `'*'` answers them all: see
  [Calling Dynoxide from a browser page](http-server.md#calling-dynoxide-from-a-browser-page).
  Requests with no `Origin`, which is what SDKs and the AWS CLI send, are
  unaffected.
- **A restore from a backup holds the database.** `RestoreTableFromBackup`
  writes the whole table, its items and its index entries in one write
  transaction, so nothing else writes to the database file until it has
  finished. Backups are kept in the same file, so a large one makes the file
  larger by about the size of its table.
- **Restore overrides mostly follow the documentation.** The billing mode,
  throughput and index overrides are applied as DynamoDB's API reference
  describes them and checked as CreateTable checks a table. Only the global
  index override has been compared with DynamoDB: an index may take another
  key schema and throughput, and is built on them, and another projection is
  refused in DynamoDB's words. A local index override follows the same rule
  without having been compared. The other refusals particular to a restore,
  an index override naming an index the backup doesn't have, a vector index
  given another attribute, dimension count, distance function, search schema
  or projection, and a `WarmThroughput` in a global index override, use
  Dynoxide's own wording. `SSESpecificationOverride` is accepted and has no
  effect.
- **Point-in-time recovery costs every write.** With it on for a table,
  each write to the table also writes the item as it was before into a
  journal in the database file, which took 20 to 25 µs longer a put in two
  measurements on one laptop. The journal grows with every write, by the
  item as it was, its key and about 120 bytes more, and rows older than the
  recovery period are removed only when `UpdateContinuousBackups` runs for
  the table, so it holds every write since the last such call. A point-in-time restore holds the database as a restore from
  a backup does. Times are read from the database's clock: set it back and
  a restore follows the order the writes were made in, holding every write
  up to the last one stamped at or before the time asked for. The journal is
  written by triggers that call a function only Dynoxide's own connections
  register, so a write to such a table from the `sqlite3` shell or any other
  SQLite tool fails with `no such function: dynoxide_journal_ms`.
- **A point-in-time restore takes the source's settings as they are now.**
  The restored table gets the source's indexes and throughput as they are
  when the restore runs, as the API reference's `RestoreTableToPointInTime`
  page says, not as they were at the time restored to, which the developer
  guide's page on restoring says.
- **Point-in-time restore details follow the documentation.**
  `UseLatestRestorableTime` restores to the latest restorable time
  reported, five minutes behind the clock, as the API reference describes
  it. A request naming the source by both `SourceTableArn` and
  `SourceTableName`, or by neither, is refused in Dynoxide's own words.
- **Some account and governance operations keep the setting and do nothing
  else.** Resource policies are stored with their revisions and enforced
  nowhere. Contributor Insights keeps its switch and publishes nothing, as
  there is no CloudWatch. DescribeLimits gives DynamoDB's default quotas, and
  nothing is held to them. DescribeEndpoints gives the address the request was
  sent to, where DynamoDB gives its regional endpoint, and `localhost` through
  the Rust API, the MCP tools and the wasm engine.

## Strict timing

DynamoDB takes time to create a table, delete one, build an index or apply a
change of throughput, and it reports a transient state and refuses some
requests until it has finished. By default Dynoxide finishes all of that inside
the request: a new table or index is ready as soon as the call returns, a
deleted table is gone at once, and an SDK table waiter returns on its first
poll.

That is on purpose. Local test code creates a table and uses it in the next
line, and DynamoDB Local makes the same choice unless it is started with
`-delayTransientStatuses`. What it means is that the default won't catch code
that uses a table or an index before DynamoDB would have it ready: a write
straight after `CreateTable` with no waiter, a `Query` of an index straight
after the `UpdateTable` that added it, or a `DeleteTable` while an index is
still building.

Start the server with `--strict-timing`, or set `DYNOXIDE_STRICT_TIMING=1`, to
get those states and refusals. In Rust it is
`Database::with_strict_timing(true)`, and the npm and Python packages take
`strictTiming: true` and `strict_timing=True`. Every row below needs the
setting on:

| With strict timing on | Lasts until | Meanwhile |
|---|---|---|
| A new table is `CREATING` | the table's second `DescribeTable` (a `DescribeStream` of its stream counts as one), the eighth other request about it, or a tag, time to live or stream read request | `UpdateTable` and `DeleteTable` are refused, item reads and writes answer as for a table that isn't there, and its stream is `ENABLING` |
| A deleted table is `DELETING` | its second `DescribeTable`, the eighth `DeleteTable` after it, or any other request about it, which no longer finds it | another `DeleteTable` is refused, and so is a `CreateTable` of the name. The data is already gone |
| A global secondary index added by `UpdateTable` is `CREATING`, and its table `UPDATING` | the table's second `DescribeTable`, or the eighth other request about it | reads of the index, another index change and `DeleteTable` are refused |
| A table whose provisioned throughput was changed stays `UPDATING` | the table's next `DescribeTable`, or the eighth other request about it | another change of its throughput is refused, and so is `DeleteTable` |
| A table's class has changed twice | 30 days after the earlier change, on the database's clock | a third change is refused |
| A table restored from a backup is `CREATING`, with `RestoreInProgress` | the table's second `DescribeTable`, or the eighth other request about it | as for a new table, and another restore to its name is refused with `TableInUseException`, another restore from its backup and `DeleteBackup` of its backup with `BackupInUseException`, and `CreateBackup` of it with `TableNotFoundException` |
| A table restored to a point in time is `CREATING`, with `RestoreInProgress` | the table's second `DescribeTable`, or the eighth other request about it | as for a new table, and another point-in-time restore to its name is refused with `TableInUseException`, and `UpdateContinuousBackups` and `DescribeContinuousBackups` of it with `TableNotFoundException` |
| A table's time to live has been turned on or off | an hour later, on the database's clock | another call to turn it on or off is refused |

Even with the setting on, this isn't DynamoDB's timing:

- **A state ends after a number of requests about its table, never after a
  delay.** A request retried without a `DescribeTable` is refused seven times
  and taken the eighth. An SDK table waiter does the describing. It returns on
  its second poll, so each state costs one poll interval: 20 seconds by default
  in boto3 and the AWS SDK for JavaScript, unless you give the waiter a shorter
  delay. Once a request has been answered as though a state is over, nothing
  reports it again.
- **The states are kept in memory.** A restart ends them all, and a second
  process on the same database file doesn't see them.
- **Some answers weren't captured from DynamoDB** and are left as they are with
  the setting off. The compatibility summary's
  [Strict timing](compatibility-summary.md#strict-timing) section marks each
  one, and gives every refusal's code and message.
- **The wasm engine turns it on per session**, with `strictTiming: true` on
  `new EngineClient()` or in the `open` payload ([wasm.md](wasm.md)). Its
  states end with the Worker, as a restart ends them on the native build.

## Small differences in edge cases

- **Number arithmetic** uses arbitrary-precision decimals, which may differ from
  DynamoDB's own implementation at extreme edge cases.
- **Two PartiQL refusals in one statement**: a statement can have both an
  operand of the wrong type for its operator and something refused while the
  statement is read. Dynoxide reports the second and DynamoDB the first.
- **Map order in an error that echoes a too-long request back** can differ for
  entries that land in the same hash bucket.

The compatibility summary's
[Known Remaining Limitations](compatibility-summary.md#known-remaining-limitations)
has each of these in full.

## Vector search

- **Results are exact.** Dynoxide returns the nearest vectors, where AWS
  returns approximately the nearest.
- **Ties are always ordered the same way**, where AWS may order equal scores
  differently between requests.
- **Index creation** goes through the same states as on AWS, but not in
  anything like AWS's time.
- **`VectorSearchRequestBytes`** follows AWS's formula, but one part of it is
  Dynoxide's own number. What each result adds follows AWS's, and so does
  the 1,024-byte floor. Every search also carries a part that grows with
  the index's dimensions, which AWS doesn't repeat between identical calls.
  Dynoxide fixes it at 28 bytes per dimension, so an absolute figure above
  the floor won't match AWS's, while the difference between two searches of
  one index will.

[Four things about vector search that will never match AWS](compatibility-summary.md#four-things-about-vector-search-that-will-never-match-aws)
has the detail.

## Bulk put

- **The input comes from a local folder, not S3.** Start Dynoxide with
  `--s3-root <folder>`, and bucket `b` is the folder `b` inside it. Symbolic
  links, paths with a part starting with `.` and names that aren't valid
  UTF-8 are skipped, and on a case-insensitive file system two buckets whose
  names differ only in case share a folder.
- **Nothing is throttled.** `MaxWriteRequestUnits` and `PerformanceTier` are
  checked and echoed, and an operation runs as fast as the machine writes,
  with no time limit.
- **Reports are written unencrypted,** whatever `S3SseAlgorithm` says, and
  `S3BucketOwner` isn't compared with anything.
- **An index added during a run ends it, however late.** DynamoDB was
  captured failing an operation for a GSI added before any item was written.
- **A process that stops leaves its operations `FAILED`** with
  `InternalServerError`, once a 60-second lease runs out. DynamoDB has no
  equivalent.

[Bulk put](bulk-put.md#differences-from-dynamodb) lists the rest, including
the failures and messages that are Dynoxide's own.

## Where AWS itself isn't consistent

Some answers vary between AWS regions, or between two hosts in the same
region. For these Dynoxide picks one answer and keeps to it, so a test
shouldn't depend on either:

- **`LastEvaluatedKey` on a page that ends exactly at the last item.** Page
  until `LastEvaluatedKey` is absent, and treat an empty page as the end.
- **How a refused key schema is printed in an error message.** Match the
  constraint text, not the list.

[Where AWS answers the same request differently](compatibility-summary.md#where-aws-answers-the-same-request-differently)
has the captures behind each one.

## Behaviour that has changed between Dynoxide versions

When a release brings an answer closer to DynamoDB's, a test that asserted the
old answer can start failing. The compatibility summary lists these
[by version](compatibility-summary.md#behaviour-changes-by-version).
