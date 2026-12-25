# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Behaviour changes

- **The MCP `query` and `scan` tools refuse some `consistent_read` values they
  used to ignore**, as the HTTP operations do. `consistent_read: true` on a
  global secondary index is refused with `Consistent reads are not supported
  on global secondary indexes`, and a value that isn't a boolean, such as
  `"yes"`, with `SerializationException`. Both reads used to succeed. The
  `put_item`, `update_item` and `delete_item` tools now refuse a
  `return_item_collection_metrics` other than `SIZE` or `NONE` with
  DynamoDB's validation error. (#345)

### Fixed

- **The `put_item`, `update_item` and `delete_item` MCP tools take
  `return_item_collection_metrics`, and `query` and `scan` take
  `consistent_read`.** The tools accepted both arguments and ignored them, so
  `SIZE` returned no `ItemCollectionMetrics` on a table with a local secondary
  index, and `consistent_read: true` reported the eventually consistent
  capacity. (#345)
- **A `Query` on an index refuses an empty string or binary in one of the
  index's key attributes in `ExclusiveStartKey`** with the empty key-value
  message, as it already did for the table's keys: `One or more parameter
  values are not valid. The AttributeValue for a key attribute cannot contain
  an empty string value. Key: gpk`, or `an empty binary value` for a binary
  key. It used to answer `The provided starting key is outside query
  boundaries based on provided conditions`. When a table key and an index key
  are both empty, the table key is named. (#233)
- **A write made while another process sharing the database file adds or
  drops an index works from the table as it now is.** `PutItem`,
  `UpdateItem`, `DeleteItem` and `BatchWriteItem` looked the table up before
  their write transaction and wrote to the indexes the table had then, so an
  item written as another process's `UpdateTable` added a global secondary
  index could be left out of it until the item was written again, and a
  deleted item could stay in it. They now read the table again once the
  transaction is open, and write to the indexes it has. `UpdateTimeToLive`
  checks the setting again there too, so two processes can no longer turn
  time to live on for different attributes at once. (#380)

## [1.9.1] - 2026-12-09

The crate moves to `dynoxide-rs` 5.0.1. Its only change is a higher minimum
`serde_json`, so it's a patch. Everything else a user installs carries 1.9.1.

### Security

- **One crafted request could crash the HTTP server**
  ([GHSA-6qwp-pf5q-m4x4](https://github.com/nubo-db/dynoxide/security/advisories/GHSA-6qwp-pf5q-m4x4),
  Moderate). `serde_json` before 1.0.157 could overflow the stack on a request
  body built to get round its nesting limit
  ([RUSTSEC-2026-0650](https://rustsec.org/advisories/RUSTSEC-2026-0650)).
  Dynoxide parses every request body with it, so a single request to the
  DynamoDB listener, with any credentials or none, aborted the whole process.
  The MCP listener was open to the same request only when started with
  `--mcp-no-auth`; with its token check on, a request without the token is
  refused before its body is read. Every release tested from 0.9.6 to 1.9.0
  crashes, and every earlier crate version (`dynoxide-rs` 0.9.5 to 5.0.0)
  allows an affected `serde_json`. Dynoxide now requires `serde_json`
  1.0.157, which also fixes
  [RUSTSEC-2026-0649](https://rustsec.org/advisories/RUSTSEC-2026-0649) and
  [RUSTSEC-2026-0659](https://rustsec.org/advisories/RUSTSEC-2026-0659).
  There are no back-ports, so from an older line move to 1.9.1, or to crate
  5.0.1. A Rust project that embeds the engine gets the fix from
  `cargo update -p serde_json` too.
- **Which releases get security fixes is now written down.**
  [SECURITY.md](SECURITY.md#supported-versions) says fixes go to the latest
  minor line only, with no back-ports to older lines.

## [1.9.0] - 2026-12-04

The first writable open by this release moves a database to schema version
18, which 1.3.0 to 1.8.x refuse, copies its secondary index tables and writes
every item again, which takes a while on a large file. Stop every other process using the file before
you upgrade. See the second entry under Behaviour changes. The crate moves to
`dynoxide-rs` 5.0.0: see Breaking (Rust API).

The product takes a minor for its new operations. Each behaviour change is a
conformance fix that cites the DynamoDB answer it matches, directly or by
inference from a captured case of the same rule, or a fix to Dynoxide's own
tools, and the schema upgrade follows 1.3.0's and 1.7.0's, which also took
minors. [versioning.md](docs/versioning.md) has the rules.

### Behaviour changes

- **Table and index names that differ only in case are accepted and kept
  apart.** CreateTable `users` beside an existing `Users` now makes a second
  table with items of its own, as DynamoDB does, where 1.8.1 refused it with
  `ResourceInUseException`. GSIs, LSIs and vector indexes whose names differ
  only in case, such as `byG` and `BYG`, can sit on one table, whether created
  together in CreateTable or one at a time through UpdateTable, and each holds
  its own entries. Index names are compared exactly, so a Query naming `byg`
  on a table with only `byG` is refused with `The table does not have the
  specified index: byg`. Captured against eu-west-2 on 29 November 2026.
  Table names matching one of Dynoxide's own tables (`_tables`, `_config`,
  `_stream_records`) in any case, and names starting `sqlite_`, are valid
  DynamoDB names, and Dynoxide no longer refuses them either.
  ([#366](https://github.com/nubo-db/dynoxide/issues/366))

  Each table and index created from this release is stored in an SQLite table
  whose name is built from its DynamoDB name (`t::` followed by the name in
  hex), and `_tables` records it. Tables and indexes created by earlier
  releases keep the SQLite names they have.

  When several processes share a file, each reads a table's details again
  once another has written to the file. An item read or write whose details
  another process makes stale between its read of them and its use, by
  deleting or recreating the table, can get `ResourceNotFoundException`, and
  the next request sees the table as it now is. A single-item request that
  gets it changes nothing, and neither does the item of a batch that gets it,
  but a BatchWriteItem may already have written its items for other tables in
  the request. DeleteTable and UpdateTable read the table's details again
  under the write lock. DeleteTable deletes the table as it now is, after
  checking deletion protection and vector indexes still being created
  against those details. UpdateTable goes ahead only if the table's id, keys,
  attribute definitions, indexes and stored names are unchanged, and
  otherwise gets `ResourceInUseException`, which the SDKs retry. Both get
  `ResourceNotFoundException` only when the table has gone.

- **Database files move to schema version 18 on their first writable open,
  which copies their secondary index tables and writes every item again.**
  1.3.0 to 1.8.x refuse a file once this release has opened it, and leave it
  as it is. A healthy file gains two columns in `_tables` and two tables:
  `_dynoxide::streams`, which records each table's stream (see the entry on
  disabled streams below), and `_dynoxide::restore_journal`, which holds what
  a point-in-time restore undoes and is empty until point-in-time recovery is
  turned on for a table. `_stream_records` gains an index on the table name
  and sequence number, and a `created_at_ms` column holding each new
  record's write time in milliseconds; a record already there is left
  without one. That step took about half a second on a file of 1,000,000
  stream records and grew it by 24 MB, from 373 MB to 397 MB. Each index row now stores the digest it is
  ordered by among rows sharing its index key, and the digest of its
  partition key (see the entries on rows sharing an index key and on Scan
  order below), so the open also copies every GSI and LSI table an earlier
  release made into a table keyed on the first and holding the second. Each
  item is then written again with the whole digest of its partition key,
  where earlier releases stored its first six hex digits, and each table,
  GSI and LSI gets an index in the order a Scan reads it. An item and an
  index row keep every other column as they were. The
  one exception is a multi-attribute GSI in a file recorded below schema
  version 10, which that version's own step rebuilds first, as it has since
  1.3.0. A file with a table that a CreateTable before 1.8.1 left listed
  without a table of its own gets new, empty tables for it: the items written
  to it back then went into the table whose name it collided with, and stay
  there, because they can't be told apart from that table's own. Two indexes
  whose names differ only in case and shared one SQLite table before 1.8.1
  are each rebuilt from the base table.
  [installation.md](docs/installation.md#upgrading-to-190) has the upgrade
  steps.
  - **Stop every other process using the file first.** An earlier release
    still running on the file once this one has opened it fails every write
    that puts an entry into a secondary index, with a raw SQLite error. An
    index it creates there is in the old layout, and this release can't read
    it until its next start, which copies it. An item it writes keeps the
    shorter key digest, and a Scan can return that item out of DynamoDB's
    order. Once this release turns point-in-time recovery on for a table, an
    earlier release still running on the file fails every write to that
    table with SQLite's `no such function: dynoxide_journal_ms`, and writes
    nothing.
  - **The first open can take a while.** Each index is copied in a
    transaction of its own, and each table's items are written again in
    another. On one laptop that took about 3 seconds for a 255 MB file
    holding 200,000 items with a GSI and an LSI, and longer on a busy
    machine. The server answers nothing until it is done. It prints
    a line to stderr that starts `Dynoxide is upgrading this database` before
    the steps from schema version 10 on, which a file recorded below version
    10 runs only after its older steps, and one that starts `Dynoxide
    finished upgrading this database` at the end, with the time taken, the
    number of index tables and rows it copied and the number of items it
    wrote again.
  - **The npm and Python launchers wait for it.** `start()` stops counting
    `readyTimeoutMs` (`ready_timeout` in Python) when it sees the first of
    those lines, and waits for the server to be ready or to exit. A launcher
    that doesn't know the line, such as an earlier version of either package,
    still stops the server at its timeout. `docs/launcher.md` has the rule
    for other launchers, as launcher contract 3.
  - **An upgrade that is stopped carries on at the next open.** Whether the
    process is killed, stopped by a launcher or fails, every index table is
    left whole, in the old layout or the new, and the next open copies the
    ones still in the old. Only the index being copied at the time is done
    again. Each table's items are written again whole or not at all, and the
    next open carries on from the first table not yet done.
  - **It needs room.** At its peak the copy takes free space of about 3.1
    times the size of the largest index, beside the database: 289 MB for a
    255 MB file whose two indexes are 95 MB each, with 200,000 rows. It also
    writes temporary files of about 207 bytes for each row of that index
    between them, wherever SQLite keeps temporary files (the directory
    `SQLITE_TMPDIR` or `TMPDIR` names, or else the system's temporary
    directory). Writing a table's items again takes free space of about 1.7
    times the size of the table, 106 MB for that file's table of 66 MB, and
    temporary files of about 75 bytes for each item. Builds with encryption
    keep those temporary files in memory instead (SQLCipher is built with
    `SQLITE_TEMP_STORE=2`), so there the copy needs about 207 bytes of memory
    for each row of the largest index, 41 MB for 200,000 rows, on top of what
    the process already uses. A process killed for running out of memory
    leaves that index in the old layout, and the next open copies it again
    and needs the same memory. The database ends up larger than it began,
    412 MB in that case, part of the difference being free pages that later
    writes reuse. If either place fills, the open fails with an error that
    names the index or table it was working on and the room it needs in
    each, and the `-wal` file can stay at the size of that index or table
    until the next open.
  - **It is one way.** Dynoxide 1.3.0 to 1.8.x read no further than version
    12 and refuse the file afterwards, so copy it first if you might go back.
    The open records versions 13 and 14 before it copies any index, so they
    refuse a file whose upgrade was stopped part way too, with one exception:
    a file recorded below version 10 that has a GSI keyed on more than one
    attribute. The step to version 10 remakes that index in this release's
    layout, so if the open stops before it records version 13, those
    releases open the file and fail every write that puts an entry into that
    index, until this release opens it again. Releases before 1.3.0 don't
    check the version: they open the file, and then fail every write that
    puts an entry into a secondary index, so they must not open it.
  - **A read-only database may need one writable open.** See the next
    entry.

- **A read-only open of a file an earlier release wrote is refused when the
  upgrade has something to change.** That is any file holding an item, since
  every item an earlier release wrote needs its key digest written in full,
  as well as one with a secondary index an earlier release made, one with a
  table that has or had a stream, and one damaged by a CreateTable before
  1.8.1. The open leaves the file as it was and says to open it writable once
  to upgrade it, with its `-wal` and `-shm` files writable too, naming the
  tables whose indexes need copying or whose items need writing again. After
  that it opens read-only as it is. A healthy file with no item, no stream
  and no secondary index an earlier release made opens read-only as it is
  from the start, if 1.5.0 or later last opened it writable. One that only an
  earlier release has opened writable is refused whatever it holds, since the
  upgrade must first add a column to it, and the refusal says to open it
  writable once in the same way. A file shipped read-only, such as one bundled with an app
  or kept as a CI fixture, needs that writable open before it is used with
  this release.

- **`dynoxide mcp --read-only --db-path` opens the file read-only.** It used
  to open it writable and refuse only the agent's write tools, so the server
  upgraded a file from an earlier release on its way in. It now changes
  nothing in the file, so a file the upgrade has something to change in is
  refused as the entry above describes, and needs one writable open, for
  example `dynoxide serve --db-path` stopped once it is ready. The file must
  exist: a path with no file is refused rather than made into an empty
  database. On Windows a path on a network share or a device is refused too.
  `serve --mcp-read-only` and `import --mcp --mcp-read-only` open
  the database writable as before.

- **Rows that share a secondary index key come back in the order recorded
  from DynamoDB.** A Query or Scan of a local or global secondary index, and
  a PartiQL SELECT qualified by one, used to return rows with the same index
  key in table key order. DynamoDB doesn't. In every read recorded from it,
  such rows ascend by `MD5("Outliers" + key bytes)`, where the key bytes are
  those of the table's key attributes that aren't part of the index key,
  partition key first, and a descending read is the exact reverse. Dynoxide
  now orders them by that digest, and `Limit`, `LastEvaluatedKey`,
  `ExclusiveStartKey` and `NextToken` page through such a group in that
  order. The rule reproduces every recorded read. That doesn't make it
  DynamoDB's own rule: a shorter prefix of the same digest fits the
  recordings equally well.

  Recorded on DynamoDB in eu-west-2 and us-east-1 from 3 to 12 November 2026
  and in eu-west-2 on 15 August 2026, with ASCII string keys on a table with
  a partition key and a sort key: a local index by Query and by PartiQL
  SELECT in both directions, and a global index that shares no attribute with
  the table key by Query in both directions, by an ascending PartiQL SELECT
  and, for one with no sort key, by Scan. One recorded pair of rows of a
  global index whose sort key is the table's fits the rule, and fits plain
  table key order as well.

  The rest follows the same rule with no recording behind it: a global index
  keyed on the table's partition key, an index on a table with no sort key,
  number and binary keys, string keys outside ASCII, a Scan of a local index
  or of a global index that has a sort key, and a descending PartiQL read of
  a global index. Two table keys whose bytes run together into the same bytes
  (`ab` + `c` and `a` + `bc`) share a digest, and such rows fall back to
  table key order. That wasn't recorded either.

  A `NextToken` or `LastEvaluatedKey` issued by an earlier release is still
  accepted, but a walk begun before the upgrade and carried on after it can
  skip or repeat rows, because its two halves follow different orders. That
  goes for any Scan, and any PartiQL SELECT that reads a whole table or
  index, anywhere in the table, since those now follow DynamoDB's digest
  order (next entry), and for an index Query inside a group sharing an index
  key. A parallel Scan's `ExclusiveStartKey` from before the upgrade can
  also be refused as belonging to another segment. Start such walks again
  after upgrading.
  ([#285](https://github.com/nubo-db/dynoxide/issues/285))
- **A Scan returns rows in DynamoDB's order, and a parallel Scan splits them
  into DynamoDB's segments.** A Scan of a table, a GSI or an LSI, and a
  PartiQL SELECT that reads a whole table or index, used to return rows in
  key order. DynamoDB orders them by `MD5("Outliers" + key bytes)` of the
  partition key it reads by, then by sort key, then, on an index, as rows
  sharing an index key are ordered in the entry above. A GSI is read by its
  own partition key and an LSI by the table's. A partition key of two or
  more attributes gives, for each attribute in key order, its length in
  bytes as a 4-byte big-endian number and then its bytes. Dynoxide now
  returns rows in that order, and `Limit`, `LastEvaluatedKey`,
  `ExclusiveStartKey` and `NextToken` page through it. A Scan given the key
  of an item that has since been deleted carries on from where that item
  was.
  - **Segments.** Segment `s` of `N` holds the rows whose digest, read as a
    128-bit number, lies from `s * floor((2^128 - 1) / N)` up to the next
    segment's start, the last segment running to the top. Rows used to be
    placed by a hash of a shorter digest, so the same row could be in a
    different segment from DynamoDB's.
  - **A parallel Scan of a GSI or an LSI refuses an `ExclusiveStartKey` from
    another segment**, as a table Scan already did, with the same message.
  - **Captured** in eu-west-2 and us-east-1 on 6 November 2026, the same in
    both regions, with string keys: the order of a 46-item table, by Scan
    and by PartiQL, and the rows of each of its four segments; a 60-item
    table's order by Scan, its GSI's by Scan and PartiQL and its LSI's by
    Scan, and the four segments of the GSI and the LSI; the four segments of
    a 300-item GSI; a GSI keyed on a string and a number, in order and in
    four segments; and the refusal of a start key from another segment, on
    a table, a GSI and an LSI.
  - **Not captured, and following the same rule:** a PartiQL read of a whole
    LSI, a number or binary partition key of a table, and string keys
    outside ASCII.
  - **Not changed:** a whole Scan of an on-demand GSI is still charged on
    the rows it read, rounded once. DynamoDB charged one as the sum of four
    partitions, as it charges a table: 2.0 on the 60-item table, where
    Dynoxide charges 0.5, and 38.5 on the 300-item one, where Dynoxide
    charges 37.5. A whole Scan of an LSI is charged by partition already.
  - Internal walks, such as a new index's backfill and the time to live
    sweep, still read in key order.
  - **What it costs a write.** Each table, GSI and LSI keeps an index in the
    order a Scan reads it, which every write keeps up to date. To win most of
    that back, a connection now prepares the statements that put, get and
    delete an item once and keeps them. Counted in instructions by the
    repository's benchmarks, against the same operations just before this
    change, on a connection that has already written: a PutItem of a 1 KB
    item costs 19% less and one of 50 KB 3% less, a GetItem 12% less, an
    UpdateItem 7% less, a DeleteItem 1% more and a batch of 25 PartiQL
    inserts 28% less. The first use of each kept statement on a new
    connection costs more, as it is prepared then: there a PutItem of a 1 KB
    item costs 25% more, a PutItem to a table with a vector index 20% more
    and a DeleteItem 2 to 6% more. A Query or Scan costs within 1% of what
    it did. A test run shaped like a typical CI suite, which creates tables
    one after another, makes a few requests on each and deletes it, runs 10%
    fewer instructions than before, or 2.5% fewer when each table has a GSI.
    A connection keeps up to 128 statements, so a run with 24 tables in use
    at once keeps every table's statements rather than evicting one table's
    to prepare another's. The first request of each kind on a new table
    still pays to prepare its statement.
- **A Query or Scan page cut by the 1 MB limit ends on the item that takes it
  to 1 MB.** The page used to stop one item short while `ScannedCount` still
  counted that item, so an unfiltered page reported a `ScannedCount` one above
  its `Count` and the counts summed over every page came to more than the
  items read. The item that brings the data read to 1,048,576 bytes or more is
  now the last on the page, as on DynamoDB: it is returned, counted once,
  charged for in `ConsumedCapacity`, and its key is the `LastEvaluatedKey`.
  Twenty-five items of 51,217 bytes give a first page of 21 where they gave
  20. A filter, a projection and `Select: COUNT` leave the cut where it is,
  and a global secondary index projecting every attribute pages as its table
  does. A Scan whose last item is the one that reached 1 MB returns a
  `LastEvaluatedKey` and the next Scan comes back empty, as DynamoDB's does. A
  Query in that position returns none: DynamoDB gives both answers there, and
  [the compatibility summary](docs/compatibility-summary.md#where-aws-answers-the-same-request-differently)
  has the captures. Captured in eu-west-2 and us-west-2 on 2026-11-29. Three
  things follow the same rule without a capture of their own: the exact byte
  on a Scan, a page cut on a local secondary index, and the capacity charged
  for a Scan page cut by size. A Query of a local secondary index with
  `Select: ALL_ATTRIBUTES` also stops charging for the row behind the page.
  (#347)
- **A condition or filter is checked for operands DynamoDB refuses, whatever
  the table holds.** Dynoxide used to run these requests. They are now a
  `ValidationException`, in a `ConditionExpression` on PutItem, UpdateItem,
  DeleteItem and each TransactWriteItems action, and in a `FilterExpression`
  on Query and Scan:
  - `<`, `<=`, `>`, `>=` or `BETWEEN` with a value that has no order (a
    boolean, null, list, map or set): `Incorrect operand type for operator or
    function; operator or function: <, operand type: BOOL`;
  - a comparison, `begins_with`, `contains` or `attribute_type` whose operands
    are the same attribute, such as `a = a`: `The first operand must be
    distinct from the remaining operands for this operator or function;
    operator: =, first operand: [a]`;
  - `attribute_type` with a type name DynamoDB doesn't have, such as
    `STRING`: `Invalid attribute type name found; type: STRING, valid types:
    {S,SS,N,NS,B,BS,BOOL,NULL,L,M}`;
  - on Query and Scan, `BETWEEN` bounds of two different types or with the
    lower above the upper, which the write operations already refused.

  Captured on DynamoDB in eu-west-2 on 2026-11-29, each in a request with
  nothing else wrong: the operand type on all nine of those, with every
  comparison and kind of value on PutItem and fewer on the others; the repeated
  operand on DeleteItem and in a Scan filter; the type name on DeleteItem, in
  a Query filter and on a transaction's ConditionCheck; `BETWEEN` bounds the
  wrong way round in a Query and a Scan filter, and of two types in a Scan
  filter. Each rule on the other operations is inferred from those, and so is
  the repeated operand's message for a path ending in a list index
  (`first operand: [l, [0]]`).

  Inside a transaction these are a request-level `ValidationException`. That
  was captured for the operand type and the type name. It is inferred for the
  repeated operand, and for three conditions that used to cancel the
  transaction as a failed condition and now get the same answer: `BETWEEN`
  bounds of two types or the wrong way round, and `begins_with` with a value
  that is no string.

  Nothing captured says which fault DynamoDB reports when a request has one
  of these and another besides. Dynoxide reports the other, as it did before:
  an undefined `#name` or `:value`, a missing table, a key that doesn't fit
  the schema, a bad starting key, an update refused after its condition has
  held, an action that cancels a transaction with a `ValidationError` reason.
  One of these checks refuses only a request that would otherwise have run,
  whether or not there is an item to evaluate.
- **Function names in a condition are matched as written.** `Size(a)` or
  `BEGINS_WITH(a, :v)` used to be read as `size` and `begins_with`. They are
  now refused with `Invalid function name; function: Size`. Captured for
  `Size` and `SIZE` on the left of a comparison in a Scan `FilterExpression`,
  in eu-west-2 on 2026-11-29. The other functions, the other operations and a
  `KeyConditionExpression` are inferred from it. Which fault DynamoDB
  reports when a condition has a wrongly cased name and another fault was
  not captured, so the name is looked at only once everything checked before
  this rule has passed: `BEGINS_WITH(sk, :n)` with a number in a key
  condition is still refused for the number's type. A SearchVectors
  `SearchConditionExpression` refuses `begins_with`, `contains`,
  `attribute_type` and `size` whatever case they are written in, and names
  them in lower case, so `Size(a) > :v` is refused as `size`. The two
  existence functions, which it allows, are held to the rule:
  `ATTRIBUTE_EXISTS(a)` is refused with `Invalid function name; function:
  ATTRIBUTE_EXISTS` once the index's own rules have passed. That is
  inferred too.
- **A condition or filter is held to 300 operators and an `IN` to 100
  operands.** One with more used to run. It is now refused with `The
  expression contains too many operators; operator count: 301` or `The IN
  operator is provided with too many operands; number of operands: 101`. An
  `IN` counts as one operator however many operands it has. Captured in
  eu-west-2 on 2026-11-29: a Scan `FilterExpression` of `#a = :v` comparisons
  joined by `AND` runs with 150 of them and is refused with 151, the same
  when the last is an `IN` of 100 operands; and a Query `FilterExpression`
  runs an `IN` of 100 and refuses one of 101. Both limits on every other
  operation, and what `NOT`, `OR`, `BETWEEN` and each function count, are
  taken from DynamoDB's documentation and were not captured. The
  documentation gives the 300 for an `UpdateExpression` too, and Dynoxide
  does not apply it to one. PartiQL's limits are unchanged. An import rule's
  `match` is read by the same parser, so both limits apply to it too, and it
  gets the operand checks and the function names above. A SearchVectors
  `SearchConditionExpression` has limits of its own, captured on 2 December
  2026 and described in the SearchVectors entry below. An import rule
  whose `match` has `BETWEEN` bounds it refuses no longer puts `Invalid ConditionExpression: ` in front
  of the reason.
- **A legacy `ScanFilter` or `QueryFilter` with `BETWEEN` bounds the wrong way
  round is refused.** It used to match nothing. The message is `One or more
  parameter values were invalid: The BETWEEN condition was provided a range
  where the lower bound is greater than the upper bound`. Captured for a
  `ScanFilter` of one condition with binary bounds, in eu-west-2 on
  2026-11-29. String and number bounds, a `QueryFilter` and a filter of
  several conditions are inferred from it.
- **A Query with an empty `AttributesToGet` is refused.** It used to return
  each item with no attributes. The message is `1 validation error detected:
  Value at 'AttributesToGet' failed to satisfy constraint: Member must have
  length greater than or equal to 1`. Captured on a Query of a global
  secondary index through `KeyConditions`, in eu-west-2 on 2026-11-29, in a
  request with nothing else wrong. A Query of the table is inferred. Where it
  comes among a request's other faults was not captured, so the list is
  checked only once the request has passed every check it had before, and a
  request with another fault besides is answered for that fault, as it was.
- **A transaction's Delete or ConditionCheck with a condition over 4,096
  bytes is answered by how deep its key nests.** To 31 levels it is refused
  for the condition's size, with no figure, as before. From 32 to 60 levels
  it is refused for the key's depth (`Nesting Levels have exceeded supported
  limits: ...`), where Dynoxide reported the size. From 61 levels it is
  refused with the size and its figure, `... size; expression size: 4097`,
  where Dynoxide left the figure out. Captured in eu-west-2 and us-west-2 on
  2026-12-01, with the same answers in both, for a table that doesn't exist
  and a key holding a string inside N maps: on a Delete at N = 0, 1, 31 to
  34, 40, 50, 55 to 65, 70, 80, 90, 99 and 100, and on a ConditionCheck at
  0, 1, 31, 32, 33 and 100. The switch at 61 levels is DynamoDB's; a
  ConditionCheck between 34 and 99 levels is inferred to switch at the same
  level. DeleteItem already gave the answers captured for it.
- **A Query whose key condition gives a table key an empty string is
  refused.** `pk = :v` with `:v` an empty string used to return no items. It
  is now `One or more parameter values are not valid. The AttributeValue for a
  key attribute cannot contain an empty string value. Key: pk`, for the sort
  key too. Captured for both keys in a `KeyConditionExpression`, in eu-west-2
  on 2026-11-29. The same value through legacy `KeyConditions` is inferred. A
  Query of an index is left as it was.
- **A key of `ExpressionAttributeNames` or `ExpressionAttributeValues` must
  be its `#` or `:` followed by letters, digits or underscores, in at most 255
  bytes.** A 256-byte key used to be accepted, and `#` alone or `#a-b`
  surfaced as an error about the expression. The key is now reported ahead of
  the expression: `ExpressionAttributeNames contains invalid key: Syntax
  error; key: "#a-b"`, or `... The expression attribute map contains a key
  that is too long; size of key: 256`.

  Captured in eu-west-2 on 2026-11-29: keys that are only a prefix, hold a
  `-` or run to 256 bytes, as name keys on GetItem and value keys on Scan,
  each a key its expression didn't use. The rest is inferred: the same
  messages on the other operations, and inside the `1 validation error
  detected: ` envelope on PutItem, UpdateItem and DeleteItem; a key the
  expression does use; `#a.b`, `#a b`, `##a` and `#a#`; and the length
  counted in bytes, which matters to a key outside ASCII. Such a key of more
  than 255 bytes was a `Syntax error` and is now too long.

  GetItem, PutItem, UpdateItem, DeleteItem, Query and Scan make this check.
  BatchGetItem and SearchVectors keep the older check (a missing prefix, a
  character outside ASCII), and the transaction operations check nothing
  about a key.

  A request with several bad keys could name a different one from run to
  run. It now names the same one each time, taking the keys in byte order.
  Which key DynamoDB names was not captured. Nor was what it reports when a
  bad key sits beside a fault in a value, or in a request with an expression
  over 4,096 bytes (which a long key the expression uses can make it), where
  Dynoxide reports what it did before.
- **A parallel Scan refuses an `ExclusiveStartKey` from another segment.**
  Dynoxide used to return the rest of the named segment from the key's place.
  It now answers `The provided starting key is invalid: Invalid
  ExclusiveStartKey. Please use ExclusiveStartKey with correct Segment.
  TotalSegments: 2 Segment: 1`. This holds on a table, a GSI and an LSI
  (captured eu-west-2 and us-east-1, 6 November 2026), and the segment is
  the one the key's digest falls in, as the entry on Scan order describes.
- **A SET value in an `UpdateExpression` may nest 300 levels deep.** Deeper
  is refused with `Invalid UpdateExpression: The expression is nested too
  deeply; maximum depth: 300`. The limit and its message are Dynoxide's own
  and were not captured from DynamoDB.

- **An Update in TransactWriteItems can no longer write to a key attribute.**
  `SET pk = :v` in a transacted Update was accepted, and the item stayed under
  its old key with the new key value stored inside it. The transaction is now
  cancelled with one `ValidationError` reason, `One or more parameter values
  were invalid: Cannot update attribute pk. This attribute is part of the
  key`, as DynamoDB answered in eu-west-2 on 29 November 2026.
  A REMOVE, ADD or DELETE of a key attribute is refused the same way, as
  UpdateItem already refuses it. Those three were not captured for a
  transaction.
- **An UpdateExpression is held to more of DynamoDB's grammar.** Four shapes
  that were accepted and applied are now refused with DynamoDB's
  `ValidationException`. They were captured for UpdateItem, the first three
  in eu-west-2 and the list index in eu-west-2 and us-west-2, on 29 November
  2026. The Update of a transaction refuses them too because it shares the
  parser, which is not captured:
  - parentheses around nothing but another pair, `SET n = ((:v))`: `The
    expression has redundant parentheses;`
  - a `list_append` as the first operand of another,
    `list_append(list_append(#l, :a), :b)`: `The function is not allowed to be
    used this way in an expression; function: list_append`
  - a second operator after a sum in parentheses, `SET n = (n + :x) - :y`:
    a syntax error at the `-`
  - a list index above 2,147,483,647, which used to append: `List index is
    not within the allowable range; index: [2147483648]`
- **A legacy `Expected` NOT_CONTAINS fails on a missing attribute.** It was
  read as the negation of CONTAINS, so a PutItem, UpdateItem or DeleteItem
  guarded by it went ahead when the item lacked the attribute, and created
  the item when the key held none. The write is now refused with
  `ConditionalCheckFailedException`, `The conditional request failed`, and
  nothing is created, as DynamoDB answered on all three operations in
  eu-west-2 and us-west-2 on 30 November 2026. The expression form
  `NOT contains(a, :v)` still holds of a missing attribute, as it does on
  DynamoDB. NOT_CONTAINS in a legacy QueryFilter or ScanFilter now fails on
  a missing attribute too (see the entry on legacy `NOT_CONTAINS` below).
- **UpdateItem no longer creates an item when it has nothing to store.** An
  update made only of REMOVE and DELETE clauses, or only of legacy
  `AttributeUpdates` DELETE actions, against a key with no item used to write
  an item holding just the key, with an index entry and a stream record to
  match. It now writes nothing and returns no `Attributes`, whatever
  `ReturnValues` asks for. A REMOVE or DELETE through a nested path such as
  `REMOVE a.b` is accepted on a missing item too, where it was refused as an
  invalid document path. SET and ADD still create the item. Captured on
  DynamoDB in eu-west-2 and us-west-2 on 29 November 2026.
- **An Update in TransactWriteItems no longer creates an item when it has
  nothing to store.** An Update made only of REMOVE and DELETE clauses on a
  key with no item stored an item holding just the key, with an index entry
  and a stream record. The transaction now commits and that Update stores
  nothing, as UpdateItem does, and a nested target such as `REMOVE b.c` no
  longer cancels it as an invalid document path. The Update is charged one
  write, doubled for the transaction, with no index line, and
  `ItemCollectionMetrics` still names its item collection. DynamoDB answered
  each of these in eu-west-2 and us-west-2 on 30 November 2026.
- **A transacted Update whose DELETE operand isn't a set refuses the whole
  request.** `DELETE a :v` with `:v` a string, a number or any other type that
  isn't a set was accepted: it cancelled the transaction on a stored set, and
  on a key with no item it stored an item holding just the key. It is now a
  top-level `ValidationException`, `Invalid UpdateExpression: Incorrect
  operand type for operator or function; operator: DELETE, operand type:
  STRING, typeSet: ALLOWED_FOR_DELETE_OPERAND`, and no action in the
  transaction is applied, whatever the key holds and although the Update's
  own condition fails. Captured in eu-west-2 and us-west-2 on 30 November
  2026. Where it meets another fault, such as a failing ConditionCheck in
  another action, a key of the wrong type, a key attribute as the DELETE's
  target, an empty key value, a condition the operand rules refuse, a
  missing table or two actions on one item, that fault is reported as
  before; how DynamoDB orders the two is not captured.
- **`ReturnValues` UPDATED_OLD and UPDATED_NEW return only the list elements
  an update touched.** `SET l[1] = :v` used to return the whole of `l`. It now
  returns a one-element list, and the elements of several clauses come back
  packed together in index order, with only the addressed children of a map
  inside a list element. Each target is read at the index the expression
  wrote. A SET at or past the end of the list appends, and its value is
  returned only when the index it named is where the value landed: at exactly
  the list's length it is, further out it is not. A REMOVE returns under
  UPDATED_NEW the element that moved into the index it named. Captured on
  DynamoDB in eu-west-2 and us-west-2 on 29 November 2026.
- **A TransactGetItems projection returns only the attributes it names.** The
  key attributes were added to every projected item, so `ProjectionExpression:
  "a.b, x"` returned `pk` as well. It now returns `a.b` and `x` and nothing
  else, as DynamoDB did in eu-west-2 on 29 November 2026 for a table keyed on
  a partition key alone. A table with a sort key is treated the same way,
  which was not part of that run. Name the key in the projection to get it
  back. GetItem and BatchGetItem never added it and are unchanged.
- **TransactGetItems refuses a response of more than 4 MB.** Eleven items of
  about 390 KB each were all returned. The request is now refused with
  `Payload in response is too large.`, as DynamoDB refused it in eu-west-2 on
  29 November 2026, where ten of the same items (3,993,720 bytes) came back
  and eleven (4,393,092) did not. AWS's API reference says the items in the
  transaction cannot exceed 4 MB between them. That the limit is 4,194,304
  bytes exactly, counted on item sizes and not on the bytes of the response,
  is inferred from that and has not been captured. The size is measured on the
  items as returned, after any projection. Whether DynamoDB lets through a
  projection that brings a larger read under the limit has not been captured.
- **A TransactWriteItems `ClientRequestToken` is matched on the return options
  too.** A replay that changed `ReturnConsumedCapacity`, or added
  `ReturnItemCollectionMetrics`, was answered from the first call's result. It
  is now an `IdempotentParameterMismatchException`, as DynamoDB answered in
  eu-west-2 on 29 November 2026 for `TOTAL` then `NONE` and for `SIZE` added.
  Any other change of either option is treated the same way, and either
  option left out matches `NONE`, as eu-west-2 and us-west-2 answered for
  every pair on 30 November 2026. An action's
  `ReturnValuesOnConditionCheckFailure` left out and then sent as `NONE` is
  still a mismatch, without a capture, so "left out is `NONE`" goes for the
  two request-level options only.
- **An ExecuteTransaction `ClientRequestToken` is matched on
  `ReturnConsumedCapacity` and on what each statement means, not how it is
  written.** A replay that changed `ReturnConsumedCapacity` was answered from
  the first call's result. It is now an `IdempotentParameterMismatchException`,
  with the mode left out matching `NONE`. A replay whose statement differed
  only in spacing or a keyword's case, or wrote a number another way (`1`,
  `1.0`, `1e0`), as a parameter or in the statement, was a mismatch and is now
  a replay. DynamoDB answered each of these in eu-west-2 and us-west-2 on
  30 November 2026. A name in another case, such as `N` for `n`, is still
  another request, and so is a statement in which a keyword's spelling
  stands as a name, such as `SET select = 1`. A number inside a set, list or
  map, as a parameter or in the statement, is still matched as written. None
  of these three is captured.
- **A TransactWriteItems `ClientRequestToken` matches a number in an Update's
  `ExpressionAttributeValues` by value.** An ADD operand of `1` and then `1.0`
  or `1e0` under one token was a mismatch. It is now a replay, and `1` then
  `2` is still a mismatch, as DynamoDB answered in eu-west-2 and us-west-2 on
  30 November 2026. A number anywhere else outside a set, in an item, a key,
  a list or a map, or among another action's values, is still matched as it
  is spelt, which is not captured.
- **A PartiQL INSERT is held to more of DynamoDB's grammar.** Two shapes that
  were accepted and wrote the item are now refused, as DynamoDB refused them
  in eu-west-2 on 29 November 2026:
  - a table name in single quotes, `INSERT INTO 'Things' VALUE {...}`:
    `Statement wasn't well formed, can't be processed: Expected identifier for
    simple path`. Double quotes are the way to quote a table name;
  - an unquoted keyword as an attribute name, `VALUE {'pk': 'a', size: 'x'}`:
    `Statement wasn't well formed, can't be processed: Unexpected keyword`.
    The capture is for `size`, at the top of the item. Other keywords are
    refused in the words DynamoDB used for them in eu-west-2 and us-west-2 on
    30 November 2026: `select` is an `Unexpected term`, `values` is `Expected
    LEFT_PAREN for row value constructor`, `update` is `Expected identifier
    for simple path`, `delete` is `Expected FROM after DELETE`, `and` is an
    `Unexpected operator`, and `date`, `time` and `cast` each have a message
    of their own. Refused the same way, and not captured: the other words
    DynamoDB refused as the part of a path after a dot (`a.size`) in
    eu-west-2 and us-east-1 on 9 October 2026, each in the words of the
    captured keyword it reads like, and any of them as a name in a map or a
    list nested in the item;
  - any other key that isn't a string in single quotes: `Tuple keys must be
    of type String. Actual type: Id under root at`, then where the key is.
    The type is `Id` for a name, bare or in double quotes (`foo`, `"value"`),
    `NULL`, `BOOL`, `Missing` or `INT` for `null`, `true` or `false`,
    `missing` and a number, as captured in eu-west-2 and us-west-2 on 30
    November 2026, and the same for a key of a nested map. `year: 1` and
    `"size": 1`, which were stored, are refused this way. A map written in an
    UPDATE's SET or in a WHERE clause (`SET h = {size: 1}`) is read as it was;
    that was not captured.

  Both statements captured had nothing else wrong with them. An INSERT that
  is refused for something else as well is still refused for that: a table
  that isn't there, a missing key, a key of the wrong type, a number too
  large, an item already there. The new refusal is made only of an INSERT
  that would have been carried out, and nothing is written. In
  BatchExecuteStatement the statement still counts towards `Provided list of
  item keys contains duplicates` and, refused, adds nothing to the batch's
  `ConsumedCapacity`; in ExecuteTransaction the refusal is reported against
  its statement once no statement is cancelled.
- **A name as a value inside a PartiQL INSERT's item is refused where it
  stands.** A bare word in a map nested in the item, `{'pk': 'a', 'm': {'f':
  yes}}`, was refused with `Unexpected value in item literal: yes`, and one in
  a list, `'l': [yes]`, was stored as the string `yes`. Both are now refused
  as DynamoDB refused them in eu-west-2 and us-west-2 on 30 November 2026:
  `Unsupported data type: Id under key root.f at`, then where the word is,
  the path naming where it stands inside the top-level attribute's value
  (`root.a.b`, `root[0]`, `root[0].a`). A
  name in double quotes is an `Id` too, a dotted or indexed name (`foo.bar`)
  a `Path`, `missing` a `Missing`, and a `?` in a nested map a `Parameter`.
  A name in double quotes at the top of the item names itself without its
  quotes, `Unsupported data type: foo under key root at`, and a name after a
  string in a set, `<<'a', foo>>`, is `Unsupported data type: Id under key
  root at`. A name in a list used to be stored, so an INSERT that is refused
  for something else as well is still refused for that, as above.
- **A PartiQL SELECT list can't name two paths that come back under one
  name.** `SELECT m.a.b, m.l[0].b FROM ...` returned a single `b`, the second
  path's. It is now refused with `Duplicate identifiers in select clause: b`,
  as DynamoDB refused it in eu-west-2 on 29 November 2026. That statement is
  what was captured, and so, on 30 November 2026 in eu-west-2 and us-west-2,
  were `a, a`, `a, "a"`, `a.b, c.b` and `l[0], l[0]`, the last naming
  `l[0]`. Any other two paths that come back under one name are refused the
  same way and were not captured. A list where one path leads into another,
  `SELECT a, a.b`, which returned both, is refused with `Two document paths
  overlap with each other; must remove or rewrite one of these paths; path
  one: [a, b], path two: [a]`, the later path named first, as `a.b, a` and
  `l, l[0]` were in the same capture; a list holding both faults reports the
  duplicate, which was not captured. `SELECT *, x` is refused with
  `Statement wasn't well formed, can't be processed: Other expressions may
  not be present in the select list when '*' is used without dot notation.`
  where it said `Expected 'FROM' but got ','`, and so is a star followed by
  any other name; a star and a comma followed by no name, such as
  `SELECT * ,`, still says `Expected 'FROM' but got ','`, which was not
  captured. A statement that is refused for something else as well is
  still refused for that, as nothing captured says which DynamoDB reports: a
  table or index that isn't there, an attribute the index doesn't carry, a
  number too large, an unknown function, a refused ORDER BY. The capture is
  an ExecuteStatement. A BatchExecuteStatement member is refused the same way
  as its own error, and an ExecuteTransaction reports the refusal against its
  statement once no statement is cancelled; neither was captured. An
  `EXISTS(SELECT ...)` returns nothing under any name and runs as it did.
- **A PartiQL SELECT that DynamoDB answers with a scan is charged as a scan of
  the whole table.** Two shapes pin the partition key and are still scanned by
  DynamoDB, with the clause as the scan's filter: a sort-key range written as
  two comparisons, `pk = 'k' AND sk >= 'a' AND sk <= 'b'`, or an OR of such
  ranges; and ANDed pairs that each OR a sort-key equality with a condition on
  another attribute, `pk = 'k' AND (sk = 's0' OR x = 0) AND (sk = 's1' OR x =
  1)`. Both were charged by key, half a unit for a small read; `pk = 1` on a
  string key was charged half a unit for each range.
  - **What is charged now.** What a scan of the table cost DynamoDB, which
    rounds each of the table's partitions up to 4 KB by itself and charges one
    unit for an empty one. Eventually consistent, then with `ConsistentRead`:
    2 and 4 on a small on-demand table, 0.5 and 1 on a provisioned 5/5 table
    of six rows, 13.5 and 27 on 100 rows of 1 KB, 125.5 and 251 on 1,000.
    An on-demand table is taken to be in four partitions and a provisioned
    one in `ceil(RCU / 3000 + WCU / 1000)`, with a key placed among them as
    the parallel scans captured on 6 November 2026 placed it.
  - **Captured**, in eu-west-2 and us-east-1 on 5, 6 and 13 November 2026:
    one, two and three ranges beside a partition key with rows in the range,
    with none, one that isn't in the table, and `true` or `1` on a string key;
    and two and nine pairs beside a partition key that has rows.
  - **Under a `Limit`.** A partition key value that can't be the key beside a
    range walks the whole table as that scan, every page empty: on a table of
    three rows, Limit 1 takes four pages costing 2, 0.5, 0.5 and 0.5, Limit 2
    or 3 two pages costing 2 and 0.5, and Limit 4 one page costing 2 (captured
    eu-west-2 and us-west-2, 30 November 2026). It used to be one empty page
    with no `NextToken`, and a list or map value still is: nothing captured
    shows how DynamoDB pages one, and a statement with one as a parameter is
    never resumed. The same paging on an index, by the index's own
    partitions, is inferred. The pairs page the same way beside a partition key
    that has rows, the first page charged as described below. A range beside
    a partition key that has rows is still read by key, and a page of it that
    leaves a `NextToken` is still charged on the rows it read: nothing
    captured shows how DynamoDB pages one.
  - **Rows.** The rows returned and their order are as they were. Nothing
    captured shows the order DynamoDB returns matching rows in for these
    statements.
  - **Charged the same way and not captured:** a strict bound (`sk > 'a' AND
    sk < 'b'`), four or more ranges, any other number of pairs, a condition
    on another attribute beside one range, the pairs beside a partition key
    value that can't be the key, other values that can't be the key and
    other key types, provisioned capacities other than 5/5, and the same
    statements on an index, which is charged by the index's own partitions.
  - **Not changed.** `BETWEEN`, and one bound beside a filter, are read and
    charged by key, as DynamoDB charged them. Beside a partition key value
    that can't be the key, any other clause Dynoxide accepts (two equalities
    on the sort key, two lower bounds, `BETWEEN` with a further bound, `pk IN
    [true]`) still costs half a unit.

- **A Scan of a whole table is charged by partition.** A Scan from the start
  that reaches the end, not a parallel one, costs what each of the table's
  partitions holds rounded up to 4 KB by itself, and a unit for each partition
  that holds nothing. It was charged on the items it read, rounded once.
  That a filter doesn't change the charge is inferred from the PartiQL
  capture below. On an on-demand table of three small rows that is 2,
  or 4 with `ConsistentRead`, where it was 0.5 and 1; on a provisioned 5/5
  table of six rows 0.5 and 1; on 100 rows of 1 KB 13.5 and 27, where it was
  12.5 and 25 (captured eu-west-2 and us-east-1, 13 November 2026). A page a
  `Limit` or 1 MB cuts, a parallel Scan, one resumed from an
  `ExclusiveStartKey`, and a Scan of a GSI are charged as they were, on the
  rows they read. Each segment of the four-segment Scans captured on 6
  November 2026 cost what that gives, on tables and indexes, now that a
  segment holds DynamoDB's rows. A whole Scan of an on-demand GSI didn't:
  see the entry on Scan order. (#288)

- **A PartiQL SELECT that names no partition is charged as a scan.**
  `SELECT * FROM T`, and a SELECT whose clause names no partition, such as
  `WHERE x = 1` or `WHERE pk = 'k' OR x = 1`, cost what a Scan of the table
  costs. They were charged on the rows they read, rounded once. `SELECT *`
  cost what the Scan did in the 13 November 2026 capture. A filter
  matching one row or none cost what the unfiltered read cost (captured
  eu-west-2, 15 and 16 August 2026), so the filtered figures follow from the
  unfiltered ones and weren't captured themselves. An unkeyed SELECT of a
  local index is charged as a Scan of the index is, which is inferred.
  - **Under a `Limit`.** The first page costs what it read from each
    partition, rounded by itself, and a unit for each partition it read
    nothing from. Each later page costs what it read. A SELECT of three small
    rows under Limit 1 costs 4, 1, 1 and 1 with `ConsistentRead` (captured
    eu-west-2 and us-west-2, 30 November 2026). That the first page is
    charged by the partitions it read from is inferred: on three rows it
    can't be told from the whole table.
  - **Not changed.** A SELECT of a global index with no key condition is
    charged as it was, on the entries it read rounded once, as a Scan of a
    global index is.

- **PartiQL OR branches that name different partitions are read a partition
  at a time.** `(pk = 'z' AND sk = 'row-1') OR (pk = '0' AND sk = 'row-1')`,
  and `pk IN ['z', '0'] AND sk = 'row-1'`, used to scan the table. Each
  partition is now read by the sort keys its branches name, in the byte order
  of the partition keys, whatever order the branches are written in, and
  then by sort key (captured eu-west-2 and us-west-2, 30 November 2026).
  - **What is charged.** Each key costs half a unit, or one with
    `ConsistentRead`, whether or not it finds a row, and a range what it
    finds: four keys in four partitions cost 2, and a range in each of two
    partitions 1. A partition read with no sort-key condition costs what it
    holds, rounded once, and a partition read from its start costs at least
    half a unit, or one with `ConsistentRead`; both are inferred.
  - **Paging.** `Limit` counts the rows found, so two keys that find nothing
    are one empty page with no `NextToken` even under Limit 1. A page that
    fills hands back a `NextToken` while a row or a partition is left, and a
    missing key in a later partition keeps it for one empty page costing half
    a unit. Three keys under Limit 1 take a page each.
  - **Not changed.** A table with no sort key is still scanned. That is
    inferred: nothing captured shows how DynamoDB reads one this way.
    `ORDER BY` the sort key across partitions is refused, as it was.

- **A PartiQL read of a global index reads the other OR branches before
  refusing one filtered on an attribute it doesn't project.** With
  `(gsiPk = 'y' AND nonproj = 'np1') OR (gsiPk = 'y2')` on a KEYS_ONLY index,
  the rows under `y2` come back with a `NextToken`, and the request that uses
  it is refused with `Secondary index ... does not project one or more filter
  attributes: [nonproj]`. A branch under a key with no rows still gives one
  empty page first. When every branch filters on such an attribute, the
  statement is refused at once. It used to be read as a scan of the index,
  returning what the filters matched and refusing nothing (captured
  eu-west-2 and us-west-2, 30 November 2026, on a KEYS_ONLY index). That an
  INCLUDE index refuses the same way is inferred.

- **BatchWriteItem with an empty `RequestItems` is refused as a missing one
  again.** `{"RequestItems": {}}` answers `The requestItems parameter is
  required for BatchWriteItem`, as DynamoDB did in eu-west-2 on 29 November
  2026. 1.7.0 moved it to BatchGetItem's answer, `Value at 'RequestItems'
  failed to satisfy constraint: Member must have length greater than or equal
  to 1`, which eu-west-2 gave on 11 and 12 November. DynamoDB has given both,
  and Dynoxide follows eu-west-2's latest. The same map given by position,
  the body `[{}]`, was not sent again and keeps the 1.7.0 answer. BatchGetItem
  is unchanged.
- **BatchWriteItem echoes the request in its Java form when a malformed table
  name is the request's only fault.** One request was captured: on 29
  November 2026 eu-west-2 answered a put of an empty item to the table name
  `ab` with `Value '{ab=[WriteRequest(putRequest=PutRequest(item={},
  workloadProfileName=null), deleteRequest=null)]}' at 'requestItems' failed
  to satisfy constraint: Map keys must satisfy constraint: ...`. Every other
  request whose only fault is a table name that breaks its constraints now
  follows from that one. An item that isn't empty prints each value with all
  its fields (`AttributeValue(s=a, n=null, ...)`), the form us-east-1 gave on
  13 November. 1.7.0 echoed these requests as JSON, which eu-west-2 did on 12
  and 13 November. Beside a `ReturnConsumedCapacity` or
  `ReturnItemCollectionMetrics` outside its enum the echo is still JSON, the
  last answer captured for that shape. No capture shows the form depending on
  the enum, so that split is not a rule DynamoDB is known to follow.
  BatchGetItem's echo is JSON throughout.
- **BatchWriteItem with `ReturnItemCollectionMetrics: SIZE` always answers
  with an `ItemCollectionMetrics` map.** A request whose tables have no local
  secondary index now gets `"ItemCollectionMetrics": {}` where it got no
  member at all, and a table without one is still left out of the map beside
  a table that has one, as DynamoDB answered in eu-west-2 and us-west-2 on 30
  November 2026. `NONE` and no parameter still give no member. In the Rust
  API the response's `item_collection_metrics` is `Some` of an empty map.
- **BatchWriteItem echoes the request when one table's list holds more than
  25 requests.** When that is the request's only fault it now answers `Value
  '{<table>=[WriteRequest(putRequest=PutRequest(item={pk=AttributeValue(s=k0,
  n=null, ...)}, workloadProfileName=null), deleteRequest=null), ...]}' at
  'requestItems' failed to satisfy constraint: Map value must satisfy
  constraint: [Member must have length less than or equal to 25, Member must
  have length greater than or equal to 1]`. This was captured on 29 November
  2026 for 26 puts to one table. us-west-2 gave the text in full. eu-west-2
  gave the same form, of which only the end was recorded, and printed each
  attribute value as an object identity (`AttributeValue@c58d821b`) where
  us-west-2 printed its fields. An identity can't be reproduced, so Dynoxide
  prints the fields. 1.7.0 answered `Value at 'RequestItems.<table>.member'
  failed to satisfy constraint: Member must have length less than or equal to
  25`, which eu-west-2 gave on 13 November. An empty list, two or more lists
  at fault, and a list over 25 beside a bad enum or a malformed table name
  were not captured again and keep the 1.7.0 answers. A fault that is checked
  after the list's length, such as a duplicate key, a write request holding
  both a put and a delete, or a table that doesn't exist, was never reported
  for such a request and still isn't, so the request gets the new form. Of
  those, only the missing table has been captured, in us-east-1 on 13
  November.

- **CreateTable refuses a vector index whose `INCLUDE` projection lists no
  attributes.** A vector index with `ProjectionType: INCLUDE` and no
  `NonKeyAttributes` now fails with `One or more parameter values were
  invalid: ProjectionType is INCLUDE, but NonKeyAttributes is not specified`,
  the answer a GSI or an LSI already got, and no table is created. It used to
  be accepted, and DescribeTable gave the projection back as `INCLUDE` with no
  attributes. Captured against eu-west-2 on 29 November 2026. Adding a vector
  index through UpdateTable hasn't been captured and is unchanged.
- **SearchVectors answers `SearchConditionExpression` by DynamoDB's current
  filter rules.** Any comparator other than `=` used to be refused
  with `Invalid SearchConditionExpression: Invalid comparator used in
  SearchConditionExpression`, before the table was looked up. That was
  DynamoDB's answer until November 2026. In eu-west-2 and us-west-2 on 30
  November 2026 it answered by the rules below, identically in both regions
  and on every repeat, and Dynoxide now does the same. A missing table
  answers `Requested resource not found` and a missing index `The table does
  not have the specified index: <name>` before any of them, and an index
  still being built and a search vector of the wrong dimension come first
  too. With the index in hand:
  - Any operator other than `=` on the SearchSchema's HASH attribute, written
    either way round and even beside an `=` on it, answers
    `SearchConditionExpression must use = on the HASH attribute, not inside
    OR or NOT; HASH attribute: tenant`. So does the HASH attribute inside OR,
    NOT, IN or BETWEEN.
  - An expression with no `=` on the HASH attribute answers
    `SearchConditionExpression must have all HASH attributes in configured
    SearchSchema`, whatever else it compares. It used to answer
    `SearchConditionExpression must be provided when SearchSchema has a HASH
    key`, which is still the answer when there is no expression at all.
  - A range (`<`, `<=`, `>`, `>=` or BETWEEN) on an INLINE_FILTER attribute
    that isn't declared as a number answers `SearchConditionExpression allows
    this operator only on Number (N) attributes; operator: <, attribute:
    category, attribute type: S`, naming the first such operator in the
    expression as it is written.
  - Range operators and BETWEEN on a Number INLINE_FILTER attribute, `<>`,
    IN, `attribute_exists` and `attribute_not_exists` on any INLINE_FILTER
    attribute, OR and NOT around them, a comparison written value first
    (`:lo < price`) and `=` beside a range operator on one Number attribute
    are accepted, and every condition is applied as stated. An item without
    the attribute fails `=`, a range, BETWEEN, IN and `attribute_exists`, and
    passes `<>` and `attribute_not_exists`, wherever the condition stands, so
    `category <> :c` and `NOT category = :c` keep the same items. Captured in
    eu-west-2 and us-west-2 on 2 December 2026.
  - Numbers on an INLINE_FILTER attribute compare as doubles, so `price = :v`
    with 20 matches a stored 20.000000000000001 and `price > :v` doesn't, as
    DynamoDB's documentation says and the 2 December captures show. Dynoxide
    used to compare them exactly, to 38 digits. The `=` on a Number HASH
    attribute still matches exactly, as DynamoDB does: `2E1` and `20.0` find
    an item stored as 20, and 20.000000000000001 doesn't. Query, Scan and the
    item writes keep their exact comparison.
  - A value whose type isn't the attribute's declared one is refused on an
    INLINE_FILTER attribute too, with `Type of 'price' attribute in
    SearchConditionExpression (S) does not match type in search schema (N)`.
    It used to be accepted and match nothing.

  Some shapes are refused before the table is looked up, as the generic
  message was. Each function (`begins_with`, `contains`, `attribute_type` and
  `size`) answers `Invalid SearchConditionExpression: The function is not
  allowed in a search condition; function: begins_with`, naming it. A
  comparison between two values answers `Invalid SearchConditionExpression:
  Invalid condition in SearchConditionExpression: No attribute names used in a
  condition`, and one between two attributes ends `Multiple attribute names
  used in one condition` instead. A nested path answers `cannot have
  conditions on nested attributes` inside OR, NOT, IN and BETWEEN too. The
  attribute itself as an IN value or a BETWEEN bound (`price IN (:v,
  price)`) answers `The first operand must be distinct from the remaining
  operands for this operator or function; operator: IN, first operand:
  [price]`, and another attribute there answers `The IN operator list must
  contain only expression attribute values (:value), not attribute names` or
  `The BETWEEN operator bounds must be expression attribute values (:value),
  not attribute names`. Those two messages come from DynamoDB's
  documentation and weren't captured. Only a BETWEEN or IN whose first
  operand is a value (`:a IN (:b)`) keeps the generic message.

  Faults found before the table is looked up are still reported first: a
  syntax error, an undefined name or value, an unused one, a nested path and
  a faulty `ProjectionExpression`. With the index in hand, the partition key
  checks come before the checks on each attribute, as DynamoDB's
  documentation says. Two `=` on the HASH attribute answer
  `SearchConditionExpression must contain only one condition on the HASH
  attribute; to search more than one HASH value, make one SearchVectors call
  for each value`, after a missing table or index and after `must use =`
  however the conditions are ordered. Two `=` on an INLINE_FILTER attribute
  are accepted and both applied, so two different values match nothing.
  Both used to answer `SearchConditionExpression must only contain one
  condition per attribute` before the table was looked up, DynamoDB's answer
  in August and October 2026. Captured in eu-west-2 and us-west-2 on 30
  November and 2 December 2026.

  The expression has limits of its own, checked before the table is looked
  up (captured in eu-west-2 and us-west-2 on 2 December 2026):
  - At most 50 conditions. The HASH condition counts, an IN counts as one
    however many values it lists, and AND groups nested inside each other
    count every condition in them. The 51st answers `Invalid
    SearchConditionExpression: The expression contains too many conditions;
    number of conditions: 51, maximum: 50`.
  - At most 300 operators, reported with the real total, so 301 NOTs answer
    `The expression contains too many operators; operator count: 302`.
  - At most 100 values in an IN and 4,096 bytes in all, and no parentheses
    that group nothing, with the messages Query and Scan give.
  - An `ExpressionAttributeValues` key may be 255 characters long, colon
    included. A longer one answers `ExpressionAttributeValues contains
    invalid key: The expression attribute map contains a key that is too
    long; size of key: 256`. Where this sits beside a malformed key or a map
    with no expression wasn't captured.

  The first fault in the expression as it is written is the one reported,
  whatever kind each fault is, so an undefined value written before a
  reserved word is the one named, and a BETWEEN with its bounds the wrong way
  round is named before an IN of 101 values written after it. A fault in any
  condition comes before the condition limit, wherever it stands against the
  HASH condition, and the operator limit is held to the same order, which
  wasn't captured. A syntax error comes ahead of everything else, even a
  reserved word or an undefined value written before it, though an unknown
  function isn't a syntax error and comes after them. A comparison between
  two attributes or two values is refused only once its first operand has
  been checked, so `name = category` names the reserved word and `:nope =
  :p` the undefined value, while `category.x = price` is still refused for
  its two attribute names. `size(name) > :p` names the reserved word before
  the function. Unused names and values are reported after a syntax error or
  a function. The order of these was captured in eu-west-2 and us-west-2 on
  3 December 2026.
- **`VectorSearchRequestBytes` follows DynamoDB's formula.** It used to be
  the size of every entry the search scanned, so it grew with the number of
  items in the index and took no account of `TopK`: a `TopK` of 1 over 25
  small items reported 7462. It's now the larger of 1,024 and a fixed part
  plus a cost for each result returned, the formula captured in eu-west-2 and
  us-west-2 on 30 November 2026. Each result costs 66 bytes, plus each
  attribute its stored index entry holds, plus `4 x Dimensions + 1` when the
  result carries its vector. A string, number or binary costs its size plus 2
  (plus 3 for a value of 200 bytes or more), `BOOL` 2 and `NULL` 1; a set, a
  list and a map cost what their members do, with a byte or two beside each.
  Within one index those terms held in both regions and on every repeat, so
  the difference between two searches of one index matches DynamoDB, a
  search that comes to less than 1,024 bytes reports exactly 1024, and
  returning the vector through a `ProjectionExpression` now adds to the
  figure. The fixed part grows with the index's dimensions, at between 18 and
  32 bytes per dimension in the captures, and DynamoDB doesn't repeat it
  between identical searches, nor between the partitions of an index with a
  HASH element. Dynoxide fixes it at 28 bytes per dimension, so an absolute
  figure above the floor is still Dynoxide's own. Two things are readings of
  too few captures: where the 3 bytes beside a value start, known only to lie
  between 21 and 200 bytes (Dynoxide starts them at 200), and what a set,
  list or map costs beyond the one of each captured.
- **`SearchVectors` returns the vector when a `ProjectionExpression` names it,
  whatever the index projects.** A `KEYS_ONLY` index, or an `INCLUDE` index
  whose `NonKeyAttributes` leave the vector out, used to leave it out of the
  results. DynamoDB returned it from both in eu-west-2 and us-west-2 on 30
  November 2026, at 128, 256 and 1,024 dimensions, and so does Dynoxide now.
  It is the index's `f32` copy, as from an index that projects it.

- **ARNs and stream records carry the region the request was signed for.**
  Over HTTP, the ARNs Dynoxide builds (`TableArn`, `IndexArn`,
  `LatestStreamArn`, the `StreamArn` of each stream ListStreams lists, the
  generated `KMSMasterKeyArn`) and each stream record's `awsRegion` held the
  fixed region `dynoxide`. They now hold the region in the request's SigV4
  credential scope, as DynamoDB's do: a client configured for `eu-west-2` gets
  `arn:aws:dynamodb:eu-west-2:000000000000:table/Users`. Code that compares an
  ARN with a literal `arn:aws:dynamodb:dynoxide:...` needs updating. The
  account is still `000000000000`, and data still isn't split by region: two
  clients signing for different regions see the same tables, each with its own
  region in the ARNs.
  - **The generated KMS key.** A table created with encryption on and no key
    gets a generated one. Its ARN is built for each answer, so it names the
    same region as the `TableArn` beside it, on tables an earlier release
    created too. A key ARN supplied in full comes back as supplied, unless it
    has the form earlier releases stored for a generated key
    (`arn:aws:kms:dynoxide:000000000000:key/<id>`), which is read as one.
  - **`awsRegion` is the reader's region.** A stream record stores no region,
    so it carries the region of the request that reads it. That is Dynoxide's
    choice: the record captured on DynamoDB (eu-west-2, 2026-11-29) was
    written and read in one region, which doesn't show which of the two
    DynamoDB reports.
  - **Requests with no usable region keep `dynoxide`.** That is the Rust API,
    the MCP tools, the wasm engine's `execute` (its `dispatchHttp` takes the
    region a request was signed for, as the server does), a request signed
    in its query string, a
    header whose credential scope isn't
    `<key>/<date>/<region>/<service>/aws4_request`, and a scope whose region
    is longer than 64 characters or has a character outside `a-z`, `0-9` and
    `-` (`EU-WEST-2`, `local_dev`). No request is refused for its scope. A
    client in that last group that builds a table ARN from its own region is
    refused with `Invalid AWS region`, though, because the ARN doesn't name
    `dynoxide`; the ARNs Dynoxide gave it work.
  - **An ARN passed to a stream or tag operation isn't held to a region.**
    DescribeStream and GetShardIterator read the table name and stream label
    from the ARN, and the tag operations check the ARN's shape and read the
    same two, none of them comparing its region or account. An ARN from an
    earlier release or from a client in another region still resolves.
    DescribeStream echoes `StreamArn` as it was sent, so an ARN passed with
    another region comes back with that region. ListStreams matches
    `ExclusiveStartStreamArn` on its table and stream label.
- **CreateTable refuses a stream enabled with no view type.** A
  `StreamSpecification` of `StreamEnabled: true` and no `StreamViewType`
  created the table with `NEW_AND_OLD_IMAGES`. It is now a
  `ValidationException`, `One or more parameter values were invalid: Table is
  being created with a stream enabled, UpdateViewType is required`, and no
  table is created, as DynamoDB answered in eu-west-2 on 29 November 2026 and
  in eu-west-2 and us-west-2 on 30 November. Set `StreamViewType` to keep the
  stream. It is checked after the faults earlier releases reported, and an
  `SSEType` outside its enum is reported ahead of it. UpdateTable enabling a
  stream with no view type wasn't captured and still defaults to
  `NEW_AND_OLD_IMAGES`.
- **Breaking: CreateTable refuses a table given neither `BillingMode` nor
  `ProvisionedThroughput`.** Such a request made a provisioned table with no
  throughput. It is now a `ValidationException`, `One or more parameter values
  were invalid: ReadCapacityUnits and WriteCapacityUnits must both be
  specified when BillingMode is PROVISIONED`, and no table is created, as
  DynamoDB answered in eu-west-2 and us-west-2 on 30 November 2026. Set
  `BillingMode` to `PAY_PER_REQUEST` for an on-demand table, or give a
  `ProvisionedThroughput`. `Database::create_table` refuses it too, so Rust
  code that builds a `CreateTableRequest` needs `billing_mode` set. A
  `ProvisionedThroughput` built in code, or sent to the MCP `create_table`
  tool, now needs both units, each at least 1, as one in a client's JSON
  does, whether it is the table's or a GSI's, and gets the same `validation
  error detected` answer. One without them used to make the table or the
  index provisioned at 0 and 0.

  Whether the request names `PROVISIONED` or no billing mode, the missing
  throughput is reported ahead of a key attribute with no definition, as
  DynamoDB did in eu-west-2 on 29 November 2026, and ahead of an empty list
  of global or local secondary indexes, an attribute definition no key or
  index uses and a disabled stream given a view type, as it did in eu-west-2
  and us-west-2 on 2 December 2026. An `SSEType` or `StreamViewType` outside
  its enum and more than 50 `Tags` are reported ahead of the missing
  throughput, and the missing throughput ahead of an `OnDemandThroughput`,
  as DynamoDB answered in both regions on 2 December 2026. A reserved or
  repeated tag key is reported where more than 50 tags are. In 1.8.1 a
  request naming `PROVISIONED` reported the missing throughput ahead of more
  than 50 tags and an `OnDemandThroughput`, and one naming no billing mode
  with an `OnDemandThroughput` was refused for that.

  The MCP `create_table` tool makes the table on demand when given neither
  `billing_mode` nor `provisioned_throughput` and no index has a throughput
  with units, so an agent asking for a plain table still gets one. An index
  throughput of 0 and 0, as an on-demand table's describe gives, counts as
  none and is dropped. When only an index has units, the table is refused
  for its missing throughput. In 1.8.1 the tool made such a table
  provisioned with no throughput, so a table made through it with no
  billing mode now describes as `PAY_PER_REQUEST`, and an
  `on_demand_throughput` sent with no `billing_mode`, which was refused, is
  now taken for an on-demand table.

  A table in a schema file, for `dynoxide --schema` or `dynoxide import
  --schema`, with no `BillingModeSummary`, `BillingMode` or
  `ProvisionedThroughput` is made on demand, by the tool's rule, as a
  hand-written schema often leaves all three out. So is a saved
  DescribeTable of a table an earlier release created with neither, which
  Dynoxide describes that way. A hand-written file whose table has neither
  setting but whose GSI has units of its own loaded on 1.8.x, making the
  table provisioned with no throughput. It is now refused for the table's
  missing throughput, and the error names the table. A schema table
  `dynoxide --schema` can't create is now named in the startup error. A
  table already in the `--db-path` file is skipped before its schema is
  checked, so a database made from such a file still starts with it, and
  tables an earlier release created with neither stay in the file as they
  are.
- **UpdateTable refuses to disable a stream the table doesn't have.**
  `StreamEnabled: false` on a table with no enabled stream was accepted and
  did nothing. It is now a `ValidationException`, `Table has no stream to
  disable: TableName: <table>`, as on DynamoDB (eu-west-2, 2026-11-29, on a
  table that never had a stream). A table whose stream is already disabled
  wasn't captured and gets the same answer.
- **ListStreams refuses a `Limit` over 100.** A larger `Limit` was accepted.
  It is now a `ValidationException`, `One or more parameter values were
  invalid: Limit cannot be greater than the maximum allowed size: 100`, as on
  DynamoDB (eu-west-2, 2026-11-29).
- **A disabled stream stays, enabling a stream again makes a second one,
  and each stream holds only its own records.** UpdateTable with
  `StreamEnabled: false` made the stream vanish: DescribeStream and
  GetShardIterator answered `ResourceNotFoundException`, ListStreams stopped
  listing it and DescribeTable lost `LatestStreamArn`. Enabling a stream
  again gave the table a new ARN, and the stream under it returned every
  record the table had ever produced, and so did an old stream's ARN, which
  described the current stream
  ([#363](https://github.com/nubo-db/dynoxide/issues/363)). Deleting a table
  deleted its streams. Now, as on DynamoDB (eu-west-2, 2026-11-26 and
  2026-11-29):
  - DescribeStream reports the disabled stream as `DISABLED`, with the view
    type and the shard it had, and the shard has an `EndingSequenceNumber`.
  - DescribeTable keeps the stream's ARN as `LatestStreamArn` and has no
    `StreamSpecification`.
  - The stream's records can still be read, and the read ends: a page comes
    back with no `NextShardIterator`. A read past the end of an open shard
    still returns one with its empty page.
  - Enabling a stream again makes a new stream with a new ARN, which starts
    empty. The first stays `DISABLED` with its own view type and its own
    records, and an iterator handed out on it before the disable reads only
    those.
  - ListStreams lists every stream a table has had, newest first.
  - Deleting a table keeps its streams: the one it had enabled is listed and
    described as `DISABLED`. A table created again under the name gets a new
    stream, and ListStreams then lists all three.

  The rest wasn't captured and follows from the above:
  - Each stream returns the records written while it was enabled and no
    others, and each has a shard of its own. A record's `StreamViewType` is
    its stream's, not the table's current one.
  - A closed shard ends at its last record's sequence number, where
    DynamoDB's end was at or after it, and a stream that took no record ends
    where it starts. The page with no `NextShardIterator` is the one that
    reaches the end. A read from `LATEST` on a closed shard ends at once.
  - `TRIM_HORIZON` starts at the stream's own start, and every iterator
    names the stream it reads. An iterator from an earlier release names
    none: it reads the stream whose sequence numbers hold its position, or,
    from the start, the table's current stream. The `ShardId` forms from
    earlier releases (`shardId-00000001-<table>`, and the form an import
    used before 1.5.0) name no stream, so they are read through any of the
    table's stream ARNs, and return that stream's records only. Records an
    import wrote under the second form stay readable through the stream that
    holds them after the table's stream is disabled and enabled again.
  - ListStreams lists a disabled stream that is the only one its table has.
    With no `TableName`, tables come in name order.
  - `LatestStreamLabel` stays with `LatestStreamArn`, and UpdateTable answers
    the disabling request with the description DescribeTable then gives.
  - A deleted table's streams can still be read through their ARNs, where
    DynamoDB's reads of them were inconsistent, and the table created again
    under the name starts after their last record.

  The open that moves a file to schema version 14 records each table's
  stream from `_tables`, and that stream holds the records stored before,
  apart from a deleted table's.
  A stream an earlier release disabled, which it answered as missing, is now
  listed and described as `DISABLED`, can be read, and shows as its table's
  `LatestStreamArn`. Earlier releases kept no record of a deleted table, so
  a table deleted before the upgrade gets no stream and isn't listed. In a
  file where an earlier release deleted a table and created it again with a
  stream, the table gets one stream, holding the records of both, since they
  can't be told apart. Created again without a stream, it gets none, and a
  stream enabled on it later starts empty, so the deleted table's records
  aren't read through any stream, as they weren't before. Dynoxide keeps
  every stream and its records, where DynamoDB documents that a stream's
  records go after 24 hours.

  The MCP tools follow. `describe_table`'s `stream_enabled` says whether a
  stream is enabled now, `list_streams` takes `exclusive_start_stream_arn`
  and `describe_stream` takes `exclusive_start_shard_id`.
- **An open shard has a start and no end.** DescribeStream gave a shard no
  `SequenceNumberRange` members until its first record, and from then on its
  first and last records' numbers. A shard now has a `StartingSequenceNumber`
  from the moment its stream is enabled, below its first record's number, and
  no `EndingSequenceNumber` until the stream is disabled, as on DynamoDB
  (eu-west-2, 2026-11-29). A table's first stream starts at
  `100000000000000000000`. `AT_SEQUENCE_NUMBER` and `AFTER_SEQUENCE_NUMBER`
  accept a shard's `StartingSequenceNumber`, and read from its first record.
- **A stream ARN names one stream of its table.** DescribeStream and
  GetShardIterator read only the table name from a stream ARN, so any label
  reached the table's stream. A table can now have several streams, so the
  label is read too, and an ARN whose label none of them has gets the two
  missing-stream answers under Fixed below. That wasn't captured for these
  two operations. It was for the tag operations, in the next entry.
- **A stream has tags of its own.** TagResource, UntagResource and
  ListTagsOfResource given a stream's ARN worked on its table's tags. They
  now work on the stream's own, and neither shows in the other's list, as on
  DynamoDB (eu-west-2, 2026-11-29). TagResource and ListTagsOfResource given
  a stream ARN whose label none of the table's streams has now answer
  `ResourceNotFoundException`, `Requested resource not found: ResourceArn:
  <arn> not found`, as captured there. Tags already put on a table through
  its stream's ARN stay on the table. Not captured:
  - UntagResource refuses such an ARN too, with `Requested resource not
    found`, its answer for a table that doesn't exist.
  - A stream's tags are merged and limited to 50 as a table's are.
  - A disabled stream keeps its tags and can still be tagged, and a stream
    enabled after it starts with none.
  - A deleted table's stream can still be read, but its tags can't be
    listed or changed: the three operations answer its ARN as they answer
    a table that doesn't exist.

- **A Query or Scan of a global secondary index refuses a projection naming
  an attribute the index doesn't hold.** A `ProjectionExpression` or
  `AttributesToGet` naming one used to return each item without it. It is now
  refused with `One or more parameter values were invalid: Global secondary
  index gsi1 does not project [dropped]`. The index keys and the table keys
  are always held. Captured in eu-west-2 on 2026-11-29, for a
  `ProjectionExpression` on both operations and for `AttributesToGet` on a
  Query. These follow without a capture of their own:
  - `AttributesToGet` on a Scan, and a path such as `dropped.a`, which counts
    as `dropped`.
  - The order of the list when it names more than one attribute, which is the
    order they were asked for. DynamoDB's refusal of a PartiQL statement
    naming two listed them in an order that followed neither the statement
    nor the alphabet, and was the same for both orders of the statement
    (captured 2026-11-14). If a Query's list is built the same way, the order
    asked for is wrong for one of the two orders a pair can be asked in.
  - Where the refusal falls among the other checks. On a Scan it comes ahead
    of the checks on `ExclusiveStartKey`, beside the refusal of
    `Select: ALL_ATTRIBUTES`, which was captured there on 20 October 2026. A
    Scan with such a projection and a malformed or wrongly typed start key
    used to be answered for the key and is now answered for the projection.
    On a Query it comes after the checks on the start key and the key
    condition, after the refusal of a filter on a key attribute and after the
    refusal of `ConsistentRead` on a global secondary index. Both operations
    refuse before anything is read, so a Query of a partition holding nothing
    is refused too.
- **A Query of an index refuses a filter on an attribute the index doesn't
  hold.** `FilterExpression: dropped = :d` used to match nothing. On a global
  or a local secondary index it is now `One or more parameter values were
  invalid: Secondary index gsi1 does not project one or more filter
  attributes: [dropped]`. A Scan of the index still accepts the filter, as
  DynamoDB's does. Captured in eu-west-2 on 2026-11-29. The filter is refused
  on a local secondary index even when the Query reads its items from the
  table (next entry), because a `ProjectionExpression` names the attribute
  or `Select` is `ALL_ATTRIBUTES`: the filter runs on what the index holds
  (captured eu-west-2 and us-west-2, 30 November 2026). Under
  `Select: ALL_ATTRIBUTES` such a filter used to read the item and could
  match. These were not captured:
  - A legacy `QueryFilter` naming such an attribute. It is never refused, and
    reads what the Query read. On a global secondary index, and on a local
    one that reads the index alone, it matches nothing, as before. Where
    `AttributesToGet` names an attribute a local secondary index doesn't hold,
    it now reads the item from the table and can match, where it used to
    match nothing.
  - The order of the list when the filter names more than one attribute. It
    is alphabetical, where the same refusal of a PartiQL statement lists them
    in the statement's order.
  - Where the refusal falls among the other checks: after the same checks as
    the projection's refusal above, and after that refusal when a Query is
    owed both.
- **A Query of a local secondary index reads an attribute the index doesn't
  hold from the table.** A `ProjectionExpression` naming one used to return
  each item without it and charge the index alone. Each item is now read from
  the table, as `Select: ALL_ATTRIBUTES` already did, and the reads are
  charged to the `Table` arm of `ConsumedCapacity`. Naming only what the index
  holds still reads the index alone. Captured in eu-west-2 on 2026-11-29.
  `AttributesToGet` does the same without a capture of its own. Where a page
  ends moves with the fetch, and was not captured either: the page is cut at
  1 MB on the bytes of the items read from the table, as it already was under
  `Select: ALL_ATTRIBUTES`. Eight items of 300,000 bytes read with
  `ProjectionExpression: payload` used to come back on one page and now come
  back four and four. Three hundred items of 299 bytes still come back on one
  page, for 300 read units on the `Table` arm of a strongly consistent read.
- **Each item a local secondary index Query reads from the table is charged
  rounded up to 4 KB on its own.** The items' bytes used to be added up and
  rounded once. Items of 1,024, 5,120 and 9,216 bytes now cost the table
  1 + 2 + 3 = 6 read units under `Select: ALL_ATTRIBUTES`, where they cost 4,
  and 3 on a read that isn't strongly consistent. The index arm is unchanged:
  its entries are still added up and rounded once. Captured in eu-west-2 on
  2026-11-29.
- **A Scan of a local secondary index reads what the index doesn't hold from
  the table.** A `ProjectionExpression` or `AttributesToGet` naming an
  attribute the index doesn't hold used to return each item without it, and
  `Select: ALL_ATTRIBUTES` used to return only what the index holds. Each item
  is now read from the table, as on a Query. None of this was captured on
  DynamoDB for a Scan. It follows the API reference, which says under `Select`
  that a Query or Scan of a local secondary index fetches such attributes from
  the table, and the Query capture above for what the fetch costs:
  - Each item read is charged to the `Table` arm of `ConsumedCapacity`,
    rounded up to 4 KB on its own. Every entry the Scan walks is fetched and
    charged, whatever a filter goes on to keep.
  - A page is cut at 1 MB on the bytes of the items read from the table.
    Eight items of 300,000 bytes come back four to a page, where their
    entries fit on one.
  - An unkeyed PartiQL `SELECT` from the index already returned these items.
    It differs on the page: the PartiQL read is not cut at 1 MB, so it
    returns the eight large items at once.

  Captured since for a Scan, in eu-west-2 and us-west-2 on 30 November 2026,
  on a KEYS_ONLY index of three entries whose items are 1, 2 and 3 units:
  - **The filter reads the item fetched.** A filter on an attribute the index
    doesn't hold sees the fetched value when the Scan fetches, and the
    attribute is absent when it doesn't. It used to read the entry, and match
    nothing, either way. A filter that keeps nothing doesn't move where a
    page is cut at 1 MB.
  - **The index's arm.** A Scan of a local secondary index is charged on the
    index's arm whether or not it fetches, with the `Table` arm at 0 when it
    fetches nothing. One that reads the index alone used to report its
    entries as a `Table` figure with no `LocalSecondaryIndexes` arm.
  - **A whole Scan is charged by partition.** A Scan from the start that
    reaches the end, not a parallel one, charges the index each partition's
    entries rounded up to 4 KB by itself and a unit for each partition that
    holds none: 4 on that index, 2 when not strongly consistent. When it
    fetches, the table is charged the items and a unit for each of those
    empty partitions: 9, so 13 in all, or 6.5 when not strongly consistent.
    That the table's 9 is the items' 6 and a unit for each of the three
    empty partitions is inferred. A page a `Limit` cuts is charged its
    entries rounded once and the items it fetched: Limit 1 costs 1 and 1,
    Limit 2 costs 1 and 3, and Limit 3 costs 1 and 6, or 1 and 0 with
    nothing to fetch.
  - **Not changed.** An unkeyed PartiQL `SELECT` from the index still filters
    on the entry. It is charged as the Scan is, which is inferred. A
    parallel Scan of a local index, and a Scan resumed from an
    `ExclusiveStartKey`, are charged on the entries rounded once.

- **A secondary index key value is held to the size of a table key.** A write
  that set a global secondary index's partition key attribute to more than
  2,048 bytes was accepted and the item stored. It is now refused with
  `One or more parameter values were invalid: Size limit exceeded for Index
  Key gpk Actual Size: 2049 bytes Max Size: 2048 bytes IndexName: gsi1`, and
  nothing is written: a BatchWriteItem is refused whole. DynamoDB gave that
  answer to BatchWriteItem and UpdateItem in eu-west-2 on 29 November 2026,
  each time to a request with nothing else wrong with it. The rest is taken
  from that capture and was not captured:
  - PutItem, a transaction's Put and Update (as a `ValidationError`
    cancellation reason), a PartiQL INSERT and UPDATE and an import get the
    same answer. An import fails whole, so data an earlier release stored
    with an index key over the limit cannot be imported again as it is.
  - A sort key attribute of a global or local secondary index is held to
    1,024 bytes in the same words. That is the table sort key's limit,
    inferred for an index.
  - A table's own key attribute keeps the table's limits when an index uses
    it too. A table partition key that is also an index's sort key can still
    be 2,048 bytes long, on every route.
  - Each attribute of a multi-attribute index key is held to the limit on its
    own.
  - An item is refused for an oversized index key even when it would not be
    in the index, because the index's other key attribute is absent.
  - A request with another fault as well is still answered for that fault:
    the limit is checked last, just before the write. In a transaction it is
    reported only when nothing else cancels the transaction.
  - An update is refused when its statement names the attribute, even to
    write the value already stored. An update that does not name it is not
    refused for an oversized value the item already holds, whether an earlier
    release stored it or it was there before the index was created.
- **An item's local secondary index entries count towards the 400 KB
  limit.** On a table with a local secondary index every write sized the item
  alone, so a 390,000-byte item was stored beside an ALL-projected index
  entry of the same size. A write now adds the size of each index entry the
  item has, and is refused when the total is over 409,600 bytes: `Item size
  has exceeded the maximum allowed size` from PutItem and BatchWriteItem,
  which stores none of the batch, and `Item size to update has exceeded the
  maximum allowed size` from UpdateItem. DynamoDB gave those answers for one
  ALL-projected index in eu-west-2 on 29 November 2026, each time to a
  request with nothing else wrong with it. The rest is taken from that
  capture and was not captured:
  - DynamoDB documents the limit as the table's, so the other routes that
    write an item are held to it too, each in the words it uses for an item
    over 400 KB: a transaction's Put (a ValidationException for the whole
    request) and Update (a `ValidationError` cancellation reason), a PartiQL
    INSERT and UPDATE on their own, in BatchExecuteStatement and in
    ExecuteTransaction, and an import, which fails whole.
  - Where exactly DynamoDB draws the line, and how it counts a KEYS_ONLY or
    INCLUDE entry or several indexes. An entry is counted at the size of what
    the index stores.
  - A request with another fault as well is still answered for that fault:
    the entries are counted last, just before the write, and in a transaction
    only when nothing else cancels it.
  - Which refusal a request over more than one of these limits gets. An item
    over the limit with its index entries is refused for that ahead of an
    oversized index key, and a BatchWriteItem over a limit in more than one
    table is answered for the table whose name sorts first, so the same
    request gets the same answer each time.

  A database written by an earlier release can hold an item that is over the
  limit with its index entries. It can be read, deleted, taken out of the
  index or shrunk until it fits. Any other write to it is refused, including
  an update that makes it smaller but leaves it over the limit.
- **PutItem refuses an attribute name over 65,535 bytes.** A longer name was
  stored. It is now refused with `1 validation error detected: Attribute name
  is too large, must be less than 65536 bytes`, as DynamoDB refused it in
  eu-west-2 on 29 November 2026. The check covers the top-level attribute
  names of a PutItem item, which is what was captured. The other write paths,
  and names nested inside a map, are not checked. The captured request had
  nothing else wrong with it, so the name is checked last: a PutItem with
  another fault as well, from a missing table to a failing condition, is
  still answered for that fault.
- **UpdateItem refuses more than 2 MB of `ExpressionAttributeValues`.** A
  request whose placeholder names and values come to more than 2,097,152
  bytes was accepted. It is now refused with `1 validation error detected:
  ExpressionAttributeValues exceeds max size` and the item is left as it was.
  DynamoDB applied 1,900 KB of values and refused 2,940 KB in eu-west-2 on
  29 November 2026; the boundary between the two is the documented 2 MB, not
  a measured one. Other operations are not checked. The refused request had a
  condition that passed and an update that would otherwise have been applied,
  so the values are sized last, just before the write: a request with another
  fault as well, from an unused value to a failing condition, is still
  answered for that fault. An update that would store nothing, REMOVE and
  DELETE alone at a key with no item, is refused the same way.
- **An import refuses an item over 400 KB.** An item over 409,600 bytes was
  imported and stored as it was, and any later update that left it over the
  limit was refused. An import (the `import` command, `Database::import_items`
  and the MCP `bulk_put_items` tool) now refuses it with `Item size has
  exceeded the maximum allowed size`, PutItem's words, as it already refuses
  an item over the limit with its local secondary index entries, and fails
  whole. An import has no DynamoDB counterpart, so none of this was captured.
  Under `--continue-on-error` the item is left out and the rest imported (see
  the next entry).
- **`import --continue-on-error` leaves out only the items it refuses.** The
  flag worked by the batch of up to 10,000 items of one table: one refused
  item dropped its whole batch, sound items with it, with one warning such as
  `Batch import error for 'Users': Item size has exceeded the maximum allowed
  size`, and the run exited 0, so a small import could finish with an empty
  table. Now a batch that fails for an item the import refuses is sent again
  without that item, and the rest of it is imported. That covers every item
  the import refuses: a missing key or one of the wrong type, an index key of
  the wrong type, an invalid value, an item over 400 KB and an index key over
  its size limit. Each item left out is named in a warning with its table and
  its key, as it would have been written:

  ```
  table 'Users': skipped the item with key {"pk":{"S":"USER#16"},"sk":{"S":"PROFILE"}}, which the import refused: Item size has exceeded the maximum allowed size
  ```

  An item holding no key is `an item with no key`. The summary adds a
  `Refused:` line with the count, and `ImportSummary` and `TableImportResult`
  carry it (see Breaking (Rust API)). With `--mcp`, the `import` object
  `get_database_info` returns has it as `refused`, beside `skipped`. What the rules saw of an item left out
  counts for nothing, as for a batch that rolled back: a value it kept, a
  rule that only matched it, or its key. A batch with nothing refused is sent
  once, and each batch is still written in one transaction. A batch that
  fails for any other reason, such as a storage error, is dropped whole and
  reported as before. Without the flag the import still fails whole, and its
  error now names the item, for example `Batch import error for 'Users': Item
  size has exceeded the maximum allowed size (the item with key
  {"pk":{"S":"USER#16"},"sk":{"S":"PROFILE"}})`. `Database::import_items` and
  the MCP `bulk_put_items` tool have no such flag and still fail whole.
- **`if_not_exists` can no longer fall back to a `list_append`.**
  `SET c = if_not_exists(c, list_append(:a, :b))` was accepted. It is now
  refused with `1 validation error detected: Invalid UpdateExpression: The
  function is not allowed to be used this way in an expression; function:
  list_append`, as DynamoDB refused it in eu-west-2 and us-west-2 on
  30 November 2026 with `c` present. The Update of a transaction refuses it
  too, as DynamoDB did in eu-west-2 on 4 December 2026: `Invalid
  UpdateExpression: The function is not allowed to be used this way in an
  expression; function: list_append`, without the envelope and not wrapped in
  a `TransactionCanceledException`.

  A pair of parentheses around the inner `list_append` no longer gets it past
  either refusal: `list_append((list_append(#l, :a)), :b)` and
  `if_not_exists(c, (list_append(:a, :b)))` were accepted and are now refused
  in the same words, on UpdateItem and in a transaction. One pair around a
  `list_append` that nests nothing, `SET #l = (list_append(#l, :a))`, is
  still accepted. Captured against eu-west-2 on 4 December 2026.

- **A new index's backfill leaves out items whose key is of the wrong type.**
  An item holding a number where the new index declares a string used to be
  indexed under the number. It is now left out of the index and kept in the
  table, as eu-west-2 did on 29 November 2026. A table restored from a
  backup or to a point in time builds its indexes the same way, so such an
  item stays out of the restored copy of the index, and out of an index an
  override keys on an attribute the item holds with another type. That a
  restore does this is inference.
- **UpdateItem refuses an update that keeps an index key of the wrong type.**
  An item can hold one if it was written before the index existed or, with
  strict timing on, while it was being created. Once the index is active,
  which by default is as soon as it is added, an update that leaves the
  attribute as it is gets `ValidationException` with `The update expression
  attempted to update the secondary index key to unsupported type`, and one
  that sets the attribute to a value of the declared type is accepted
  (eu-west-2, 29 November 2026). These updates used to be accepted. What was
  captured is an UpdateItem `SET` of another attribute on an item holding a
  number under a string key. The rest follows from it without a capture: an
  update that removes the attribute is accepted; a key of any other wrong
  type, the legacy `AttributeUpdates` form, an index with two key attributes
  of which one stays mistyped, a TransactWriteItems Update and a PartiQL
  `UPDATE` all get the same refusal; and an update that writes the attribute
  itself, even to the wrong-typed value it already holds, gets the `Type
  mismatch for Index Key` message any write of that value gets. A database
  written by an earlier release can hold such an item with an entry in the
  index, because the backfill used to index it. The entry stays where it is
  and stays readable, and the item is refused the same updates until its key
  is fixed.
- **UpdateTable refuses the index changes DynamoDB refuses.** These requests
  used to be accepted and are now answered as DynamoDB answered them in
  eu-west-2 on 29 November 2026, except where a line says the answer is
  extended from what was sent:
  - More than one index create or delete in a call, in any mix, gets
    `LimitExceededException` with `Subscriber limit exceeded: Only 1 online
    index can be created or deleted simultaneously per table`. The actions
    are counted before the indexes are looked up, so two deletes of indexes
    the table never had get this too. It used to take six actions.
  - A new index on a provisioned table needs its own
    `ProvisionedThroughput`: `Both ReadCapacityUnits and WriteCapacityUnits
    must be specified for index: <name>`. The throughput was ignored before
    and is now stored and described until the table switches to on demand,
    when it is dropped and the index is described at 0/0 again. An index made
    with its table keeps its throughput through such a switch, as it always
    has. What DynamoDB describes for either after a switch wasn't captured.
    On an on-demand table it is refused
    with `Neither ReadCapacityUnits nor WriteCapacityUnits can be specified
    for index: <name> when BillingMode is PAY_PER_REQUEST`. DynamoDB was sent
    an index with no throughput at all. One naming a single unit, or
    neither, gets the same message by extension. A table an earlier
    release created with neither a billing mode nor throughput, which
    CreateTable now refuses, takes an index without any, and keeps an index's throughput only when it
    names both units. A capacity above 1,000,000,000,000 is still accepted
    for an index, as it is on CreateTable, where the table's own is refused.
  - A new index's `ProvisionedThroughput` with a unit below 1 gets
    `ValidationException`. For a read unit of 0 that is `1 validation error
    detected: Value '0' at
    'globalSecondaryIndexUpdates.1.member.create.provisionedThroughput.readCapacityUnits'
    failed to satisfy constraint: Member must have value greater than or
    equal to 1`, the words an Update action's unit gets. 1.8.1 accepted it and
    made the index. This wasn't sent to DynamoDB: AWS's API reference gives
    each capacity unit a minimum of 1.
  - An `INCLUDE` projection with no `NonKeyAttributes`: `ProjectionType is
    INCLUDE, but NonKeyAttributes is not specified`.
  - The same name twice in the request's `AttributeDefinitions`: `Attribute
    Name is duplicated: <name>`. DynamoDB was sent this beside an index
    create; Dynoxide answers it on any UpdateTable carrying the list. A
    definition that clashes with one the table already stores is still
    accepted, and the stored type still wins.
  - A 21st global secondary index: `LimitExceededException` with `Subscriber
    limit exceeded: Number of global secondary indexes exceeds per-table
    limit of 20`.
- **A table's indexes can project 100 attributes between them.** CreateTable
  refuses more with `Number of projected attributes in all indexes exceeds
  limit of 100, number of projected attributes:<count>`, as DynamoDB did in
  eu-west-2 on 29 November 2026 for a table of global secondary indexes. A
  name projected into two indexes counts twice. Two things are extended from
  that capture: local secondary indexes count against the same budget, and
  UpdateTable applies the rule, with CreateTable's message, to an index added
  later.
- **A request body over 16 MiB gets DynamoDB's 413.** The DynamoDB listener
  answered it with `413 Payload Too Large`, a `text/plain` body (`Failed to
  buffer the request body: length limit exceeded`) and the connection kept
  open. It now answers `413 Request Entity Too Large` with no body, no
  `Content-Type`, `Content-Length: 0` and `Connection: close`, which is
  DynamoDB's answer to a body one byte over 16 MiB, ahead of authentication.
  The MCP HTTP server's 413 keeps its body and takes the same reason phrase.
  The `http-server` and `mcp-server` features name `hyper` directly to set
  the phrase. It was already in the tree through `axum`, so no crate is
  added.

### Added

- **The browser engine serves every operation except bulk put.**
  `@dynoxide/wasm-engine` now answers TransactWriteItems, the tag
  operations and tags on CreateTable, the streams operations, time to live,
  on-demand backups, point-in-time recovery, resource policies, Contributor
  Insights, DescribeLimits and DescribeEndpoints, through the same handlers
  as the native engine and with the same messages. Where it used to refuse
  a CreateTable or UpdateTable carrying a stream specification or tags, it
  now applies them. Nothing in the Worker sweeps expired items, as nothing
  does on the native server, and a stream is read by polling GetRecords. The
  bulk put operations still answer with an `UnsupportedOperation` envelope.
  `dispatchHttp` now answers for the region a request was signed for, as the
  native server does, so the ARNs it returns and each stream record's
  `awsRegion` name that region where they named `dynoxide`. See
  [WebAssembly](docs/wasm.md).
- **The `bulk-put` and `bulk-put-ion` features, and the S3 root folder.** Bulk
  put reads its input from a local folder that stands in for S3: bucket `b`
  is the folder `b` inside it, and an object's key is its path below that.
  Start Dynoxide with `--s3-root <folder>` or `DYNOXIDE_S3_ROOT` (on the
  top-level command, `serve`, `mcp`, and `import` with `--serve` or `--mcp`),
  or call `Database::with_s3_root` on a library database. A path that isn't
  an existing folder stops Dynoxide from starting, naming the path. Every
  native build has the flag, but one without `bulk-put` refuses it and stops,
  naming the feature.
  `bulk-put` reads DynamoDB JSON input, plain or compressed with GZIP or ZSTD,
  using the `flate2` and `zstd` crates the import already uses, and `libc`,
  which the MCP server already uses.
  `bulk-put-ion` adds Amazon Ion text input and the `ion-rs` dependency
  (Apache-2.0). Both are on by default and in `full` and `encrypted-full`, and
  neither builds with `wasm-sqlite`. Build with `--no-default-features` and
  the features you need to leave either out.

- **StartBulkPutItems, DescribeBulkOperation, ListBulkOperations and
  CancelBulkOperation.** A start reads DynamoDB JSON or Ion objects under a
  bucket and key prefix in the S3 root folder and writes each record on a
  background thread through PutItem, so it writes stream records with their
  millisecond times, index entries and, with point-in-time recovery on, the
  restore journal. It answers at once with the operation `IN_PROGRESS`, and
  Describe follows it to `COMPLETED`, `COMPLETED_WITH_ERRORS`, `CANCELLED` or
  `FAILED`. Refused records and condition failures go to gzip reports in the
  output bucket, with a manifest per operation, in DynamoDB's layout. The
  start's refusals, the token replays, the cancel and list answers, the Ion
  type rules, the stopped-object and report formats and the metering follow
  DynamoDB as captured in eu-west-2 and us-west-2 on 2 December 2026; what
  wasn't captured, and what differs because the input is a local folder, is
  listed in [bulk put](docs/bulk-put.md). On one laptop 100,000 records into
  a file-backed table with a `NEW_AND_OLD_IMAGES` stream took 11 seconds.
  Without the `bulk-put` feature the four operations still answer, and a
  start is refused naming the feature. The library has the same four as
  `Database` methods, and `Database::stop_bulk_operations`, which an
  application calls before dropping its last handle; the `dynoxide` binary
  calls it when its server stops.

- **MCP tools `start_bulk_put_items`, `describe_bulk_operation`,
  `list_bulk_operations` and `cancel_bulk_operation`,** reading from the
  folder given by `--s3-root`. `--read-only` refuses the start and the cancel.
  The existing `bulk_put_items` tool, which writes items given in the call,
  now names `start_bulk_put_items` in its description, and the other way
  round. The server has 55 tools.

- **GetShardIterator takes `AT_TIMESTAMP`.** With a `Timestamp` in seconds
  since the epoch, the iterator starts at the first record written at or
  after that time, compared with each record's write time to the millisecond
  as DynamoDB compares it, not with the whole second its
  `ApproximateCreationDateTime` shows. A record a release before 1.9.0 wrote
  holds whole seconds only, and counts as written at the last millisecond of
  its second. A time before the stream's first record starts where
  `TRIM_HORIZON` does. After the last record, an enabled stream returns no
  records and a `NextShardIterator` that reads the next one written, and a
  disabled stream returns no records and no `NextShardIterator`. A missing,
  `null`, zero or negative `Timestamp`, one more than a second after the
  clock, a `Timestamp` with another iterator type, a `SequenceNumber` with
  `AT_TIMESTAMP`, and a `Timestamp` that isn't a JSON number each get
  DynamoDB's answer. All of these were captured in eu-west-2 and us-west-2 on
  2 December 2026, except the allowance of exactly 1 second, which is an
  inference: DynamoDB accepted a time 1 second ahead and refused one 2
  seconds ahead. The MCP `get_shard_iterator` tool takes `timestamp`.
  [streams.md](docs/streams.md#reading-from-a-time) has the details.

- **CreateBackup, DescribeBackup, ListBackups, DeleteBackup and
  RestoreTableFromBackup.** These used to get `UnknownOperationException`. A
  backup copies its table's items into the database file, with what a
  restore needs of the table's schema, and outlives the table. As the
  conformance suite's on-demand backup file pins them, from runs on DynamoDB:
  - CreateBackup answers `CREATING`, and DescribeBackup `AVAILABLE` from its
    first call, with the backup's name, the `USER` type and the source
    table's name, key schema and billing mode. DeleteBackup answers the
    backup with status `DELETED`, and it is gone from DescribeBackup and
    ListBackups at once.
  - A backup that doesn't exist gets `BackupNotFoundException` `Backup not
    found: <arn>` from DescribeBackup, DeleteBackup and
    RestoreTableFromBackup. CreateBackup of a table that doesn't exist gets
    `TableNotFoundException` `Table not found: <name>`, and ListBackups of
    one lists nothing.
  - A restore to the name of a table that exists gets
    `TableAlreadyExistsException` `Table already exists: <name>`.
  - A restored table has the source's key schema, attribute definitions,
    billing mode and the items backed up, and starts without its tags,
    stream, time to live setting or deletion protection. The answer says
    `CREATING`, and DescribeTable gives the table's `RestoreSummary` for the
    rest of its life.
  - With strict timing on, a restored table is `CREATING` until its second
    DescribeTable or the eighth other request about it, each of the three
    refusals below counting as one, so a client that only resends a refused
    request gets through. Until then another restore to its name gets
    `TableInUseException` `Table: <name> is already being restored from
    backup: <arn>`, and DeleteBackup of its backup gets
    `BackupInUseException` `Backup is being used to restore table: <arn>`.
    A restore from the same backup to another name gets
    `BackupInUseException` `Backup is being used to restore another table:
    <arn>`, which was captured on DynamoDB in eu-west-2 and us-west-2 on 3
    December 2026, after the checks for a target being restored and a
    target that exists. With it off the restore is finished when it answers.

  Beyond the file, following DynamoDB's API reference: a restored table also
  takes the source's provisioned and on-demand throughput and its secondary
  and vector indexes, and not its table class, encryption settings, resource
  policy or contributor insights. CreateBackup of a table still being
  created (strict timing on) gets `TableNotFoundException`. ListBackups lists
  in creation order and honours `TableName`, `Limit` (1 to 100) with
  `LastEvaluatedBackupArn` and `ExclusiveStartBackupArn`, the two time
  bounds (the lower inclusive, the upper exclusive) and `BackupType`
  (`USER` when absent; `SYSTEM` and `AWS_BACKUP` list nothing). The restore
  overrides are applied as the API reference describes them:
  `BillingModeOverride`, `ProvisionedThroughputOverride` and
  `OnDemandThroughputOverride` replace the source's settings, and
  `GlobalSecondaryIndexOverride`, `LocalSecondaryIndexOverride` and
  `VectorIndexOverride` list the source's indexes to keep, an empty list
  keeping none. Captured on DynamoDB in eu-west-2 and us-west-2 on 3
  December 2026, a global index named as in the source may take another key
  schema, and the restored index is built on it, so its Query and Scan
  return what they return from a table made with that index; another
  projection is refused with `ValidationException` `Invalid Request: Index
  <name> does not match a secondary index that existed in the source table
  and cannot be created during the restore operation`; and a change to its
  `ProvisionedThroughput` alone is applied. A local index follows the same
  rule, and a vector index given another attribute, search schema,
  dimension count, distance function or projection is refused, since it
  would start without the source's vectors: both are inference. The table a
  restore makes is checked as CreateTable checks one, with or without
  overrides, and refused in CreateTable's words, so a provisioned source
  with units on its indexes but none of its own needs a
  `ProvisionedThroughputOverride` or `BillingModeOverride`, and an index
  override keyed on an attribute the source doesn't define is refused as
  CreateTable refuses an undefined key attribute. An index the source
  doesn't have, a vector index given another structure and a
  `WarmThroughput` in a global index override are refused with
  `ValidationException` in Dynoxide's own words. `SSESpecificationOverride`
  is accepted and ignored. A
  source whose row stores no throughput and no index with units, which only
  a release from before CreateTable required one can have made, is restored
  on demand. Each item is sized for the restored table's own vector indexes,
  so `TableSizeBytes` is what a table made with those indexes reports. A restore writes the table in one write transaction and holds the write lock
  until it has finished; a restored table's rows are stored as writes store
  them, so every Scan, parallel Scan segment and index Query returns what it
  returns from the source, in the same order. `TableInUseException`,
  `TableAlreadyExistsException`, `BackupInUseException`,
  `BackupNotFoundException` and `TableNotFoundException` are new
  `DynoxideError` variants. Each operation has a `Database` method and an MCP
  tool, and the wasm engine serves them.
- **DescribeContinuousBackups, UpdateContinuousBackups and
  RestoreTableToPointInTime.** These used to get `UnknownOperationException`.
  With point-in-time recovery on, every write to a table is journalled in
  the database file, and a restore makes a new table holding the items as
  they were at any time in the window. As the conformance suite's continuous
  backups file pins them, from runs on DynamoDB:
  - A new table answers `PointInTimeRecoveryStatus` `DISABLED`. Once
    UpdateContinuousBackups has
    answered it is `ENABLED`, with `RecoveryPeriodInDays` 35 and both
    restorable times. Enabling what is enabled is accepted.
  - `EarliestRestorableDateTime` is the second recovery was turned on in.
    `LatestRestorableDateTime` is that same second at first, and five
    minutes behind the clock once that is later. A restore accepts any time
    from the earliest to now, so a moment seconds old can be restored to at
    once. The journal starts when recovery is turned on, not at the start of
    that second, so a restore to a time in that second holds a write made
    earlier in it, before recovery was on. Refusing those times would
    refuse the earliest restorable time itself, which the suite restores to.
  - A restored table holds the source's items as they were at that time,
    with its key schema, attribute definitions and billing mode, and
    point-in-time recovery off. The answer says `CREATING`, with a
    `RestoreSummary` naming the source's ARN and the time.
  - A table that doesn't exist gets `TableNotFoundException` `Table not
    found: <name>` from all three, and a source with recovery off
    `PointInTimeRecoveryUnavailableException` `Point in time recovery is not
    enabled for table '<name>'`. A restore with neither or both of
    `RestoreDateTime` and `UseLatestRestorableTime` gets DynamoDB's
    `ValidationException`, checked before the source. A time outside the
    window gets `InvalidRestoreTimeException`, quoting the time asked for and
    both ends of the window, before the target's name is checked; a target
    that exists gets `TableAlreadyExistsException`.
  - With strict timing on, a restored table is `CREATING` until its second
    DescribeTable or the eighth other request about it, and another restore
    to its name gets `TableInUseException` `Table is in the process of being
    created: <name>`. That refusal counts as a request about the table, so
    resending it gets through in the end.

  Beyond the file, following DynamoDB's API reference:
  `ContinuousBackupsStatus` is always `ENABLED`. `UseLatestRestorableTime`
  restores to the latest restorable time reported, so it leaves out the
  writes of the last five minutes. `RecoveryPeriodInDays` is 1 to 35 and 35
  when left out, even when recovery is already on with another, and the window
  never reaches back further than the period. A shorter period moves the
  window's start forward at once, and a longer one doesn't move it back over
  writes the shorter one let go. `SourceTableArn` names the source as
  `SourceTableName` does, and a request naming the source both ways, or
  neither, is refused with `ValidationException` in Dynoxide's own words.
  `TargetTableName` takes a name only, on both restores: a table's ARN there
  is refused at `targetTableName` for the name's pattern, before the backup
  or the source is looked up, as CreateTable refuses an ARN as its
  `TableName`. That is inference.
  The restore overrides are those of a restore from a backup, applied and
  checked the same way. The restored table takes the source's indexes and
  throughput as they are when the restore runs, which the API reference's
  page for the operation says; the developer guide's page on restoring to a
  point in time says the settings at the restore point. Turning recovery
  off, or deleting the table, discards its journal.

  The journal costs time and room. Triggers on each table with recovery on
  write one row for every item written, holding the item as it was before,
  so a put to such a table took 20 to 25 µs longer in two measurements on one
  laptop, a third to a half as long again, and a table with recovery off
  costs nothing. The journal grows with each write by the item as it was,
  its key and about 120 bytes more: 179 bytes a write for an item of 16
  bytes. Rows older than the period are removed only when
  UpdateContinuousBackups runs for the table, so a journal holds every write
  since the last such call. A restore
  writes the table in one write transaction and holds the write lock until it
  has finished. A time is placed by the database's clock; after the clock has
  been set back, a restore holds every write made up to the last one stamped
  at or before the time asked for. `PointInTimeRecoveryUnavailableException`
  and `InvalidRestoreTimeException` are new `DynoxideError` variants. Each
  operation has a `Database` method and an MCP tool, and the wasm engine
  serves them and writes to a table with recovery on, whichever build turned
  it on.
- **PutResourcePolicy, GetResourcePolicy and DeleteResourcePolicy.** These
  used to get `UnknownOperationException`. A table's policy is kept with its
  revision and enforced nowhere, and goes when the table is deleted. As the
  conformance suite's resource policy file pins them, from runs on DynamoDB:
  - A `ResourceArn` that doesn't start `arn:` gets `ValidationException`
    `One or more parameter values were invalid: ARNs must start with 'arn:':
    <arn>`, the ARN of another service `... Invalid resource Arn: <arn>`, and
    a table that doesn't exist `ResourceNotFoundException` `Requested
    resource not found: Table: <name> not found`.
  - A table with no policy gets `PolicyNotFoundException` `Resource-based
    policy not found for the provided ResourceArn: <arn>` from
    GetResourcePolicy. DeleteResourcePolicy succeeds there with no
    `RevisionId`.
  - `ExpectedRevisionId` makes a put or a delete conditional on the revision
    attached, `NO_POLICY` standing for none. A condition that doesn't hold is
    refused with `PolicyNotFoundException`, the message naming the revision
    found or saying the table has no associated policy.
  - A policy of more than 20,480 bytes, counted as sent with its whitespace,
    gets `One or more parameter values were invalid: Maximum policy size of
    20480 bytes exceeded`.
  - The document comes back compact, `Version` and `Statement` first, each
    statement's `Sid`, `Effect`, `Principal`, `Action` and `Resource` first,
    other keys as sent, and a one-element `Action` array as the string.
    Putting the attached document again returns its revision.

  Beyond the file: a revision is a time in milliseconds, each later than the
  last; an ARN in another region than the request's is refused as an invalid
  resource ARN; and a document that isn't a JSON object gets `One or more
  parameter values were invalid: Invalid policy document`. Following
  DynamoDB's documentation, not a capture: a stream's ARN takes a policy of
  its own, beside its table's and going with the table, and an index's ARN
  is refused as an invalid resource ARN. A stream ARN with a label the table
  has never had gets `ResourceNotFoundException` `Requested resource not
  found: Stream: <arn> not found`, the words DescribeStream uses. `PolicyNotFoundException` is a new
  `DynoxideError` variant. Each operation has a `Database` method and an MCP
  tool, and the wasm engine serves them.
- **DescribeContributorInsights, UpdateContributorInsights and
  ListContributorInsights.** These used to get `UnknownOperationException`.
  Dynoxide has no CloudWatch, so it keeps the switch and publishes nothing.
  Each of the three refuses a table that doesn't exist with
  `ResourceNotFoundException` `Requested resource not found: Table: <name>
  not found`, ahead of anything else. Captured on DynamoDB in eu-west-2 and
  us-west-2 on 3 December 2026, UpdateContributorInsights ENABLE answers
  `ENABLING`, and ListContributorInsights naming a table never enabled
  answers an empty `ContributorInsightsSummaries`, listing neither the table
  nor its global secondary index. The rest follows DynamoDB's API reference
  rather than a capture:
  - A table, and each of its global secondary indexes, starts `DISABLED`.
  - ENABLE and DISABLE apply at once, with strict timing on or off, so every
    describe after an ENABLE says `ENABLED`. Only the ENABLE's own answer
    says `ENABLING`, for an index or a table already on as well, and a
    DISABLE answers `DISABLED`, never `DISABLING`: both are inference.
    DescribeContributorInsights gives `LastUpdateDateTime` once the switch
    has been changed.
  - `ContributorInsightsMode` is `ACCESSED_AND_THROTTLED_KEYS` unless the
    ENABLE names `THROTTLED_KEYS`, and is reported only while enabled.
  - An `IndexName` the table has no global secondary index of is refused
    with `ResourceNotFoundException` `Requested resource not found: Index:
    <name> not found`.
  - ListContributorInsights lists only the tables and indexes that are on,
    with a `TableName` or without. Leaving out one enabled and then disabled
    is inference: DynamoDB was asked only about one never enabled.
    `MaxResults` runs up to 100.

  The status is stored with the database, goes when the table is deleted,
  and a table created again under the name starts `DISABLED`. Each operation
  has a `Database` method and an MCP tool, and the wasm engine serves them.
- **DescribeLimits and DescribeEndpoints.** Both used to get
  `UnknownOperationException`. DescribeLimits answers with DynamoDB's
  initial default quotas, from the quotas page of its developer guide:
  40,000 read and 40,000 write capacity units per table, and 80,000 of each
  per account. Nothing in Dynoxide is held to them: CreateTable and
  UpdateTable still accept more. DescribeEndpoints answers with one
  endpoint, the host and port the request was sent to (its `Host` header),
  with a `CachePeriodInMinutes` of 1,440. DynamoDB gives its regional
  endpoint there, which would send a client that follows the answer to AWS.
  Through the Rust API and the MCP tools, which have no request address, the
  address is `localhost`, as it is in the wasm engine. Both have a
  `Database` method and an MCP tool, `describe_limits` and
  `describe_endpoints`.
- **Strict timing: a setting that makes tables and indexes take time to be
  ready. It is off by default.** DynamoDB answers CreateTable, DeleteTable and
  some UpdateTable requests before the work is done, and reports a transient
  state and refuses some requests until it is. Dynoxide does the work inside
  the request. By default that is the end of it, as in 1.8.1: a table is
  `ACTIVE` and usable as soon as CreateTable returns, an index added by
  UpdateTable is `ACTIVE` and readable as soon as UpdateTable returns, a
  deleted table is gone at once, and nothing is refused because something is
  still being built. Test code that creates a table and uses it straight away
  keeps working, and an SDK table waiter returns on its first poll. With the
  setting off, every answer described in this entry is the one 1.8.1 gave.

  With strict timing on, Dynoxide reports DynamoDB's transient states and
  gives its refusals, so code that uses a table or an index before it is
  ready fails locally as it would against DynamoDB. Switch it on with any of:
  - `--strict-timing` on `dynoxide`, `dynoxide serve`, `dynoxide mcp` and
    `dynoxide import` with `--serve` or `--mcp`.
  - `DYNOXIDE_STRICT_TIMING=1` in the server's environment. `true`, `yes` and
    `on` do the same. `0`, `false`, `no`, `off` and an empty value leave it
    off.
  - `Database::with_strict_timing(true)` in Rust. `Database::strict_timing()`
    reads it back, and clones of a database share it.
  - `strictTiming: true` in the npm package's `start()` and
    `strict_timing=True` in the Python package's.
  - `strictTiming: true` in the wasm engine's `EngineClient`, or in the
    Worker's `open` payload.

  **A state ends after a set number of requests about its table, never after
  a delay.** A new table, a deleted table and a new index each end at their
  second DescribeTable: the first reports the state and the second ends it. A
  throughput change ends at its first. Whatever comes first, a state also
  ends at the eighth other request about its table, refused or not, so a
  client that sends a refused request again gets through after at most seven
  refusals, as it would once DynamoDB finished the work. That count is
  Dynoxide's own. The item operations, UpdateTable, DeleteTable,
  DescribeStream, a ListStreams that names the table, and the tag, time to
  live and stream read operations count,
  each once however many of its items name the table. ListTables, CreateTable
  and the request that started the state don't. A restart or a restore ends
  every state, because the states are kept in memory.

  **Answers never go backwards.** The request that ends a state is answered
  as though it were over, and so is everything after it. A request served as
  on an active table (TagResource, UntagResource, ListTagsOfResource,
  UpdateTimeToLive, DescribeTimeToLive, GetShardIterator, GetRecords) ends a
  table's `CREATING` state at once. A request answered as though a deleted
  table isn't there (anything but DescribeTable and DeleteTable, and any
  ListTables) ends its `DELETING` state at once, so a DescribeTable after it
  gets `ResourceNotFoundException` too.

  **Waiting on a new table's stream waits out the table.** While a table is
  `CREATING`, DescribeStream of a stream asked for in CreateTable reports
  `StreamStatus` `ENABLING`, and it counts as a DescribeTable of the table. A
  client that describes the table once and then waits for the stream can
  write when the stream is ready. `ENABLING` is the state AWS's API reference
  gives a stream being enabled; what DynamoDB reports for the stream of a
  table still being created wasn't captured.

  An SDK waiter for the table describes it until it is `ACTIVE`, so code that
  waits works as it does against DynamoDB. The waiter polls twice per state
  and sleeps in between, 20 seconds by default in boto3 and the AWS SDK for
  JavaScript, so each state costs one poll interval unless you give the
  waiter a shorter delay.

  The states are held by the engine that made the change: the HTTP server,
  the MCP tools and an embedded `Database` with its clones. A second
  `Database` opened on the same file, in the same process or another, sees
  every table and index as finished. A state applies only to the table and
  index it began on. An engine reads a table's definition again once
  another engine has written to the file, so when another engine makes a
  new table or index under the same name, the first answers for the new one
  from its next request and treats it as finished. A `DeleteTable` of the
  other engine's table is accepted. Switching strict timing off
  on one clone settles every state, even one another clone starts at the
  same moment. Tables made at startup by `--schema` or
  by `import` are ready when the server is. A vector index's lifecycle is
  timed, as it was in 1.8.1, and is the same with the setting on or off.

  What the setting covers:

  - **A new table is `CREATING` until it has been described twice.**
    CreateTable answers `CREATING` in both modes, as it always has. With
    strict timing on, the first DescribeTable reports the table `CREATING`,
    with its global secondary indexes and vector indexes `CREATING` beside
    it, and the second reports it `ACTIVE`. Until the state ends:
    - UpdateTable and DeleteTable get `ResourceInUseException` with `Attempt
      to change a resource which is still in use: Table is being created:
      <table>`, as DynamoDB answered in eu-west-2 on 29 November 2026.
    - GetItem, PutItem, UpdateItem, DeleteItem, Query, Scan, the batch and
      transaction operations, PartiQL statements and SearchVectors answer as
      they do for a table that isn't there, which for a single-item call is
      `ResourceNotFoundException` with `Requested resource not found`.
      DynamoDB's API reference gives that error for a table whose "status
      might not be `ACTIVE`". No request was sent to a table being created,
      so the message is Dynoxide's own for a missing table.
    - ListTables lists the table, a second CreateTable of the name gets
      `Table already exists`, and TagResource, UntagResource,
      ListTagsOfResource, UpdateTimeToLive, DescribeTimeToLive and the
      stream operations answer as they do with the setting off, apart from
      the stream's `ENABLING` status. What DynamoDB does with these wasn't
      captured.
  - **A deleted table is `DELETING` until it has been described twice.** The
    table's data goes with the request, as before, and DeleteTable answers
    `DELETING` in both modes. With strict timing on, the first DescribeTable
    describes the table as it was, `DELETING`, with the key schema, indexes
    and creation time that DeleteTable's own answer leaves out, and the
    second gets
    `ResourceNotFoundException`. Until the state ends, another DeleteTable
    gets `ResourceInUseException` with `Attempt to change a resource which is
    still in use: Table is being deleted: <table>`.
    DynamoDB reported `DELETING` to a describe and then gave that refusal in
    eu-west-2 on 29 November 2026, which is why the state lasts for two
    describes. Its API reference says a DeleteTable of a table in the
    `DELETING` state returns no error. The capture is what Dynoxide follows.
    A CreateTable of the name gets `ResourceInUseException` with `Table
    already exists: <table>`, makes no table and leaves the old one
    `DELETING`, as DynamoDB answered in eu-west-2 and us-west-2 on 30
    November 2026. Nothing else was captured, so the rest is as with the
    setting off: item operations and UpdateTable answer as for a table that
    isn't there, and ListTables doesn't list it.
  - **A global secondary index added by UpdateTable is `CREATING` until the
    table has been described twice.** UpdateTable answers with the table
    `UPDATING` and the index `CREATING`, with `Backfilling` false and an
    `ItemCount` of 0, and the first DescribeTable after it shows the same, as
    DynamoDB did in eu-west-2 on 29 November 2026. The second DescribeTable
    reports the index `ACTIVE`. The index is still built inside the request.
    Until the state ends:
    - Query and Scan of the index get `ValidationException` with `The table
      does not have the specified index: <index>`. A PartiQL `SELECT` from
      the index gets `The table does not have the specified index`, as it
      does for a name the table never had.
    - Creating the same index again gets `ResourceInUseException` with
      `Attempt to change a resource which is still in use: Index is being
      created.`, then two spaces and `Table: <table> Index: <index>`.
    - Creating another index, or deleting another one, gets the
      `LimitExceededException` for one index change at a time.
    - Deleting the index being created gets `ResourceInUseException` with
      `Attempt to change a resource which is still in use: Index creation is
      in resource allocation phase. Retry deletion during backfilling phase
      or when the index is active. Table: <table> Index: <index>`.
    - DeleteTable gets `ResourceInUseException` with `Attempt to change a
      resource which is still in use: Cannot delete table while indexes are
      being created, updated, or deleted.`
    - A write whose key for the new index is of the wrong type is accepted,
      and the item is left out of the index.

    Code that doesn't use a waiter needs two DescribeTable calls, or eight
    other requests about the table, in three places: before it reads an index it has just added, between one index
    change and the next when it adds several in a row, and before a
    DeleteTable that follows an index create, which is usually a test's
    teardown. An index created with its table has no window of its own: it is
    ready when the table is.

    What DynamoDB was seen to do, and what is inferred. Its answers to
    UpdateTable, to a DescribeTable sent straight after it, to Query and
    Scan, to a second create of the same index and to the wrong-type write
    are from eu-west-2 on 29 November 2026, and the DeleteTable refusal is
    from us-west-2 on the same day. The refusal of another index create was
    seen that day too, in a run that failed at a later step. The rest is
    inferred:
    - A delete of another index, and a delete naming an index the table
      doesn't have, weren't sent to DynamoDB during a build. They follow the
      vector index family, which refuses both this way.
    - DynamoDB was seen to refuse a delete of the index being created while
      it was in its resource allocation phase, but its code and message
      weren't recorded. The ones used are those captured for a vector index
      in that phase (eu-west-2, 23 August 2026). DynamoDB accepts the delete
      later in a build, to cancel it. Dynoxide's window has no later phase,
      so it refuses throughout.
    - The PartiQL answer follows Query and Scan.
    - A Query or Scan of the index with `ConsistentRead: true` gets the
      consistent-read refusal every global secondary index gives, ahead of
      the missing-index one.
    - A write that gives the new index's key an empty string is refused
      during the build as it is after it. Only a key of the wrong type is let
      through.
    - A vector index can be created or deleted while a global secondary
      index is being built, and the reverse. The two windows don't hold each
      other.
  - **A second throughput change is refused until the table is described.**
    UpdateTable with `ProvisionedThroughput` answers with the table
    `UPDATING` in both modes, as it did in 1.8.1. With strict timing on, a
    second change gets `ResourceInUseException` with `Attempt to change a
    resource which is still in use: Table IOPS are currently being updated.
    Table: <table>`, as DynamoDB answered in eu-west-2 on 29 November 2026,
    until a DescribeTable for the table has reported it `ACTIVE` or the
    eighth other request about it. One DescribeTable is enough here. What was captured is a second change of the
    table's throughput sent straight after the first. The edges are
    Dynoxide's own reading: any accepted request carrying
    `ProvisionedThroughput` starts the wait, a switch to `PROVISIONED`
    included; a throughput Update for one index, a switch to
    `PAY_PER_REQUEST` and an UpdateTable that changes no throughput are
    accepted meanwhile; and a request for the values the table already has
    is told they will not change, ahead of this refusal. A DeleteTable
    meanwhile gets `ResourceInUseException` with `Attempt to change a
    resource which is still in use: Table: <table> is in the process of being
    updated.`, and the table stays `UPDATING`, as DynamoDB answered for a 1/1
    table changed to 2/2 in eu-west-2 and us-west-2 on 30 November 2026.

  - **A table's class can change twice in 30 days.** With strict timing on,
    a third change gets `LimitExceededException` with `Subscriber limit
    exceeded: Updates to TableClass are limited to 2 times in 30 day(s).` and
    leaves the class as it was, as eu-west-2 answered on 29 November 2026.
    With it off every change is taken, as in 1.8.1. A change counts against
    the table for 30 days from when it was made, which is Dynoxide's reading
    of the message. A request naming the class the table already has isn't
    counted or refused, and one that asks for a refused class change and
    something else applies none of it. DynamoDB wasn't sent either.
  - **Time to live can be turned on or off once an hour.** With strict timing
    on, for an hour after a call that turns time to live on or off, a call
    that would turn it on or off again gets `ValidationException` with `Time
    to live has been modified multiple times within a fixed interval` and
    leaves time to live as it was. With it off every change is taken at once,
    as in 1.8.1. A call that would change nothing, or that names another
    attribute while time to live is on, gets its own refusal first, inside
    the hour or not, and starts no wait.
    - Captured: DynamoDB refused a disable that way straight after the enable
      in eu-west-2 and us-west-2 on 30 November 2026, and in eu-west-2 on 29
      November 2026 after DescribeTimeToLive had reported the enable as
      `ENABLED`, so describing the table doesn't end the wait.
    - From the documentation, not captured: the hour, and the refusal of an
      enable inside the hour after a disable. DynamoDB's API reference for
      UpdateTimeToLive says a change can take up to one hour to process and
      that any additional UpdateTimeToLive call for the table during that
      hour results in a `ValidationException`. "Up to one hour" makes
      Dynoxide's fixed hour an upper bound: DynamoDB may take a call sooner
      than Dynoxide does.

    Unlike the states above, these two limits run on the database's clock,
    and the time of every change is stored in the database whether or not
    strict timing is on. A restart doesn't end them, deleting the table does,
    and switching strict timing on applies them to changes already made. A
    test that changes time to live twice on one table can open it with
    `Database::memory_with_clock` and move a `ManualClock` forward an hour.
    The two latest class changes by time are the ones kept and counted. An
    earlier release doesn't write the times, so once one has written to the
    file they are stale: a limit can be applied on a count that misses that
    release's changes, and a change can be described with an older time than
    the last one. The same goes for the time of a switch to on-demand
    billing. A stored value that can't be read as a record of these times is
    treated as no record.

  Not built yet: real delays in seconds for the states above, a time limit
  that ends a state nobody asks about, and index reads that lag behind
  writes.
- **TagResource refuses a reserved or repeated key, and words its refusal of
  more than 50 tags as DynamoDB does.** These used to be accepted, and none of
  the refused requests applies any of its tags:
  - A key that starts `aws:`, in any case, gets `ValidationException` with
    `Tag Key cannot be prefixed with aws:, Key: <key>`, the key as it was
    sent.
  - A key sent twice, with the same value or another, gets `Duplicate Tag
    Keys provided as input: Duplicate Tag Key found <key>`.

  The tags are read in the order they were sent, and the first that is
  reserved or repeats an earlier key is the one reported. Either comes ahead
  of the count, so 51 keys with one of them sent again get the repeat.

  A request naming 51 keys, and one that would take the table past 50 tags,
  were already refused, with `One or more parameter values were invalid: Too
  many tags: tag limit is 50`. Both now get `Number of Tags exceed the current
  limit for the provided ResourceArn`. A key the table already holds counts
  once, so a table holding 30 takes 30 of which 10 it holds, and a table
  holding 50 takes an overwrite. The reserved key, the repeat and the count of
  the request are checked before the table is looked up, and a table that
  doesn't exist is reported after them, as `Requested resource not found:
  ResourceArn: <arn> not found`. It used to say `ResourcArn`.
  `Storage::set_tags`, for a Rust caller using `Storage` directly, refuses a
  merge past 50 tags in the same words, where it still gave the old ones.

  All as eu-west-2 and us-west-2 answered on 30 November 2026, after
  eu-west-2 had answered the reserved key and the 51 keys on 29 November.
  Not captured: a key or value of the wrong length is still reported ahead of
  all of these, and a reserved key ahead of a table that would hold more than
  50.
- **UpdateTimeToLive refuses an attribute name longer than 255 characters.**
  A name of any length used to be accepted. One of 256 characters now gets
  `1 validation error detected: Value '<name>' at
  'timeToLiveSpecification.attributeName' failed to satisfy constraint: Member
  must have length less than or equal to 255` and leaves time to live as it
  was. A name of 255 is accepted. DynamoDB answered that way in eu-west-2 on 29
  November 2026, and in eu-west-2 and us-west-2 on 30 November 2026 with
  `Enabled` true and false, on a table whose time to live was off, on one
  where it was on another attribute and on a table that doesn't exist. So the
  length is checked first: a missing table or time to live on another
  attribute is no longer the fault reported. By extension, the length is
  counted in UTF-16 units, as a table name's is: only ASCII was sent.
- **UpdateTimeToLive refuses a call that would change nothing.** An enable of
  the attribute time to live is already on gets `ValidationException` with
  `TimeToLive is already enabled`, and a disable while it is off gets
  `TimeToLive is already disabled`, whatever attribute it names. Both used to
  be accepted. Neither changes anything or starts the wait between changes
  that strict timing applies, and both are given inside that wait, ahead of
  its own refusal. A disable naming another attribute than the one time to
  live is on gets `TimeToLive is active on a different AttributeName: current
  AttributeName is <attribute>`, as an enable of another attribute does. It
  used to turn time to live off. All as eu-west-2 and us-west-2 answered on 30
  November 2026.
- **UpdateTimeToLive names a member left out.** A request without
  `TimeToLiveSpecification`, or whose specification has no `AttributeName` or
  no `Enabled`, used to get a `ValidationException` worded by the JSON reader.
  It now gets `1 validation error detected: Value null at
  'timeToLiveSpecification.enabled' failed to satisfy constraint: Member must
  not be null`, with `timeToLiveSpecification` or
  `timeToLiveSpecification.attributeName` where those are the member left
  out, and `2 validation errors detected` with `attributeName` then `enabled`
  when both are, as eu-west-2 and us-west-2 answered on 30 November 2026. The
  members are checked before the table is looked up.
- **CreateTable refuses a key attribute name longer than 255 characters.** It
  used to create the table. A 256-character name is now listed once for the
  key schema and once for its definition: `2 validation errors detected: Value
  '<name>' at 'keySchema.1.member.attributeName' failed to satisfy constraint:
  Member must have length less than or equal to 255; Value '<name>' at
  'attributeDefinitions.1.member.attributeName' failed to satisfy constraint:
  Member must have length less than or equal to 255`, as eu-west-2 answered on
  29 November 2026. A name of 255 is accepted. The names in an index's key
  schema aren't checked on their own account, because that wasn't captured,
  but an index key has to be defined, and its definition is checked. Beyond
  the capture, which was of 256 ASCII characters in a request with no other
  fault:
  - The length is counted in UTF-16 units, as a table name's is.
  - The length is checked after every other check, a table that already
    exists included, so a request with an over-long name and another fault
    reports the other fault, as it did before.
  - A name of 256 characters in an UpdateTable `AttributeDefinitions` list,
    or among an index's `NonKeyAttributes`, is still accepted. Neither was
    captured.
- **CreateTable refuses a stream view type or an encryption type it doesn't
  have or doesn't take, and tags TagResource would refuse.** Each of these
  used to create the table, and is now refused as eu-west-2 and us-west-2
  answered on 30 November 2026, with no table made:
  - A `StreamViewType` outside its enum, on an enabled stream or a disabled
    one, gets `1 validation error detected: Value '<type>' at
    'streamSpecification.streamViewType' failed to satisfy constraint: Member
    must satisfy enum value set: [OLD_IMAGE, KEYS_ONLY, NEW_AND_OLD_IMAGES,
    NEW_IMAGE]`. On a disabled stream it used to get `Table is being created
    with a stream disabled, UpdateViewType should not be specified`, which a
    view type in the enum still gets.
  - An `SSEType` outside its enum, whatever `Enabled` says, gets the same
    kind of message at `sSESpecification.sSEType`, with `[AES256, KMS]`. With
    both, the two are listed in one `2 validation errors detected` message,
    the `SSEType` first.
  - `SSEType` `AES256` gets `One or more parameter values were invalid:
    SSEType AES256 is not supported`, and an `SSEType` with `Enabled` false
    gets `One or more parameter values were invalid: SSEType can not be
    specified if Enabled is false`.
  - `Tags` with a reserved key, a repeated key or more than 50 keys get the
    TagResource refusals above. 51 tags used to get `Too many tags: tag limit
    is 50`.

  These are checked after the table name is looked up, so a request that
  also names a table that exists, or has a fault an earlier release
  reported, still reports that: no capture orders them. A stream view type
  or an `SSEType` outside its enum and more than 50 tags are reported ahead
  of a missing throughput: see Behaviour changes. An enabled stream with no
  view type is now refused too.

### Changed

#### Breaking (Rust API)

The crate moves to `dynoxide-rs` 5.0.0.

- `actions::get_shard_iterator::GetShardIteratorRequest` gains a public
  `timestamp: Option<f64>` field, the `Timestamp` an `AT_TIMESTAMP` request
  needs. Code that builds the request with a struct literal needs to set it
  to `None` or add `..Default::default()`.
- `actions::TableDescription` gains a public `restore_summary` field, of the
  new type `actions::RestoreSummary`. It is `None` for a table no restore
  made. Code that builds a `TableDescription` with a struct literal needs to
  set it or add `..Default::default()`.
- `Database::create_table` refuses a `CreateTableRequest` with neither
  `billing_mode` nor `provisioned_throughput`, as CreateTable over the wire
  now does: see Behaviour changes. Set `billing_mode` to
  `Some("PAY_PER_REQUEST".into())` for an on-demand table.
- `Database::create_table` refuses a `ProvisionedThroughput`, the table's or
  a GSI's, whose units are `None` or below 1, with the `validation error
  detected` answer a client's JSON gets. One used to make the table or the
  index provisioned at 0 and 0.
- Every `StorageBackend` method that reads or writes a data or index table
  takes a `DataTable` or `IndexTable` (from the new `storage_backend::names`
  module, also re-exported from `storage_backend`) in place of a table name and
  index name. The matching `Storage` methods and `sql_builders` functions
  change the same way. Get the names from
  `TableMetadata::data_table()` and `TableMetadata::index_table()`.
- `IndexWriteOp`'s variants carry `index: IndexTable<'static>` in place of
  `table_name` and `index_name`.
- `StorageBackend` gains `fresh_table_metadata`, `sqlite_table_names`,
  `add_physical_name_columns`, `set_physical_names`, `set_index_tables` and
  `reload_metadata_columns`, and loses `table_name_taken`. The trait is
  sealed, so only Dynoxide's own backends implement it.
- `TableMetadata` gains the `physical_name` and `index_tables` fields and is
  now `#[non_exhaustive]`, so a column added later is not a breaking change.
  Code outside the crate can no longer build one with a struct literal; read
  it with `Storage::get_table_metadata`.
- `sql_builders::escape_table_name` and `sql_builders::TABLE_NAME_TAKEN` are
  removed, `sql_builders::get_table_metadata` takes a second argument,
  `physical_names: bool`, saying whether to select the two new columns, and
  `sql_builders::SCHEMA_VERSION` is 18.
- `sql_builders::INIT_SCHEMA` creates `_dynoxide::streams` as well, and is
  what an open runs on a new database. An open of an existing one runs the
  new `sql_builders::METADATA_SCHEMA`, which leaves that table to the step to
  schema version 14. `sql_builders::INIT_SCHEMA` creates
  `_dynoxide::restore_journal` too, as the step to schema version 17 does
  for an existing file, and the index `_dynoxide::stream_records::by_table`
  and the `created_at_ms` column of `_stream_records`, as the step to schema
  version 18 does. `sql_builders::OWN_TABLES` has five entries.
- `IndexWriteOp::InsertGsi`, `IndexWriteOp::InsertLsi` and `GsiItemRow` gain
  a `tie_hash` field, and `Storage::insert_gsi_item`,
  `Storage::insert_lsi_item` and the `StorageBackend` methods of the same
  names take it as an argument after the index sort key. It is the digest
  that orders rows sharing an index key, from `IndexDef::tie_hash`.
- `QueryParams` and `ScanParams` gain `exclusive_start_tie_hash`, the digest
  of the base key a cursor names. An index read given
  `exclusive_start_base_pk` and `exclusive_start_base_sk` without it is
  refused with an `InternalServerError` that says so. It could only resume
  from the index key alone, which skips the rest of a group of rows sharing
  that key, and code that fills the params with `..Default::default()`
  compiles unchanged.
- The GSI and LSI tables have a `tie_hash` column in their primary key, so
  SQL run against them through `Storage::conn()` needs it on an insert.
- The GSI and LSI tables also have a `partition_hash` column, the digest of
  the entry's partition key that a Scan orders it by
  (`sql_builders::INDEX_PARTITION_HASH_COLUMN`). `IndexWriteOp::InsertGsi`,
  `IndexWriteOp::InsertLsi` and `GsiItemRow` gain a `partition_hash` field,
  and `Storage::insert_gsi_item`, `Storage::insert_lsi_item` and the
  `StorageBackend` methods of the same names take it as their last argument.
  Work it out with `IndexDef::partition_hash` or
  `storage::index_partition_hash`.
- A base row's `hash_prefix` holds the whole digest of its partition key, 32
  hex characters, where it held the first 6. `storage::compute_hash_prefix`
  returns the whole digest. Storage works it out from the key it writes, so
  `Storage::put_item_with_hash`, the `StorageBackend` method of the same
  name, `sql_builders::put_item_with_hash` and `BaseItemRow::hash_prefix` are
  removed: use `put_item`, which no longer writes an empty digest, and
  `sql_builders::put_item`.
- `storage::hash_in_segment` takes a whole digest and places it by the rule
  DynamoDB splits a parallel Scan by, with the new
  `storage::segment_bounds`. `storage::hash_bucket` is removed, and the
  native and wasm backends no longer register the `fnv1a_hash` SQL function.
- `ScanParams` gains `exclusive_start_digest`, the stored digest of the
  partition key a parallel scan's cursor names. Code that fills the params
  with `..Default::default()` compiles unchanged.
- A parallel scan through `Storage::scan_items`, `scan_gsi_items` or
  `scan_lsi_items` returns its segment's rows in Scan order rather than key
  order. The signatures are unchanged.
- `sql_builders::scan_items`, `scan_gsi_items` and `scan_lsi_items` select a
  fourth column, the row's digest, and take their order from the new
  `sql_builders::ScanOrder` through `scan_items_in`, `scan_gsi_items_in` and
  `scan_lsi_items_in`. `sql_builders::create_data_table` makes the table's
  Scan-order index beside the table, as two statements.
- `StorageBackend::rekey_index_rows` takes and returns each row's partition
  key digest as well (`storage_backend::IndexRowKeys`), and the trait gains
  `rewrite_key_digests`, `create_scan_order_index`, `scan_items_by_digest`,
  `scan_gsi_items_by_digest` and `scan_lsi_items_by_digest`
  (`storage_backend::ScannedRow`), which the open and a Scan call. The trait
  is sealed, so only Dynoxide's own backends implement it.
- `StorageBackend` gains `table_has_column`, `begin_index_rekey`,
  `rekey_index_rows`, `finish_index_rekey`, `count_index_rows`,
  `page_cache_size`, `set_page_cache_size` and `truncate_log`, which the open
  that copies a database's index tables calls. Those that work on an index
  table take its `IndexTable`. The trait is sealed, so only Dynoxide's own
  backends implement it.
- `actions::describe_stream::StreamDescription` has a new public field,
  `key_schema`. Code that builds one with a struct literal needs to set it or
  add `..Default::default()`.
- `Storage::enable_stream` keeps the table's earlier streams. It ends a
  stream the table already has enabled and starts another, which starts
  empty. Given a label the table name has already had, it takes the next one
  free. `Storage::disable_stream` keeps the stream, as the table's latest.
- `storage::TableStream`, `Storage::table_streams`, `Storage::all_streams`,
  `Storage::close_stream`, `Storage::set_stream_tags` and
  `Storage::remove_stream_tags` are new, and `StorageBackend` gains them too,
  with `get_stream_records_between`, `streams_to_record` and
  `record_stream_history`.
- `TableDescription::latest_stream_arn` and `latest_stream_label` are set on
  a table whose stream is disabled. Read `stream_specification` to tell
  whether a stream is enabled.
- SQL run through `Storage::conn()`, or on the file directly, that names a
  table's data table as `"TableName"` no longer reaches a table created from
  this release, which is stored under its encoded name. Read the name from
  `TableMetadata::data_table()`, or from `physical_name` in `_tables`.
- `BackendError` gains `MissingTable`, returned when a data or index table a
  request was about to use isn't there. `BackendError` is
  `#[non_exhaustive]`, so this alone breaks nothing.
- `import::ImportSummary` gains `total_refused` and `import::TableImportResult`
  gains `items_refused`, the items an import refused and left out under
  `--continue-on-error`. Code that builds either struct literally must set
  the new field.
- `mcp::ImportReport` gains a public `refused` field, the same count, which
  `get_database_info` reports. Code that builds one with a struct literal
  needs to set it or add `..Default::default()`.
- `actions::update_table::CreateGsiAction` gains a public
  `provisioned_throughput` field, so code that builds one with a struct
  literal needs to set it or add `..Default::default()`.
- `actions::GlobalSecondaryIndexDescription` gains a public `backfilling`
  field, `Some(false)` while the index is being created, which only happens
  with strict timing on, and `None` otherwise. Code that builds one with a
  struct literal needs to set it or add `..Default::default()`.
- Not breaking, but new: `Database::with_strict_timing(bool)` switches strict
  timing on or off and hands the database back, and
  `Database::strict_timing()` reads it. Both are there for every backend, the
  wasm one included.
- Not breaking, but new: `actions::pending_changes::PendingChanges` holds what
  strict timing keeps in a transient state, and `wasm_api::DispatchContext`
  takes one through `with_pending_changes`. A dispatch context built without
  it, or with one whose strict timing is off, finishes every change inside the
  request, as before.
- Not breaking, but new: the MCP `describe_table` summary gives each entry
  in `gsis` an `index_status`.
- `actions::TableClassSummary` gains a public `last_update_date_time` field,
  `None` until UpdateTable changes the table's class. Code that builds one
  with a struct literal needs to set it or add `..Default::default()`.
- Not breaking to compile, but a change for code that reads it:
  `DeleteTableResponse::table_description` comes back with `key_schema` and
  `attribute_definitions` empty and with `creation_date_time`,
  `global_secondary_indexes`, `local_secondary_indexes` and `vector_indexes`
  `None`, to match what the serialised answer leaves out. Read those from
  `describe_table` before deleting.
- Not breaking, but new: `StorageBackend` gains `get_record`, `set_record`,
  `delete_records` and `list_records`, and `Storage` has methods of the same
  names. They read and write what Dynoxide keeps about a table beyond its
  schema (when its settings last changed, its contributor insights status,
  its resource policy and the backup it was restored from) and the backup
  catalogue, as one JSON value per record in the `_config` table, under a key
  such as `setting_changes:<table>`. `_config` has been in every database
  since the first schema version, so the schema version doesn't move, a
  database written by an earlier release needs nothing added to it, and an
  earlier release opening a newer database ignores the rows.
- Not breaking, but new: `StorageBackend` gains `copy_into_backup`,
  `backup_items_page` and `drop_backup_table`, and `Storage` has methods of
  the same names, with the new `storage_backend::BackupTable` and
  `BackupItemRow` types and `sql_builders` functions for each. A backup's
  items are kept in an SQLite table named `b::<backup id>`, which no table a
  DynamoDB table is stored in can be named, and has none of a data table's
  columns past the item's. The schema version doesn't move.
- Not breaking, but new: `StorageBackend` gains `data_items_page`,
  `create_journal_triggers`, `stop_journal`, `journal_triggers_on`,
  `drop_every_journal_trigger`, `journal_cut`, `trim_journal`,
  `journal_rows_page` and `recreate_restore_journal`, with the new
  `storage_backend::JournalChange` type, one journal row, and `Storage` has
  methods of the same names. Every connection Dynoxide opens to write a file registers the
  SQL function `dynoxide_journal_ms`, which the journal's triggers call, so
  SQL run through `Storage::conn()` that writes a table with point-in-time
  recovery on is journalled too; a connection opened some other way can't
  write such a table. `storage_backend::clock` gains `unix_millis` and
  `now_unix_millis`.
- Not breaking, but new: `StorageBackend` gains `insert_stream_record_at_ms`,
  `index_stream_records` and `stream_position_at`, and `sql_builders` gains
  `STREAM_RECORDS_INDEX`, `CREATE_STREAM_RECORDS_INDEX`,
  `STREAM_RECORDS_HAVE_CREATED_AT_MS`, `ADD_STREAM_RECORD_CREATED_AT_MS`,
  `insert_stream_record` and `stream_position_at`.
  `Storage::insert_stream_record` and
  `Storage::insert_stream_record_with_identity` keep their arguments and
  store no time in milliseconds, so a lookup by time counts their records as
  written at the last millisecond of their second. SQL run through
  `Storage::conn()` that inserts into `_stream_records` without naming its
  columns needs a value for the new last column, `created_at_ms`.

### Fixed

- **Writes to a table with a stream no longer slow down as its stream records
  build up.** Each write read the highest sequence number of its table's
  stream records from a table with no index on it, so it went through every
  record of every table, and nothing trims those records. On one laptop,
  100,000 PutItem calls of 200-byte items to a file-backed table with a
  `NEW_AND_OLD_IMAGES` stream took 508 seconds, the last 10,000 of them 98
  seconds. With the index the step to schema version 18 adds they take 9.9
  seconds, the last 10,000 of them 1.1 seconds. The same calls to a table
  without a stream took 6.2 to 6.5 seconds before and 6.5 to 6.7 seconds
  after. GetRecords reads the records through the index too, and so does
  GetShardIterator's `AT_TIMESTAMP` lookup.

- **A request built in Rust with an unrecognised `ReturnConsumedCapacity` is
  refused.** `Database::get_item`, `put_item`, `update_item`, `delete_item`
  and `query` served a request whose `return_consumed_capacity` was outside
  `INDEXES`, `TOTAL` and `NONE`, which the same request over HTTP is refused
  for. They now refuse it with the message HTTP gives, beside a bad table
  name and in the same order. Scan, the batch operations and the
  transactions already did.

- **A request built in Rust with another Return member outside its enum is
  refused too.** `Database::put_item` and `delete_item` served a
  `return_item_collection_metrics` outside `SIZE` and `NONE` or a
  `return_values_on_condition_check_failure` outside `ALL_OLD` and `NONE`,
  and refused a `return_values` outside the enum in other words than HTTP's.
  `update_item` served the first two. Each now refuses what HTTP refuses, in
  HTTP's words and order: PutItem and DeleteItem list every faulty member
  beside the table name, and UpdateItem reports the first. A lower-case
  `return_values` such as `all_old`, which PutItem and UpdateItem took as
  its upper-case form, is refused as over HTTP. The batch operations, the
  transactions, the PartiQL operations and SearchVectors already gave
  HTTP's answers.

- **A TransactWriteItems request built in Rust with a value HTTP can't read
  is refused as HTTP refuses it.** `Database::transact_write_items` given
  `{"N": "abc"}` in a Put's item, an action's key or its expression values,
  at any depth or in a number set, cancelled the transaction with a
  `ValidationError` reason. It now answers `ValidationException` `The
  parameter cannot be converted to a numeric value: abc`, or the overflow or
  underflow message, before any action is run, as the same request over HTTP
  is answered. Given `{"NULL": false}` in the same places, it wrote the
  value; it now answers `ValidationException` `One or more parameter values
  were invalid: Null attribute value types must have the value of true`, as
  HTTP does.

- **A BatchWriteItem or an import built in Rust with a NULL that isn't true
  is refused as HTTP refuses it.** `Database::batch_write_item` given
  `{"NULL": false}` in a put's item or a delete's key, at any depth, wrote
  it. It now answers `ValidationException` `One or more parameter values were
  invalid: Null attribute value types must have the value of true`, without
  the envelope, ahead of every other fault in the request, as over HTTP. A
  malformed number in an item or a key is now refused at the same point, so
  of the two, the one HTTP's reader meets first is reported when they are in
  different requests or list elements, and a number is no longer reported
  after a fault such as a missing table or an empty request list. Over HTTP,
  two in one map are reported in the order the request's text gives them; a
  request built in Rust has no such order, so Dynoxide picks one. `Database::import_items` imported such an item; it now
  refuses it with the answer a PutItem of the item gets, `1 validation error
  detected: ` and the same sentence, before checking its keys. It refuses a
  malformed number at the same point, in the same envelope, where it used to
  check the keys first and give the number's message bare.

- **UntagResource reads and writes a table's tags in one write
  transaction.** It read them, then wrote back what was left, without one,
  so a TagResource from another process between the two could be lost.
  TagResource already used one.

- **GetShardIterator refuses an unknown `ShardIteratorType` in DynamoDB's
  words.** `AT_TIME`, for one, answered `Invalid ShardIteratorType: AT_TIME`.
  It now gets `1 validation error detected: Value at 'shardIteratorType'
  failed to satisfy constraint: Member must satisfy enum value set:
  [AFTER_SEQUENCE_NUMBER, LATEST, AT_TIMESTAMP, AT_SEQUENCE_NUMBER,
  TRIM_HORIZON]`, as in eu-west-2 and us-west-2 on 2 December 2026, before
  the stream is looked up. That order is an inference, from the
  `SequenceNumber` length fault, which is given first too.

- **A deeply nested PartiQL statement is read on a small stack.** Brackets,
  NOT, AND and OR in a WHERE clause, list, map and bag literals, a SET
  value's brackets and `list_append` and `if_not_exists` calls, and a
  statement with no verb were each read one function call per level, so a
  statement nested fewer than 40 levels deep could exhaust a 512 KB thread
  stack in a debug build. The parser now keeps what it has open in a list, and reads each of
  them to its limit of 64 levels, refusing one nested deeper with `Statement
  is nested too deeply to parse` as before.

- **PutItem reports a missing table before an oversized item.** A PutItem of
  an item over 400 KB to a table that doesn't exist answered `Item size has
  exceeded the maximum allowed size`. It is now `ResourceNotFoundException`,
  as in eu-west-2 on 29 November 2026. BatchWriteItem still reports the size
  first, as DynamoDB does. An unused value in `ExpressionAttributeValues` is
  now reported ahead of the size too. That was not captured: it follows from
  the missing table being reported first, since DynamoDB checks a request's
  own parameters before it looks the table up.
- **UpdateItem is held to the two size limits DynamoDB uses.** An UpdateItem
  was held to a charge worked out from its statement: three bytes, nineteen
  for each SET clause and more for each function, with the key left out. So
  `SET b = :v` at a one-byte key stopped at a finished item of 409,581 bytes.
  DynamoDB was measured again in eu-west-2 and us-west-2 on 30 November 2026,
  in 196 cases (97 statements, each at one or more key sizes), and the two
  regions agreed on every one. It holds an
  update to two limits, and Dynoxide now does the same:
  - The finished item, key included, may be at most 409,600 bytes. Nothing is
    added for the statement.
  - The statement may be at most 409,600 bytes, summed over its SET and ADD
    clauses: the attribute names in each target path, with an alias counted
    as the name it stands for and a list index free, and each value operand
    as the request gives it, counted at every use. A path used as a value,
    REMOVE and DELETE count nothing. The statement is sized before the item
    is read, so it is refused ahead of a condition that fails, as it was on
    9 October 2026.

  Both are refused with `Item size to update has exceeded the maximum allowed
  size`. Of the 90 updates captured on 9 October 2026, 78 now stop later and
  12 where they did. A value given to `if_not_exists` is counted at its size
  whatever its type, as measured for a string, a number, binary, a boolean,
  null, a list, a map and a string set.

  The Update of a transaction and an update given in AttributeUpdates are
  held to the statement limit too, to the byte, as DynamoDB held them in
  eu-west-2 and us-west-2 on 30 November and 1 December 2026:
  - A transacted Update whose statement is over the limit is refused with a
    top-level `ValidationException` in the same words, not a cancellation,
    and nothing in the transaction is written. Each Update is held to the
    limit on its own, so two Updates of 205,800 bytes each are accepted
    together. A transaction used to accept such an Update and leave the item
    small, for example `SET c = if_not_exists(c, :v)` with `c` present.
  - In AttributeUpdates each PUT or ADD costs the attribute's name and the
    value it is given, and a DELETE nothing. It binds ahead of the finished
    item only where the item keeps less than it was given, as when an ADD
    cancels the number stored: a 20-byte number added to its negative counts
    20 bytes and leaves a zero.

  Where these two sit among a request's other faults was not captured, so
  both are checked last, before anything is written: a transaction with a
  condition that fails, a missing table or a finished item over 400 KB, in
  any action, is answered for that as before, and so is an AttributeUpdates
  request with another fault. A PartiQL UPDATE is still held to the finished
  item alone, as DynamoDB held it on all three PartiQL routes.
- **PutItem, DeleteItem and UpdateItem let through an expression value nested
  32 levels.** A value in `ExpressionAttributeValues` nested 32 levels, one
  more than an item may store, was refused for its depth. In eu-west-2 and
  us-west-2 on 30 November 2026 DynamoDB let it through on all three, and
  Dynoxide now does too:
  - A PutItem or DeleteItem whose condition compares it is applied.
  - An UpdateItem whose condition compares it is applied, or answered for the
    condition when it fails.
  - `SET v = if_not_exists(v, :d)` with `v` present is applied, and the deep
    value is not stored.
  - An UpdateItem that would store it, by `SET deep = :d` or by an
    `if_not_exists` whose attribute is absent, is refused for the finished
    item with `Nesting Levels have exceeded supported limits`.

  A value nested 33 levels is still refused in the request-validation
  envelope, as is an AttributeUpdates PUT of a 32-level value. A request
  with a 32-level value and another fault, such as an unused value, a syntax
  error, a missing table or a failing condition, is now answered for that
  fault on all three operations, where it was answered for the depth. Only
  UpdateItem's failing condition and missing table were captured; the rest
  follows from the value no longer being refused. An UpdateItem that would
  store the value is answered for those faults too, because the depth is
  found only when the finished item is built. GetItem, Query and Scan are
  unchanged.

- **A write records its stream record as the stream is when the write is
  made, when another process sharing the file changed the stream.** A
  process that had read a table before another process changed its stream
  went by what it had read: once the stream was switched to `KEYS_ONLY` its
  records still carried item images, a write after another process enabled
  a stream wasn't recorded in it, and one after the stream was disabled was
  stored where no stream reads it. Each write now checks inside its
  transaction whether another connection has committed to the file since the
  table was read, and if one has, reads the stream from the file. This covers
  PutItem, UpdateItem, DeleteItem, BatchWriteItem, TransactWriteItems,
  PartiQL writes, TTL deletions and imports that record stream records.

- **A process sharing a file sees a table as another process left it.** A
  process kept the details of a table it had read until it changed that
  table itself. After another process changed the table's class or time to
  live, or deleted it and created it again, it went on answering for the
  table as it had read it: DescribeTable gave the old class and the old
  `TableId`, and an UpdateTable asking for the class the table had before
  was accepted and changed nothing. Each read of a table's details now
  checks whether another connection has committed to the file since they
  were read, and if one has, reads them again.

- **A list index in an UpdateExpression may have whitespace inside its
  brackets.** `SET l[ 1 ] = :v` was a syntax error and is now read as
  `l[1]`, as DynamoDB read it in eu-west-2 and us-west-2 on 29 November 2026.
  A ConditionExpression, a FilterExpression, a KeyConditionExpression and a
  ProjectionExpression accept the whitespace too, because they share the
  tokenizer. That is not captured for those four.
- **A malformed list index is refused at the token DynamoDB names.**
  `SET l[-1] = :v` is a syntax error at the `-` (`token: "-", near: "[-1"`)
  and `SET l[1.5] = :v` at the `.`, where both were reported at the digit
  after.
- **Overlapping paths in different clauses are named in the order they were
  written.** `REMOVE a SET a.b = :v` reported `path one: [a, b], path two:
  [a]`, and now names `[a]` first.
- **A DELETE clause with an operand that isn't a set names DELETE's own type
  set.** The refusal ended `typeSet: ALLOWED_FOR_ADD_OPERAND`. It now ends
  `typeSet: ALLOWED_FOR_DELETE_OPERAND` whatever the key holds: a set, a value
  of another type, an item without the attribute or no item at all, for every
  operand type. DynamoDB answered that way in eu-west-2 and us-west-2 on
  30 November 2026. The refusal is made from the request alone, so UpdateItem
  no longer reads the item to word it.
- **`list_append` is read only in lower case.** An UpdateExpression that wrote
  `LIST_APPEND(...)`, or the name in any case but lower case, appended as
  `list_append` does. It is now refused as an unknown function, `Invalid
  UpdateExpression: Invalid function name; function: LIST_APPEND`, and
  nothing is changed, as DynamoDB answers in eu-west-2. `if_not_exists` in
  another case is not captured and is still read as the function.
- **Three UpdateItem refusals use DynamoDB's words.** All three were refused
  before, in other words:
  - a SET `+` or `-`, or an ADD, whose result needs more than 38 significant
    digits is `Number overflow. Attempting to store a number with magnitude
    larger than supported range`, where it was `Attempting to store more than
    38 significant digits in a Number`. Captured for UpdateItem's SET and
    ADD in eu-west-2 on 29 November 2026. A legacy `AttributeUpdates` ADD
    and the Update of a transaction share the arithmetic and so the message,
    which is not captured for them.
  - an empty set among `ExpressionAttributeValues` is `1 validation error
    detected: One or more parameter values were invalid: An string set  may
    not be empty` (or the number set and binary set forms), without the
    `ExpressionAttributeValues contains invalid value: ... for key :e`
    wrapper.
  - a legacy `AttributeUpdates` ADD of a Binary value has the `1 validation
    error detected: ` lead it lacked. Only Binary was captured. The other
    values ADD can't add to, a string, a BOOL, a NULL and a map, get the same
    lead from the same code.

- **Scan's refusal of a vector index ends with a full stop.** It's now `Scan
  operation not supported on this index type.`, as Query's already was and as
  DynamoDB answered in eu-west-2 on 29 November 2026. It had no full stop when
  first captured, in August 2026.

- **A table's ARN is accepted wherever a request names its table.** DynamoDB
  takes `arn:aws:dynamodb:<region>:<account>:table/<name>` in every
  `TableName` and as a key of a batch request's `RequestItems`. Dynoxide
  refused one as a malformed table name. It is now taken by GetItem, PutItem,
  UpdateItem, DeleteItem, Query, Scan, SearchVectors, BatchGetItem,
  BatchWriteItem, TransactGetItems, TransactWriteItems, CreateTable,
  DescribeTable, UpdateTable, DeleteTable, DescribeTimeToLive and
  UpdateTimeToLive, over HTTP, through the Rust API and the MCP tools, and in
  the wasm build for the operations it serves. The ARN must name the request's
  own region (the one it was signed for, or `dynoxide` where there is no
  usable one) and the account `000000000000`. `ConsumedCapacity.TableName` and
  the keys of a batch's `Responses`, `UnprocessedKeys`, `UnprocessedItems` and
  `ItemCollectionMetrics` spell the table the way the request did, and a table
  description gives the bare name. A transaction naming one item by ARN and by
  name is refused as two operations on one item. A batch naming one table both
  ways works on one of the two entries and drops the other, as DynamoDB's
  does; DynamoDB's choice between them varied from call to call, and Dynoxide
  keeps the ARN's. A faulty ARN is refused in DynamoDB's words for the part at
  fault (`Invalid AWS region`, `Invalid resource type`, the ARN format for an
  index or stream ARN), an ARN for another account with
  `AccessDeniedException`, and the batch operations with the one message they
  give any unusable ARN. A value that doesn't start `arn:` is held to the
  table-name rules as before.

  Most of this was captured on DynamoDB in eu-west-2 and us-west-2 on
  2026-11-29, and some of it follows from what was:
  - The refusal for another account's ARN was captured on GetItem, PutItem
    and DescribeTable. The other operations follow those three.
  - Where that refusal falls beside a second fault was captured on 30
    November 2026 for the item operations, the batch operations and the
    transactions. The item operations, BatchGetItem and the transactions
    report a fault the request shows by itself first, such as an expression
    that doesn't parse, a value an expression doesn't define, a missing key
    condition, a key given twice in a BatchGetItem, a `Keys` list that is
    empty or over 100, or a `ReturnConsumedCapacity` outside its enum. They
    refuse the account where the table would be looked up, so a fault about
    the key, such as one of the wrong type or an update to a key attribute,
    is never reached. Every other check Dynoxide makes before it looks a
    table up now comes ahead of the account too, such as an empty attribute
    name or an unused expression value; those follow from the captured ones
    and weren't captured themselves. BatchWriteItem refuses the account
    ahead of every other fault. The control plane and SearchVectors refuse
    it first too; SearchVectors wasn't captured.
  - A batch or a transaction naming tables of two accounts, the caller's
    own beside another's or two others, is refused with `Invalid request!
    All tables in the request must be from a single account.` and writes
    nothing (captured 30 November 2026). Where that falls beside a second
    fault wasn't captured; it comes ahead of the operation's own checks.
  - Every fault but one was sent to GetItem, PutItem and DescribeTable. The
    one is a table name of more than 255 characters, which wasn't captured
    and is worded after the too-short one. Five of the faults (another
    region, an unknown resource type, an index's ARN, a stream's ARN and an
    empty service) were also sent to UpdateItem, DeleteItem, Query, Scan, the
    batch operations, the transactions, UpdateTable and DescribeTimeToLive.
    The other faults are worded on each of those the way it worded the five. CreateTable, UpdateTimeToLive and DeleteTable were
    captured taking a sound ARN (DeleteTable also refusing another region's,
    in us-west-2 only), and word a faulty one as DescribeTable does.
    SearchVectors wasn't captured with an ARN at all, and words a faulty one
    as GetItem does.
  - `UnprocessedKeys` and `UnprocessedItems` only ever came back empty, so
    keying them by the request's spelling follows `Responses`, which was
    captured with items in it. BatchWriteItem's `ItemCollectionMetrics` was
    captured keyed by the ARN on 30 November 2026. TransactWriteItems keys its `ItemCollectionMetrics` by the request's
    spelling too, which wasn't captured for a table named by ARN.
  - A TransactWriteItems retry that reuses a `ClientRequestToken` and
    switches a table between its ARN and its name is the same request, so it
    is answered as a replay in read units rather than refused with
    `IdempotentParameterMismatchException`. The replay's `ConsumedCapacity`
    names the table the way the retry did (captured 30 November 2026). Its
    `ItemCollectionMetrics` is keyed the same way, which wasn't captured.

  In the Rust API, `validation::validate_table_name` and
  `validation::table_name_constraint_errors` now pass a usable table ARN and
  report a faulty one in the ARN's wording, reading the region of the request
  in hand, and `AuthMaterial::signing_region` is new.
- **A PartiQL statement naming its table by ARN gets DynamoDB's refusal.** A
  statement holds its table to the table-name rules, so
  `SELECT * FROM "arn:aws:dynamodb:..."` is a `ValidationException` saying
  `Table name should be within the length [3, 255] and only contain 'a-z',
  'A-Z', '0-9', '-', '_', '.'.`, on ExecuteStatement, in a
  BatchExecuteStatement member and in ExecuteTransaction. Dynoxide answered
  `Requested resource not found`. Any table name outside those rules in a
  statement now gets the same answer (captured for ARNs, in eu-west-2 and
  us-west-2 on 2026-11-29).
- **ListStreams refuses a table's ARN as its `TableName`.** ListStreams filters
  on a table name and takes no ARN in its place, so a table's ARN, with or
  without a stream, a stream's ARN, and an ARN for a missing table or another
  account are each a `ValidationException` saying `TableName must be at least
  3 characters long and at most 255 characters long`, as DynamoDB answered in
  eu-west-2 and us-west-2 on 30 November 2026. Dynoxide matched none of them
  and listed no streams. Any other name outside the table-name rules, such as
  `ab`, gets the same answer, which follows the rules AWS's API reference
  gives for this member and wasn't captured.

- **A `ScanFilter`, `QueryFilter` or `Expected` condition of any size runs.**
  Dynoxide writes an expression for a legacy condition, and measured it
  against the 4,096 bytes a caller's expression may have, so a long `IN`
  list was refused with `Expression size has exceeded the maximum allowed
  size`. DynamoDB runs a `ScanFilter` `IN` with 27,500 values (captured in
  eu-west-2 on 2026-11-29), and so does Dynoxide now. A `QueryFilter`, an
  `Expected` condition and a filter naming thousands of attributes run too,
  by inference. The values of a long `IN` list are looked up once for a
  request, not once for each item it reads.
- **Legacy `NOT_CONTAINS` no longer matches an item that lacks the
  attribute.** A `ScanFilter` or `QueryFilter` with `NOT_CONTAINS` returned
  items without the attribute. It now returns only items that have it and
  don't contain the value. Captured for a `ScanFilter` in eu-west-2 on
  2026-11-29; a `QueryFilter` is inferred. `Expected` changes the same way
  (see the entry on `Expected` with `NOT_CONTAINS` above).
- **A refused key condition is worded as DynamoDB words it.** `sk <> :v`, an
  `OR`, `contains` or `attribute_type` in a `KeyConditionExpression` is
  `Invalid KeyConditionExpression: Invalid operator used in
  KeyConditionExpression`, and `size(pk) = :n` is `Invalid
  KeyConditionExpression: KeyConditionExpressions cannot contain nested
  operations`. A reserved word gets the `Invalid KeyConditionExpression: `
  prefix it lacked. A range comparison on a partition key with a value of the
  wrong type is `Condition parameter type does not match schema type` ahead of
  `Query key condition not supported`. A legacy `KeyConditions` entry with
  `NE`, `CONTAINS` or `NULL` is `One or more parameter values were invalid:
  Attempted conditional constraint is not an indexable operation`. Dynoxide
  used to give each of these a wording of its own.

  Each of those was captured in eu-west-2 on 2026-11-29 as the only fault in
  its request: the range comparison on a table with no sort key, and the
  legacy operators on a table's sort key. Inferred from them: `NOT`, `IN`,
  `attribute_exists` and `attribute_not_exists` in a `KeyConditionExpression`;
  `size()` on the sort key or on the right of a comparison; the range
  comparison on a table with a sort key and on an index; and legacy `IN`,
  `NOT_NULL` and `NOT_CONTAINS`, and all six legacy operators on a partition
  key, an index's keys or an attribute that is no key.

  When a key condition has two faults, the one that comes first in its text
  is reported, as it was before these wordings changed. An operand in
  parentheses, such as `pk = (:v)`, is still the syntax error it was.
  DynamoDB was not asked about either.
- **`size()` in parentheses is read as an operand.** `(size(a)) = :n` was a
  syntax error and now runs. Captured for `(size(a)) = :n` in a Scan
  `FilterExpression`, in eu-west-2 on 2026-11-29. The other side of a
  comparison, `BETWEEN` and `IN`, and every other operation that takes a
  condition or filter, are inferred from it. Any other operand in
  parentheses, such as `a = (:n)`, `(a) = :n`, `a IN ((:n), :n2)` and
  `contains((s), :v)`, is still the syntax error it was, at the same token:
  nothing captured says DynamoDB reads it. `attribute_exists((` reports
  `Syntax error; token: "<EOF>", near: "("`, captured on PutItem and on a
  transaction's Put; the same text after any other function is still the
  syntax error at the second `(`.
- **A placeholder key without its `#` or `:` is reported inside the
  `1 validation error detected: ` envelope on PutItem, UpdateItem and
  DeleteItem.** It was sent bare, as GetItem still sends it. Captured on all
  four in eu-west-2 on 2026-11-29.
- **The size message for a Scan `FilterExpression` and a transaction's
  `ConditionExpression` ends at `size;`.** Both used to end `expression size:
  4097`, which us-east-1 sent on 2026-10-09. eu-west-2 left the figure out
  then and again on 2026-11-29, as every other expression does, and Dynoxide
  now follows it. The 2026-11-29 capture was a Scan of a table, and a
  transaction's ConditionCheck, Delete and Put. A Scan of an index and the
  condition of a transaction's Update are inferred. A Delete or
  ConditionCheck whose key nests 61 levels or more still gets the figure:
  see Behaviour changes.

- **UpdateTable names the index when one isn't there.** Deleting a global
  secondary index the table doesn't have answered `Requested resource not
  found: Table: <index> not found`. It now answers `Requested resource not
  found: Index <index> for table <table>`. An Update of such an index gets the
  same `ResourceNotFoundException`, where it used to get a
  `ValidationException` ending `Action Blocked: IndexUpdate`. A Delete naming
  a local secondary index gets `ValidationException` with `Cannot delete an
  index that is not a GlobalSecondaryIndex: <index>`. Captured against
  eu-west-2 on 29 November 2026. The one case left as it was is an Update of
  such an index with a capacity above 1,000,000,000,000, which still gets the
  `Action Blocked` message. DynamoDB wasn't sent that request.
- **UpdateTable's answer to a vector index delete lists the index as
  `DELETING`.** The index was missing from the answer. It is now in
  `VectorIndexes` with `IndexStatus` `DELETING`, as eu-west-2 answered on 29
  November 2026, and gone from the next DescribeTable as before. A deleted
  global secondary index is still left out of the answer.
- **UpdateTable's wording for three refusals matches DynamoDB's.** Creating an
  index under a name a global secondary index already has answers `Attempting
  to create an index which already exists`. `BillingMode: PAY_PER_REQUEST`
  sent with `ProvisionedThroughput` answers `ProvisionedThroughput cannot be
  specified when BillingMode is PAY_PER_REQUEST`. Switching a table that has a
  vector index to `PROVISIONED` answers `Vector indexes are only supported for
  PAY_PER_REQUEST tables`, which replaces the message captured for it on 12
  August 2026. The first and the third are as eu-west-2 answered on 29
  November 2026. The second was captured that day on a table that was already
  on demand, and is also given to a provisioned table the request would
  switch, which wasn't sent. Nor was the third request with a delete of the
  table's last vector index beside the switch: it was refused on 12 August,
  and now gets the new message.
- **DeleteTable's answer carries the members DynamoDB's does.** It described
  the deleted table almost as DescribeTable would, with its indexes each still
  `ACTIVE` beside a `TableStatus` of `DELETING`. `TableDescription` now has no
  `AttributeDefinitions`, `KeySchema`, `CreationDateTime`,
  `GlobalSecondaryIndexes`, `LocalSecondaryIndexes` or `VectorIndexes` member.
  For an on-demand table that leaves `TableName`, `TableId`, `TableArn`,
  `TableStatus`, `ItemCount` and `TableSizeBytes` (both 0),
  `ProvisionedThroughput`, `BillingModeSummary`, `TableThroughputModeSummary`
  and `DeletionProtectionEnabled`. That is what DynamoDB answered for an
  on-demand table with a global and a local secondary index in eu-west-2 and
  us-east-1 on 9 October 2026 and for one with a vector index as well in
  eu-west-2. In eu-west-2 and us-west-2 on 30 November 2026 it left the six
  out for tables with a hash key alone or with a range key, with a local
  index, a global one or both, on demand and provisioned. A provisioned table
  keeps its throughput and has no billing summary, and a table with a stream
  and a table class keeps `LatestStreamArn`, `LatestStreamLabel`,
  `StreamSpecification` and `TableClassSummary`, as they are answered.
  Keeping the encryption and on-demand throughput members is by extension.
  An on-demand table keeps `TableThroughputModeSummary`, as DeleteTable and
  DescribeTable both answered it on 9 October 2026. The 30 November answers were read through
  an AWS SDK for JavaScript whose model has no such member, so they could
  not show it either way.
- **A DeleteTable that fails part way leaves the table whole.** The table's
  SQLite tables were dropped one statement at a time and its metadata row
  deleted afterwards, so a failure in between left a table that was still
  listed with its data gone. The drops and the deletes are now one
  transaction, and a failure at any step leaves the table as it was, with its
  data and indexes.
- **UpdateTimeToLive names the attribute time to live is already on.**
  Enabling it on a second attribute answered `TimeToLive is already enabled
  with a different attribute name`. It now answers `TimeToLive is active on a
  different AttributeName: current AttributeName is <attribute>`, as eu-west-2
  did on 29 November 2026. It is still a `ValidationException`, and time to
  live stays on the first attribute.
- **CreateTable's answers to an unknown table class and to missing throughput
  match DynamoDB's.** Both as eu-west-2 answered on 29 November 2026:
  - A `TableClass` DynamoDB doesn't have answers `Invalid table-class
    parameter provided. Please try again with a valid table-class value:
    [STANDARD, STANDARD_INFREQUENT_ACCESS].` It used to answer with the `1
    validation error detected` message for an enum. UpdateTable now answers
    the same, `standard` and an empty string included, and ahead of a table
    that doesn't exist, as eu-west-2 and us-west-2 did on 30 November 2026.
  - A request with no `BillingMode`, no `ProvisionedThroughput` and an empty
    `AttributeDefinitions` answers `One or more parameter values were
    invalid: ReadCapacityUnits and WriteCapacityUnits must both be specified
    when BillingMode is PROVISIONED`. It used to answer `Invalid KeySchema:
    Some index key attribute have no definition`. The capture was of a key
    schema naming one attribute twice. A request with neither a billing
    mode nor throughput is now refused whatever else it holds: see Behaviour
    changes.
- **`TableClassSummary` carries `LastUpdateDateTime` after a class change.**
  DescribeTable gave `TableClass` alone. Once UpdateTable has changed the
  class it gives the time of the last change as well, as eu-west-2 did on 29
  November 2026. A table still in the class it was created with has no
  `LastUpdateDateTime`.
- **A table's billing summaries carry the time it became on-demand, and
  `BillingModeSummary` survives a switch to `PROVISIONED`.** An on-demand
  table was described with the mode alone in `BillingModeSummary` and
  `TableThroughputModeSummary`, and a table switched to `PROVISIONED` with no
  `BillingModeSummary`.
  - An on-demand table now carries `LastUpdateToPayPerRequestDateTime` in
    both summaries. For a table created on demand it equals
    `CreationDateTime`, as eu-west-2 and us-east-1 answered on 9 October 2026
    and eu-west-2 on 29 November 2026. For a table UpdateTable switched to on
    demand it is the time of the switch, as eu-west-2 answered in
    `BillingModeSummary` on 29 November 2026. The same time in
    `TableThroughputModeSummary` after a switch is by inference. DescribeTable,
    UpdateTable and DeleteTable carry it. CreateTable's own answer, which
    describes the table as `CREATING`, has the mode without the time, as
    before.
  - A table switched to `PROVISIONED` is described with a `BillingModeSummary`
    of `PROVISIONED`, as eu-west-2 answered on 29 November 2026. Whether that
    summary keeps the time of an earlier switch to on demand, and what
    `TableThroughputModeSummary` says of such a table, weren't captured: the
    summary has no time and `TableThroughputModeSummary` is left out, as
    before.
  - A table that has been provisioned since it was created still has no
    `BillingModeSummary`.

  The time of a switch is stored in the database. A table with no stored
  switch reports its creation time, which is every table an earlier release
  created, including one that release switched to on demand later.

- **An `EXISTS(SELECT ...)` statement works in ExecuteTransaction.** Every one
  was refused with `EXISTS can only be used in ExecuteTransaction write
  requests.` A statement such as `EXISTS(SELECT * FROM "t" WHERE pk = ? AND sk
  = ? AND flag = ?)` is now a condition check beside the transaction's writes.
  ExecuteStatement and BatchExecuteStatement refuse the statement as before.
  (#226)

  Three things about it were captured on DynamoDB:
  - the transaction commits when the item meets the condition (eu-west-2, 29
    November 2026);
  - when it doesn't, the transaction is cancelled with
    `ConditionalCheckFailed` for that statement and `None` for the others,
    and the reason carries no `Item` even when the statement asks for
    `ReturnValuesOnConditionCheckFailure: ALL_OLD` (eu-west-2 and us-east-1,
    10 October 2026);
  - a statement naming the key and no further condition is refused with
    `EXISTS() must contain a single item read with additional condition`
    (eu-west-2, us-east-1, eu-west-1 and us-west-2, 9 October 2026).

  The rest is decided without a capture:
  - an item that isn't there fails the check;
  - a statement with no WHERE clause, with part of the key, with its key
    under a top-level `OR` or given by `IN`, or naming a key attribute twice
    and nothing else, gets the refusal a statement naming only the key gets;
  - a read of an index is refused as a SELECT of one is in a transaction;
  - a key of the wrong type cancels the transaction with `ValidationError`,
    and a table that isn't there with `ResourceNotFound`;
  - the statement counts as an operation on its item, so a write to the same
    item beside it is refused, and beside a SELECT it gets the refusal for
    mixing reads and writes;
  - a transaction holding nothing but an EXISTS is accepted;
  - the check is charged as a TransactWriteItems ConditionCheck is, 2 write
    units for an item up to 1 KB;
  - a list of attributes in place of `*` is accepted and changes nothing;
  - a replay under a `ClientRequestToken` answers as the first call did,
    though the item checked has changed since;
  - a comment ahead of the statement is read as whitespace, as it is ahead
    of any other;
  - one with an `ORDER BY` is refused as every EXISTS was.
- **TransactWriteItems returns `ItemCollectionMetrics`.** With
  `ReturnItemCollectionMetrics: SIZE`, a committed transaction now reports
  each item collection its Puts, Updates and Deletes wrote to, for tables with
  a local secondary index, under the table's name. The field was always left
  out. DynamoDB's answer was captured for one Put, in eu-west-2 on 29 November
  2026. Updates and Deletes are counted as BatchWriteItem counts its writes,
  a ConditionCheck is left out, and a same-token replay returns the first
  call's metrics; none of those three has been captured. A cancelled
  transaction carries no metrics, as on DynamoDB in the same region on the
  same day. (#344)
- **The `transact_write_items` and `batch_write_item` MCP tools take
  `return_item_collection_metrics`.** Neither tool had a way to ask for
  `ReturnItemCollectionMetrics`, though both descriptions said the reply
  carried the metrics. `SIZE` now returns them, as the HTTP operations do.
- **A reused `ClientRequestToken` is refused in DynamoDB's words.** The
  `IdempotentParameterMismatchException` from TransactWriteItems and
  ExecuteTransaction now reads `Specified idempotent token was used with
  different request parameters within the idempotency window`, where it read
  `An error occurred (IdempotentParameterMismatchException)`. The MCP tools and
  the wasm build carry the same message.
- **A number set with a member spelt another way is the same TransactWriteItems
  request.** Under one `ClientRequestToken`, a Put whose item held
  `{"NS": ["1.0", "2"]}` where the first call's held `{"NS": ["1", "2"]}` was
  a mismatch. A number set's members are now compared by value, so it replays,
  as it did on DynamoDB in eu-west-2 and us-east-1 on 9 October 2026. That
  capture was of a top-level attribute of a Put's item. A number set inside a
  list or a map, or among an expression's values, is matched the same way,
  which has not been captured. Two things are left as they were, and neither
  has been captured: a number outside a set is compared as written, so
  `{"N": "1"}` then `{"N": "1.0"}` is a mismatch, and ExecuteTransaction
  compares a number set among a statement's parameters as written. (#233)
- **A transacted key that doesn't fit its table's schema is the only reason
  reported.** When one action's key had the wrong type and another action's
  condition failed, the cancellation listed both. It now gives `None` for
  every action but the one with the bad key. DynamoDB did that in eu-west-2 on
  29 November 2026 for a Delete whose key had the wrong type, on a table keyed
  on a partition key alone, beside a ConditionCheck that failed and beside an
  Update refused for an `ADD` to a string.

  The rest follows from that run and has not been captured. Any key refused
  with `The provided key element does not match the schema` has the same
  effect: one of the wrong type, one missing an attribute or carrying one too
  many, on a Delete, an Update or a ConditionCheck, on a table with a sort key
  as well. Every other reason is reported `None`, so a failed condition that
  asked for `ALL_OLD` loses its `Item` too. A Put whose key attribute has the
  wrong type is refused in other words, `Type mismatch for key`, and is
  treated as any other reason is: it keeps its own reason, leaves the others
  as they are, and is itself reported `None` beside another action's schema
  mismatch.
- **TransactWriteItems runs each action's own checks in request order.** It
  ran each kind of check across every action in turn, so a condition syntax
  error in the second action was reported ahead of a Delete key nested too
  deep in the first, and a request nested too deep for the JSON parser
  followed a different order again. On both paths the actions are now taken
  one at a time, and within each an empty attribute name comes first, then
  the checks of its expressions, then a key nested too deep.

  DynamoDB's order was captured in 14 requests, each setting a value nested
  too deep against one of five other faults: an empty attribute name, a
  condition's syntax error, an unused value, a condition that is too long and
  an UpdateExpression that is too long (eu-west-2 and us-east-1 on 9 October
  2026, and eight more regions). That any two of those faults are reported in
  action order is taken from those requests and has not been captured.

  Three kinds of fault are still looked for in every action first, as they
  were, so one in a later action is reported ahead of any of the above in an
  earlier one: a value refused as the request is read (a malformed number,
  say), a table name outside its pattern, and a
  `ReturnValuesOnConditionCheckFailure` outside its values. A missing table
  and two actions on one item are still reported after every action's own
  checks, as on DynamoDB, where a later action's syntax error came ahead of an
  earlier action's missing table (us-east-1 and eu-west-2 on 9 October 2026).
- **A TransactWriteItems request over 4 MB says how large it was.** The
  refusal now reads `Transaction payload size cannot exceed 4MB. Payload Size:
  4393092`, with the request's own total, where it read `Collection size of
  items exceeded, ...`. DynamoDB gave that message and that figure for eleven
  Puts of 399,372 bytes each, in eu-west-2 on 29 November 2026: the figure is
  the sum of the items' sizes. What an Update, a Delete or a ConditionCheck
  adds to it (its key, and an Update's expression values) has not been
  captured. The limit has not moved. That it is 4,194,304 bytes exactly is
  taken from the 4 MB in AWS's API reference and has not been captured
  either.
- **TransactGetItems refuses a key's malformed number or repeated set member
  as GetItem does.** A key such as `{"N": "abc"}` is refused up front with
  `The parameter cannot be converted to a numeric value: abc`, and a repeated
  set member with `One or more parameter values were invalid: Input collection
  ["a", "b", "b"] contains duplicates.`, the wording 31 of 33 regions gave on
  13 November 2026 and eu-west-2 still gave on 29 November. The
  `transact_get_items` MCP tool follows.
- **A PartiQL statement DynamoDB can't read is refused in DynamoDB's words.**
  Each of these was refused already, with a detail of Dynoxide's own after
  `Statement wasn't well formed, can't be processed: `. They now end as
  DynamoDB's did in eu-west-2 on 29 November 2026:
  - a string that never closes, and a backslash before a quote
    (`'rock\'n\'roll'`): nothing after the colon;
  - `SELECT *` with no FROM: `Expected FROM after SELECT list`;
  - an UPDATE with no SET or REMOVE, and one with a FROM after its table
    (`UPDATE "t" FROM "t" SET ...`, which read `Aliasing is not supported`):
    `Expected data manipulation`;
  - an INSERT with nothing after its table, and a point with no digit after
    it (`.e5`): `Unexpected term`.

  Answered the same way and not captured: a backslash anywhere else in a
  statement (nothing after the colon), and a `-` or `+` with no number after
  it (`Unexpected term`).
- **A PartiQL statement DynamoDB reads and then refuses says why, without the
  envelope.** These read `Statement wasn't well formed, can't be processed:
  Unexpected token after expression` or another syntax error, and now give
  what DynamoDB gave in eu-west-2 on 29 November 2026:
  - `DROP TABLE "t"`: `Unsupported operation: DropTable`;
  - a `LIMIT` clause: `Unsupported clause: LIMIT at`, then where the token
    after `LIMIT` is. The capture is `SELECT * FROM "t" LIMIT 1`. Refused the
    same way and not captured: a `LIMIT` after a WHERE clause or an ORDER BY
    or inside a transaction's `EXISTS(SELECT ...)`, and one followed by a
    longer number, a string, a name or a `?`, placed at that token with its
    length. Page a SELECT with the request's `Limit`;
  - `RETURNING` on an INSERT: `RETURNING is not supported in INSERT`. It was
    captured as a member of a BatchExecuteStatement, where it is the
    statement's own error and the rest of the batch runs; ExecuteStatement is
    taken to say the same;
  - a bare word as a value, `VALUE {'pk': 'a', 'flag': yes}`: `Unsupported
    data type: yes under key root at`, then where the word is. The capture is
    one word at the top of the item. Not captured: of two words the first is
    named, as it was before;
  - a negative list index in an UPDATE, `SET tags[-1] = ?`: `List index is
    not within the allowable range; index: [-1] at`, then where its digits
    are. Refused the same way and not captured: a REMOVE path, and an index
    written `-0`, `- 1`, `-1.5`, `-1e2` or `-01`, named as written after the
    sign.
- **A SELECT with many ANDed OR pairs that each name the sort key runs.**
  `pk = 'k' AND (sk = 's0' OR x = 0) AND ... AND (sk = 's8' OR x = 8)`, nine
  pairs, was refused with `WHERE clause is too complex to evaluate`, where two
  pairs ran. It now runs and returns no rows, as on DynamoDB in eu-west-2 and
  us-east-1 between 3 and 5 November 2026, where it cost 2 read units on a
  table of four small rows: a scan of the whole table, which is what it is
  charged here (see Behaviour changes). A clause whose key conditions come to
  more than 256 OR branches is checked for overlapping sort-key conditions
  branch by branch, and is still refused when none of the first 256 settles
  it. That lets other wide clauses run that were refused, none of them
  captured: pairs of two sort-key equalities, of `sk <` and `sk >`, of `sk <>`
  and a filter, pairs with a third arm, and two wide alternations on the sort
  key. Each reads its partition and is charged for that read and for 256
  branches, at one unit each with `ConsistentRead` and half a unit without
  (128.5 for a small partition), which is what the same clause one pair
  narrower costs at most when its rows are small.
- **A SELECT on an index may filter on an attribute the index doesn't carry
  when the key is named inside each OR branch.** `(pk = 'P' AND lsk = 1 AND
  not_projected = 'a') OR (pk = 'P' AND lsk = 3 AND projected = 'b')` on a
  local index was refused with `Secondary index lsi1 does not project one or
  more filter attributes`. It now runs, as on DynamoDB in eu-west-2 on 29
  November 2026. The branch that filters on the missing attribute is tested
  against the index's copy of the row, where the attribute is absent: it
  matched nothing there though the table's item held the value it asked for.
  The refusal stands when the index's partition key is beside the filter,
  joined to the rest of the clause by AND. That one statement is what was
  captured. Other clauses that pin a local index's key only inside their
  branches run the same way and were not: both branches filtering on what the
  index lacks, three branches, a range on the index's sort key in a branch, an
  OR nested in a branch, and a test an absent attribute passes
  (`attribute_not_exists`, `IS MISSING`, `<>`), which returns the row. On a
  global index nothing was captured, and the statement is refused as it was.
- **A SELECT list naming attributes a global index doesn't carry is refused
  with them in DynamoDB's order.** `Global secondary index gsi-keys does not
  project [...]` listed the attributes in the order the statement named them.
  `SELECT nonproj, lsiSk` and `SELECT lsiSk, nonproj` now both get `[nonproj,
  lsiSk]`, as DynamoDB gave in eu-west-2 and us-east-1 on 14 November 2026.
  The order used is a Java hash set's, which fits that one pair of names and
  has not been captured for others.
- **A BatchExecuteStatement SELECT refused for overlapping key conditions
  fails alone.** A SELECT such as `pk = 'p' AND hue = 'red' OR pk = 'p' AND sk
  = '2'` beside a statement reading the same key had the whole batch refused
  with `Provided list of item keys contains duplicates`. The SELECT now gets
  `Overlapping conditions with range keys are not supported in where clause`
  as its own error and the other statement runs, as on DynamoDB in eu-west-2
  on 29 November 2026. The batch captured had the refused SELECT first; the
  other order is answered the same way and was not. Two SELECTs each refused
  that way for one key are still duplicates, as they were, which was not
  captured either.
- **A BatchExecuteStatement UPDATE that fails on the stored value names its
  table.** When an UPDATE is refused for what it finds in the item, with `An
  operand in the update expression has an incorrect data type` or `The
  document path provided in the update expression is invalid for update`, its
  response now carries `TableName` beside the error, as DynamoDB's did in
  eu-west-2 on 29 November 2026. The two statements captured were `SET s = s +
  1` on a stored string and `SET m.x.y = 1` through a stored number. Other
  UPDATEs that fail for the same two reasons name their table too and were
  not captured: a stored value of the wrong type for the operation
  (`list_append` on a number, `set_add` of a number to a string set), and a
  path the stored item can't hold (`SET nope.x = 1`, `REMOVE n.x`, `SET s[0] =
  1`), with or without RETURNING. A statement refused before it reads the
  item still names no table, and neither does one that fails on its item for
  another reason, such as an attribute that isn't there, a number too large
  or two paths that overlap.

- **BatchGetItem names no table when the 100-key cap is passed across
  several tables.** A request for more than 100 keys in all, with no table
  over 100 by itself, is now refused with `Too many items requested for the
  BatchGetItem call`, as DynamoDB answered in eu-west-2 on 29 November 2026
  for 60 keys on one table and 41 on another. It used to get the
  single-table message, `Value at 'RequestItems.<table>.member.Keys' failed to
  satisfy constraint: Member must have length less than or equal to 100`,
  naming the table with the most keys. A table holding more than 100 keys by
  itself still gets that message.
- **The batch operations report a fault the request shows by itself ahead of
  their count across tables.** BatchGetItem for more than 100 keys across
  tables, with none over 100 by itself, now reports a
  `ReturnConsumedCapacity` outside its enum, a `ProjectionExpression` that
  doesn't parse, or a key given twice, even in a table that doesn't exist,
  ahead of `Too many items requested for the BatchGetItem call`.
  BatchWriteItem for more than 25 writes across tables reports a
  `ReturnConsumedCapacity` or `ReturnItemCollectionMetrics` outside its enum
  ahead of `Too many items requested for the BatchWriteItem call`. Both used
  to give the count. A key that doesn't fit its table and a table that
  doesn't exist still give way to the count, and so does a key written twice
  on BatchWriteItem. Captured on DynamoDB in eu-west-2 and us-west-2 on 30
  November 2026. Any other fault beside the count, such as an empty attribute
  name, wasn't captured and still gets the count.
- **DescribeStream returns the table's `KeySchema`.** `StreamDescription` had
  no `KeySchema`. It now carries the key schema of the stream's table, as
  DynamoDB's does (eu-west-2, 2026-11-29).
- **A stream ARN that names no stream gets DynamoDB's two messages.**
  DescribeStream and GetShardIterator both answered `Requested resource not
  found: Stream: <arn>`. DescribeStream now says `Requested resource not
  found: Stream: <arn> not found` and GetShardIterator `Requested resource not
  found: Stream does not exist`, as DynamoDB does for an ARN whose table
  doesn't exist (eu-west-2, 2026-11-29). An ARN for a table that has no
  stream, and a string with no table in it, weren't captured and get the same
  two answers.
- **GetRecords words an unreadable iterator as DynamoDB does.** The
  `ValidationException` said `Invalid shard iterator`. It now says `Invalid
  ShardIterator` (eu-west-2, 2026-11-29).

## [1.8.2] - 2026-12-03

The crate moves to `dynoxide-rs` 4.2.0. `ServerOptions::with_allowed_origins`
is new and `server::serve_with_options` joins the documented API, so it's a
minor rather than a patch. Everything else a user installs carries 1.8.2. It
changes behaviour in a patch because it is a security fix:
[versioning.md](docs/versioning.md) has the rule.

### Security

- **A web page open in the developer's browser could read and change the
  database through the HTTP server**
  ([GHSA-9hqg-j4p2-jj98](https://github.com/nubo-db/dynoxide/security/advisories/GHSA-9hqg-j4p2-jj98),
  High). From 0.9.5 to 1.8.1, which is every earlier release (crate
  `dynoxide-rs` 0.9.5 to 4.1.1), the DynamoDB listener answered a CORS
  preflight from any origin with `Access-Control-Allow-Origin: *`, and
  Dynoxide doesn't verify request signatures. While the server was running,
  any page open in the same browser could list, read, write and delete tables
  with `fetch()`. The listener didn't check the `Host` header either, so a
  DNS-rebinding page could do the same without CORS. The MCP listener never
  sent that header and is not affected by this; its own origin check dates
  from 0.9.13. The engine embedded as a library with no server started is not
  affected either. The server now answers a request that carries an `Origin` header
  only when the origin is a loopback one, and refuses any other with `403`
  before any operation runs: see Behaviour changes. SDKs and the AWS CLI send
  no `Origin` and are unaffected, so most people only need to upgrade. If
  you call Dynoxide from a page that isn't on `localhost`, `127.0.0.1` or
  `[::1]`, start it with `--cors-allow-origin <origin>` as well. `Host` is
  still not checked: a loopback-only rule would break Docker port mappings
  reached by service name, CI service containers and `host.docker.internal`,
  and every Dynoxide operation is a POST, on which browsers always send
  `Origin`, so a rebound page is refused by its origin.
  [SECURITY.md](SECURITY.md#the-dynamodb-http-listener) lists what the check
  doesn't cover. The 0.9, 0.12 and 0.13 lines get the same fix in 0.9.14,
  0.12.1 and 0.13.1. No other older line does, so from anything else move to
  1.8.2, or to crate 4.2.0. Reported by @hgrgr.

### Behaviour changes

- **The HTTP server refuses a request from a browser origin that isn't a
  loopback one.** A request that carries an `Origin` header is served only
  when the origin is `http` or `https` with the host `localhost`, `127.0.0.1`
  or `[::1]`, on any port. Any other origin gets `403` with a plain-text body
  before any operation runs, on every method and path, CORS preflights
  included. That covers `Origin: null`, which a page opened from a `file://`
  URL or running in a sandboxed iframe sends, so serve such a page from a
  loopback port. All of these used to be served. A request with no `Origin`
  header is served as before. The first refusal of each origin, for up to 16
  origins in one run, writes an error line to the server's log, and it and
  the `403` body name `--cors-allow-origin`. After the sixteenth, one more
  line says that later refusals are logged at debug level only. DynamoDB
  answers every origin, and so does DynamoDB Local by default. Dynoxide no
  longer does, because it doesn't verify signatures. The check is in the
  library, so `server::start`,
  `server::serve_on` and `server::serve_with_shutdown` in the `dynoxide-rs`
  crate refuse in the same way.
- **`Access-Control-Allow-Origin` carries the request's origin in place of
  `*`.** A response to an allowed origin, preflights included, names that
  origin and adds `Vary: Origin`. With `--cors-allow-origin '*'` it carries
  `*` as before.

### Added

- **`--cors-allow-origin <ORIGIN>`** on `dynoxide`, `dynoxide serve` and
  `dynoxide import --serve` allows a browser origin besides the loopback
  ones, and can be repeated. A value is a scheme, a host and an optional
  port with no path, such as `http://dev.example:3000`; with no port, only
  the scheme's default port matches. Anything else stops the server from
  starting, with a message naming the value. `--cors-allow-origin '*'`
  answers every origin, `null` included, as earlier releases did, and any
  page open in a browser on the machine can then reach the database. `null`
  can't be allowed by name. The npm, PyPI and PHP launchers pass no origin
  flag in 1.8.2, so to call Dynoxide from a page on a non-loopback origin,
  run the `dynoxide` binary directly with the flag.
  [http-server.md](docs/http-server.md#calling-dynoxide-from-a-browser-page)
  has examples.
- **`ServerOptions::with_allowed_origins`** in the `dynoxide-rs` crate, from
  4.2.0, does the same for a Rust program that serves with
  `dynoxide::server`. It takes the same values as the flag and returns an
  error naming the first that isn't one.
- **`server::serve_with_options` is part of the crate's documented API**,
  from 4.2.0. It serves a listener from `server::bind` the way the binary
  does, with whatever the `ServerOptions` ask for: it prints the listening
  line unless the options are quiet, installs handlers for Ctrl+C and, on
  Unix, SIGTERM, and returns only on one of those signals or the
  `ServerOptions::with_shutdown_trigger` channel. A program that needs its
  own shutdown future keeps `server::serve_with_shutdown`, which answers the
  loopback origins only. [library.md](docs/library.md#browser-origins) has
  an example.

### Fixed

- **`export_env()` in the Python package also sets
  `AWS_ENDPOINT_URL_DYNAMODB_STREAMS`.** The SDKs treat DynamoDB Streams as a
  separate service with its own variable, so a Streams client created after
  the export went to AWS. The launcher contract in
  [launcher.md](docs/launcher.md) now lists the variable too. (#362)
- **Ctrl+C in a Python REPL no longer stops a server from
  `dynoxide.start()`.** The server ran in the caller's process group, so
  interrupting a slow statement in IPython or the Python REPL stopped it too,
  even when the `KeyboardInterrupt` was caught. With Dynoxide 1.7.0 or later
  it now gets a process group of its own, and `--exit-with-parent` still stops
  it when Python exits. Older binaries stay in the caller's group, because
  that is how they're cleaned up. pytest wasn't affected. (#360)

## [1.8.1] - 2026-11-26

The crate moves to `dynoxide-rs` 4.1.1. Everything else a user installs
carries 1.8.1.

### Behaviour changes

- **Conformance fixes now ship as patch releases.** A fix that brings an
  answer closer to DynamoDB's, backed by a recorded AWS observation, used to
  take a minor. From 1.8.1 it takes a patch, so a minor pin such as `~1.8.0`
  or `dynoxide:1.8` no longer holds behaviour still. Pin an exact version to
  do that. [versioning.md](docs/versioning.md) has the details for each
  package manager.
- **DescribeStream returns a `ShardId` in DynamoDB's shape.** It's now
  `shardId-`, the stream's creation time in milliseconds as 20 digits, `-` and
  8 hex digits: 37 characters whatever the table's name, as DynamoDB returned
  when captured against eu-west-2 on 26 November 2026. It used to be
  `shardId-00000001-` followed by the table name, which boto3 and the PHP SDK
  refuse before sending GetShardIterator when the name is under 11 characters,
  and which ran past the 65 characters DynamoDB's API allows when the name was
  over 48. A stream keeps its ID across restarts, and a new stream on the same
  table, after disabling and re-enabling it or recreating the table, gets a
  new one. GetShardIterator still accepts the old form, and shard iterators
  from earlier releases still read, so a consumer that kept either can still
  read the stream. A consumer that tracks shards by ID, such as one built on
  the Kinesis Client Library, sees the stream's shard change once on upgrade,
  and reads it from where its settings start a new shard. Database files need
  no upgrade.
  ([#361](https://github.com/nubo-db/dynoxide/issues/361))
- **GetShardIterator refuses a `ShardId` the stream doesn't have** with
  `ResourceNotFoundException` and `Requested resource not found: Shard does
  not exist`, as DynamoDB does. That includes the ID of an earlier stream on
  the same table. It used to hand back an iterator that read nothing. Captured
  against eu-west-2 on 26 November 2026.
- **Enabling a stream that is already enabled is refused.** UpdateTable with
  `StreamEnabled: true` on a table whose stream is on now fails with
  `ValidationException` and `Table already has an enabled stream: TableName:
  <name>`, whatever the view type, and leaves the stream alone. It used to
  succeed and start a new stream, with a new ARN and `ShardId`, under any
  consumer reading the old one. Disable the stream first to change its view
  type, as on DynamoDB. Captured against eu-west-2 on 26 November 2026.

### Added

- **A Python package.** `pip install dynoxide` installs Dynoxide with a
  `start()` function and a pytest plugin. It is published to PyPI from each
  release, starting with 1.8.0.

### Fixed

- **A refused CreateTable no longer leaves the table half-created, and
  deleting one no longer drops another table's data.** Dynoxide stores each
  table in an SQLite table of the same name, and SQLite compares table names
  ignoring case. So CreateTable `users` beside an existing `Users`, a name
  matching one of Dynoxide's own tables (`_tables`, `_config`,
  `_stream_records`) in any case, or a name starting `sqlite_`, failed after
  the table had already been listed. The listed table then read and wrote the
  other table's items, and DeleteTable on it dropped the other table, or for
  `_tables` the list of every table. CreateTable now refuses these names with
  `ResourceInUseException` before writing anything, and makes a table in one
  transaction, so a failure at any step leaves nothing behind. DeleteTable
  drops only tables that belong to the table being deleted. If an earlier
  release listed a table after refusing to create it, delete it: that is now
  safe and leaves the other table alone. Until it's deleted, CreateTable also
  refuses its name in any other case, since the listing would read and write
  the new table. DynamoDB accepts these names, and Dynoxide still refuses
  them ([#366](https://github.com/nubo-db/dynoxide/issues/366)).
  ([#365](https://github.com/nubo-db/dynoxide/issues/365))
- **Two indexes of the same kind whose names differ only in case are
  refused.** Each index is stored in an SQLite table named after it, so
  `byG` and `BYG` would share one. CreateTable and UpdateTable now refuse the
  second with `ValidationException` and the duplicate-index message, including
  two GSI creates in one UpdateTable call. Adding a vector index this way
  through UpdateTable used to succeed and delete the first index's data; adding a GSI failed with `InternalServerError`.
  DynamoDB accepts these names
  ([#366](https://github.com/nubo-db/dynoxide/issues/366)).
  ([#365](https://github.com/nubo-db/dynoxide/issues/365))
- **Scaffolding from a schema file reports a table it can't create**, such as
  `users` beside `Users`, instead of skipping it as one that already exists.

## [1.8.0] - 2026-11-20

The crate moves to `dynoxide-rs` 4.1.0. `server::bind` is new, and
`server::start` now refuses a fixed port that a listener holds on the other
loopback family, so it's a minor rather than a patch. Everything else a user
installs carries 1.8.0.

### Behaviour changes

- **A taken `--port` on `serve` or `import --serve` exits `4` instead of
  `1`.** A script that checks for a non-zero exit is unaffected; one that
  checks for exactly `1` needs to accept `4` too. `mcp --http` still exits `1`.
- **`--mcp-port` can't be the same as a fixed `--port`.** With `--mcp`,
  `serve` and `import --serve` exit `1` before binding anything when the two
  match, whatever the hosts. On macOS, an MCP listener on `127.0.0.1` could
  bind beside DynamoDB on `0.0.0.0` and take the loopback requests meant for
  it. The default `--mcp-port` counts, so `serve --port 19280 --mcp` and
  `import --serve --port 8100 --mcp` now need `--mcp-port` set to another
  port. So does DynamoDB on `127.0.0.1` with MCP on `[::1]` on one port,
  which used to work.
  ([#355](https://github.com/nubo-db/dynoxide/issues/355))
- **A listener on the other loopback family now counts as a taken port.**
  `dynoxide --port 8000` refuses to start when something listens on
  `[::1]:8000`, and `--host '[::1]'` refuses when something listens on
  `127.0.0.1:8000`, because a `localhost` client may reach that listener
  first. Before, Dynoxide started beside it. The check is in the library, so
  `server::start` in the `dynoxide-rs` crate refuses in the same way.
- **The ports are bound before the database is touched or an import runs.**
  `serve` and `mcp --http` bind them before they create or open the
  `--db-path` file, and `import --serve` before it imports. A port that was
  taken or couldn't be bound used to leave a new database file behind, or
  turn up only after a full import. A client that connects before the server
  is ready now waits instead of being refused. With `--mcp`, the "Starting
  DynamoDB HTTP server" line now comes after the binds, so a bind that
  fails prints its error without it.
- **The `dynoxide-rs` crate needs tokio 1.46 or later**, up from any 1.x.
  Starting DynamoDB and MCP together uses `join!` with `biased;`, which
  arrived in 1.46. A project that pins an older tokio has to move up.

### Added

- **`dynoxide serve` exits `4` when its `--port` is already taken.** Every
  startup failure used to exit `1`, so a launcher could only spot a taken port
  from the stderr wording, which differed between the pre-bind check, the bind
  itself and Windows. Now a listener on the port and a bind that fails because
  the port is in use both exit `4`, with the same `port N is already in use`
  message. A permission error, such as a privileged port or a port in a range
  Windows has reserved, still exits `1`; on Windows the message says how to
  list the reserved ranges. `docs/launcher.md` moves to launcher contract 2 to
  cover it.
- **npm `start()` takes a `port` option.** It defaults to 0, so the operating
  system picks a free port as before. A fixed port is for dev setups where
  something needs the endpoint in advance, such as a second app or an `.env`
  file. If that port is taken, `start()` rejects with `DYNOXIDE_PORT_IN_USE`,
  naming the port in the message and in `err.port`. An invalid port (`"8000"`, `-1`, `70000`) makes `start()`
  reject with a `TypeError` or `RangeError` before anything is run.
- **`server::bind` in the `dynoxide-rs` crate.** It binds a listener with the
  checks `server::start` makes: it refuses a port another listener answers
  on, and binds exclusively on Windows. Hand the listener to
  `server::serve_with_shutdown` to serve it until your own shutdown future
  resolves. ([#257](https://github.com/nubo-db/dynoxide/issues/257))

### Fixed

- **An MCP port that can't be bound now stops startup.** With `serve --mcp`
  or `import --serve --mcp`, Dynoxide used to start DynamoDB and serve, and
  only report the MCP bind error (exit `1`) when it was stopped. Both
  listeners are now bound before either serves, so it exits `1` straight
  away, before the ready line or the "Dynoxide listening on" line. Two
  `--mcp` instances on one machine each need their own `--mcp-port`, since
  they'd otherwise both take the default (19280 for `serve`, 8100 for
  `import --serve`). An `--mcp-port` the same as a fixed `--port` is now
  refused, as set out under Behaviour changes.
  ([#354](https://github.com/nubo-db/dynoxide/issues/354),
  [#355](https://github.com/nubo-db/dynoxide/issues/355))
- **A stderr nobody reads no longer costs the exit status.** Writing to
  stderr once its reader had gone made the release build abort, so a launcher
  that had closed the pipe saw a crash instead of the status it was waiting
  for, such as `4` for a taken port. Dynoxide now ignores a failed write to
  stderr, the import report included.
  ([#324](https://github.com/nubo-db/dynoxide/issues/324))
- **`import` runs in a debug build without either server.** A debug build
  with `import` but without `http-server` or `mcp-server` panicked in one of
  clap's checks as soon as `import` ran. Release builds skip that check.
  ([#314](https://github.com/nubo-db/dynoxide/issues/314))

## [1.7.0] - 2026-11-17

The crate moves to `dynoxide-rs` 4.0.0, because the `rusqlite` move changes
public types: see Breaking (Rust API). Everything else a user installs carries
1.7.0. The first writable open by this release moves a database to schema
version 12, which 1.3.0 to 1.6.0 refuse: see the parallel scan entry under
Fixed.

### Security

- **`rusqlite` moves to 0.43.0, which brings `libsqlite3-sys` 0.40.0 and
  SQLite 3.54.1,** for RUSTSEC-2026-0459 (CVE-2026-119375). SQLite before
  3.54.0 can return stale memory when it opens a database together with a
  `-wal` file whose page size differs, so a crafted pair of files could leak
  bytes from the process. Every native build bundles SQLite, so this reaches
  any Dynoxide that opens a database file someone else could have written.
  The encrypted builds (the `encryption`, `encryption-cc` and
  `encrypted-full` features) get the same fix through SQLCipher 4.20.0,
  which is built on SQLite 3.54.1. Crate users get the fix from
  `dynoxide-rs` 4.0.0, since the `rusqlite` move changes public types (see
  Breaking below).
- **`rmcp` moves to 3.9.0** for RUSTSEC-2026-0457 and RUSTSEC-2026-0462.
  Both are in `rmcp`'s HTTP client code, which Dynoxide does not compile: the
  MCP server uses only `rmcp`'s server features. cargo-deny checks the whole
  dependency, so it moves anyway.

### Behaviour changes

- **The MCP HTTP server refuses request bodies over 16 MiB with a 413**, the
  same limit as the DynamoDB endpoint. `rmcp` 2 had no limit, and `rmcp` 3
  defaults to 4 MiB, which would have refused a large `bulk_put_items`. Over
  stdio, `rmcp` 3 now drops a single message line longer than 16 MiB.
- **A stdio MCP server (`dynoxide mcp`, `dynoxide import --mcp`) writes its
  log output to stderr**, so stdout carries only MCP messages. Before, a log
  line could reach the client mixed in with them. Every other mode still logs
  to stdout.
- MCP clients can also speak protocol version 2026-07-28, which `rmcp` 3
  serves without an `initialize` step. Clients on earlier versions see no
  change.
- **A paged read by partition key ends on the page holding its last row.**
  An ascending Query, or a PartiQL `SELECT` read by partition key, with no
  filter and a sort key condition that is absent or closed above (`BETWEEN`,
  `<=`, `<`, `=`), returns no `LastEvaluatedKey` or `NextToken` on that page,
  where it used to add an empty page after it. This holds on tables and on
  both kinds of index, and on an index an ascending `>=` ends the same way.
  The read looks one row ahead to know, and that row is neither counted in
  `ScannedCount` nor charged. Descending and filtered reads, a `>` or a
  table's `>=`, and Scan keep the empty page. `begins_with`, and a Query of
  a multi-attribute index by its partition attributes alone, vary on
  DynamoDB, so Dynoxide keeps the empty page for them too. An index with no
  sort key, a PartiQL read of a table with no sort key, and a PartiQL clause
  written with a `NOT`, such as `NOT NOT pk = 'k'`, page as they did before.
  A Query of a table with no sort key ends on its item's page
  ([#291](https://github.com/nubo-db/dynoxide/issues/291)).
- **A bare name on the right of a PartiQL SET is an attribute, not a
  string.** `SET z = s` copies the attribute `s`, and is refused when the
  item has none, where it used to write the string `s`, as DynamoDB does.
- **A path set against a key attribute is refused on a PartiQL read by
  key.** With the partition key given, by `=` or by `IN` with one value or
  several, `begins_with(sk, s)`, `begins_with(s, sk)`, `sk = t`, `sk > t`,
  `sk BETWEEN t AND 'z'` and `pk = s` are refused as a filter on the key,
  even beside an equality on the sort key, as DynamoDB refuses them. These
  used to run as filters. A clause that gives the partition key only under a
  NOT, or puts another condition on it (`pk <> 'z'`, a second `IN`), is a
  scan, and still runs. Overlapping key conditions are refused first, and
  `pk = 'a' AND (sk = t OR n = 5)` is refused as overlapping, where
  `pk = 'a' AND (sk <> t OR n = 5)` runs. The overlap check and ORDER BY take
  the same view of a read by key, so `NOT NOT pk = 'a' AND (sk = t OR n = 5)`
  runs, and `pk = 'a' AND pk <> 'z' ORDER BY sk` is refused for having no
  partition key condition.
- **A Query on a table with no sort key refuses an `ExclusiveStartKey`**,
  as DynamoDB does, with `The provided exclusive start key is invalid`. Such
  a Query never returns a `LastEvaluatedKey`, so there is no key to pass
  back; a caller that built one from an item's own key used to get that item
  again. See the entry under Fixed.

### Added

- **`--ready-json` prints one JSON line to stdout once the server is ready**,
  so a launcher in another language can read the endpoint, port and process ID
  without parsing the human startup line. With the flag, stdout carries only
  that line and log output moves to stderr. It works on `serve` and the
  no-subcommand form, and `dynoxide mcp` refuses it. The line's fields and how
  they may change are in `docs/versioning.md`. The library gains
  `ServerOptions::with_ready_line`.
- **`--exit-with-parent` shuts the server down gracefully when stdin closes**,
  so a server started by a test runner stops when the runner exits, even if
  the runner is killed outright. Closing stdin is also a graceful way to stop
  the server on Windows, where there is no SIGTERM. Only pass it with stdin on
  a pipe: with stdin closed, the server stops as soon as it starts. `dynoxide
  mcp` refuses it, because stdio mode already exits when stdin closes. The
  library gains `ServerOptions::with_shutdown_trigger`, which stops the HTTP
  server when a `tokio::sync::watch` channel says so.
- **`docs/launcher.md` describes how a wrapper for another language finds,
  verifies, starts and stops Dynoxide**, so wrappers behave alike.
- **The npm package exports `start()`**, which runs Dynoxide on a free port
  for a test suite and returns its endpoint, region, credentials and a
  `stop()`. It follows `docs/launcher.md`. The package gains TypeScript types and an `exports` map that keeps
  `dynoxide/bin/dynoxide` and `dynoxide/package.json` importable.

### Changed

- The declared MSRV is now 1.89, which `rusqlite` 0.43 needs.
- **`--help` and the Homebrew formula describe Dynoxide as a DynamoDB
  emulator verified against AWS**, rather than a drop-in replacement for
  DynamoDB Local.

#### Breaking (Rust API)

- `Storage::conn()`, `DynoxideError::SqliteError` and
  `storage_backend::from_rusqlite` now use `rusqlite` 0.43's types, so code
  that passes them to or from its own `rusqlite` needs 0.43 too. The next
  crate release is `dynoxide-rs` 4.0.0.
- `StorageBackend` gains `fill_hash_prefixes`, which the open that brings a
  database up to schema version 12 calls. The trait is sealed, so only
  Dynoxide's own backends implement it. It arrives with `dynoxide-rs` 4.0.0.

### Fixed

- **A server whose launcher was killed now shuts down cleanly.** If the
  launcher had been reading the server's stderr through a pipe, the shutdown
  line failed to write and the release build aborted before closing the
  database, leaving its write-ahead log behind. Writes weren't lost, but the
  shutdown wasn't the clean one `--exit-with-parent` promises. Informational
  lines on the `serve` path now drop a failed write instead, and so does the
  log `RUST_LOG` turns on, which otherwise also dropped every request served
  after the launcher stopped reading.

- A Query on a table with no sort key no longer returns a
  `LastEvaluatedKey`, as DynamoDB never does for one: a partition of such a
  table holds at most one item, so the first page is the whole answer. At
  `Limit: 1` it used to return a key that resumed to the same item, for ever.
  An `ExclusiveStartKey` on such a Query is now refused with `The provided
  exclusive start key is invalid`, as DynamoDB refuses it, whether it names
  the item, a partition with no item or another partition. A malformed key
  keeps its own message. Indexes of such a table page as before.
- Two opens of one database file at the same moment, from two threads or two
  processes, no longer fail with `database is locked` when the file is new or
  not yet in WAL mode. The open that loses the race to switch the file to WAL
  now waits for the other, for no longer than the usual open timeout.
  Encrypted databases get the same fix
  ([#306](https://github.com/nubo-db/dynoxide/issues/306)).
- **TransactGetItems no longer refuses an empty or unused name in a `Get`
  with no `ProjectionExpression`.** It goes on to the table lookup as
  DynamoDB does, so a request Dynoxide used to refuse now reads the item.
  More than 100 Gets in TransactGetItems are now refused without listing
  them, as DynamoDB now does, unless the request holds a null name, when the
  listing shows that name as `null`
  ([#317](https://github.com/nubo-db/dynoxide/issues/317)).
- A JSON `null` where an attribute value belongs is refused in DynamoDB's
  words, `The supplied Item contains a null AttributeValue`, where before it
  was taken for an empty value. A null member of an item, a key or an `M` is
  named (`: pk is null`); one in an `L`, a PartiQL parameter or an
  `AttributeValueList` is not. `ExpressionAttributeValues` and
  `ExclusiveStartKey` wrap it as they wrap their other faults, and a null
  given for a whole `Expected`, `AttributeUpdates`, `KeyConditions`,
  `QueryFilter` or `ScanFilter` entry gets the message DynamoDB has for each.
  In BatchExecuteStatement it fails only its own statement
  ([#317](https://github.com/nubo-db/dynoxide/issues/317)).
- A null, including one given as a type member such as `{"S": null}`, puts
  the request on the older validation layer, so a bad number beside one in
  an item comes back without the `1 validation error detected:` envelope,
  and one in the expression values is named by its key. A null in a starting
  key puts a Query's or Scan's `Limit` error, and its other numbers, in that
  layer's words. Without a null, a bad number in a transaction's expression
  values is no longer named by key, as DynamoDB now answers
  ([#317](https://github.com/nubo-db/dynoxide/issues/317)).
- The faults in an item or key are now met in the order DynamoDB walks them
  (its Java `HashMap` order, with a value of the wrong JSON type ahead of the
  rest), as are those in PutItem's expression values and in any request's
  expression values once a null is present. An item or key is checked before
  `ExpressionAttributeValues` and `AttributeUpdates`, and a starting key
  before Query's. In a TransactWriteItems action the item or key comes first
  too, unless the request holds a null, when the values do; a member of the
  wrong JSON type anywhere in the action comes ahead of both. Nulls inside an
  `M` are met in the order they were written when their names share a bucket
  of that map, an array given for a value is refused with no message even
  beside the same name written twice, and the MCP write tools refuse a
  malformed `expression_attribute_values` before a fault in the item or key
  ([#317](https://github.com/nubo-db/dynoxide/issues/317)).
- A `null` name in `ExpressionAttributeNames` is now read as an empty name,
  puts the request on the older layer and is checked with the expressions. A
  transaction action with no expression doesn't check names that hold one
  ([#317](https://github.com/nubo-db/dynoxide/issues/317)).
- A `null` member of an `SS`, `NS` or `BS` puts the request on the older
  layer, as a null value does, and is refused in DynamoDB's words, in its
  place among the set's members, where it used to be a
  `SerializationException`
  ([#317](https://github.com/nubo-db/dynoxide/issues/317)).
- A name written twice in an item, a key, `ExpressionAttributeValues` or
  `AttributeUpdates` is refused with `Duplicate key found in payload`
  ([#317](https://github.com/nubo-db/dynoxide/issues/317)).
- A name written twice inside an `M` keeps its last copy, as before, but is
  now refused with `Duplicate key found in payload` when either copy is a
  null, an empty value or has more than one type member. A copy that is
  malformed as JSON, such as an array, is refused for that fault
  ([#317](https://github.com/nubo-db/dynoxide/issues/317)).
- GetItem and BatchGetItem now report `ProjectionExpression` beside
  `AttributesToGet` ahead of an empty name in `ExpressionAttributeNames`
  ([#317](https://github.com/nubo-db/dynoxide/issues/317)).
- An `AttributeUpdates` entry with no value and an action other than
  `DELETE` is now refused inside the `1 validation error detected:` envelope
  ([#317](https://github.com/nubo-db/dynoxide/issues/317)).
- The MCP tools give the same answers as the HTTP API for these requests,
  and refuse expression values that aren't a map as the HTTP API does, where
  `delete_item` used to ignore them
  ([#317](https://github.com/nubo-db/dynoxide/issues/317)).
- A table or index name's length is counted the way DynamoDB counts it, and
  never in UTF-8 bytes. `TableName` on CreateTable, DescribeTable,
  DeleteTable, UpdateTable, UpdateTimeToLive and DescribeTimeToLive counts
  UTF-16 units, so `😀😀` is long enough there. An index name on CreateTable
  and UpdateTable, ListTables' `ExclusiveStartTableName`, a table name inside
  a transaction and a Query or Scan `IndexName` count characters, so `😀😀` is
  too short. A name like this always breaks the name pattern as well, so it
  is still refused; what changes is which faults the refusal lists, and in
  what order. Some answers change for an ASCII name too. DescribeTable,
  DeleteTable, UpdateTable and DescribeTimeToLive refuse a name under 3 or
  over 255 in the validation envelope (`Value 'ab' at 'tableName' failed to
  satisfy constraint: Member must have length greater than or equal to 3`)
  where they gave a bare sentence; an empty name still gets the sentence.
  UpdateTimeToLive refuses a name under 3, where it looked the table up. An
  UpdateTable `Create` or `Delete` index name, and a Query or Scan
  `IndexName`, are checked before the table is looked up, so a bad one is no
  longer answered with `ResourceNotFoundException`. CreateTable, UpdateTable
  and ListTables list the length fault before the pattern fault, and a
  transaction lists the pattern fault first, as eu-west-2 does
  ([#290](https://github.com/nubo-db/dynoxide/issues/290)).

- A JSON array where DynamoDB doesn't expect one is refused as DynamoDB
  refuses it. A request body that is an array is a `SerializationException`
  with no message on every operation, where Dynoxide used to read it by
  position and run it: `["Tab", {"pk": {"S": "a"}}]` sent to PutItem wrote
  the item. A body that is a string, number or boolean is refused as
  `Unexpected value type in payload`, and `null` as `Request payload does not
  contain the input model`. An array given for a string, number, boolean,
  map or structure inside a request is a `SerializationException` with no
  message, where Dynoxide printed `Unrecognized collection type ...`, which
  DynamoDB no longer says. The forms DynamoDB does read by position are read:
  a BatchGetItem or BatchWriteItem body of `[RequestItems]` or
  `[RequestItems, ReturnConsumedCapacity]`, a BatchWriteItem body of
  `[RequestItems, ReturnConsumedCapacity, ReturnItemCollectionMetrics]`, a
  BatchWriteItem `PutRequest` given as `[Item]` and `DeleteRequest` as
  `[Key]`, and on Query and Scan a condition given as
  `[AttributeValueList, ComparisonOperator]`. DynamoDB's regions differed on
  BatchWriteItem's forms when captured, and Dynoxide reads them as eu-west-2
  does. One of these forms holding a value nested too deep for DynamoDB's
  parser is refused with no message, where the object form gets the nesting
  error.

- An attribute value given as an array is a `SerializationException` with no
  message wherever it appears. In a transaction, a batch of PartiQL
  statements, a legacy `Expected` or `AttributeUpdates` value and a
  BatchGetItem key, Dynoxide answered `Supplied AttributeValue is empty` or
  `Unexpected value type in payload`.

- BatchWriteItem with an empty `RequestItems` is refused as BatchGetItem
  refuses it, `1 validation error detected: Value at 'RequestItems' failed to
  satisfy constraint: Member must have length greater than or equal to 1`.
  It used to say `The requestItems parameter is required for BatchWriteItem`.
  DynamoDB's regions differed on this when captured, and Dynoxide follows
  eu-west-2.

- BatchGetItem and BatchWriteItem refuse a missing or null part of
  `RequestItems` in DynamoDB's words, where Dynoxide answered with its JSON
  decoder's own text, such as ``missing field `Keys` at line 1 column 50``.
  A table with no `Keys`, a `PutRequest` with no `Item` and a
  `DeleteRequest` with no `Key` are each `Value null at
  'requestItems.<table>.member.keys' failed to satisfy constraint: Member
  must not be null` (or `...member.1.member.putRequest.item`), listed with
  the request's other member faults. A missing or null `RequestItems` is
  `The requestItems parameter is required for BatchGetItem` (or
  `BatchWriteItem`), and a null table entry or a null key or write request
  has its own message too. A key given as a string or number, and a table's
  write requests given as a string, number or map, are a
  `SerializationException` as DynamoDB words it, where Dynoxide printed a
  Java class-cast message. A write request holding both a `PutRequest` and
  a `DeleteRequest` is refused as one holding neither is; it used to run.
  BatchWriteItem's length and table-name faults now follow eu-west-2's
  wording. A table's request list that is empty or holds more than 25 is
  `Value at 'RequestItems.<table>.member' failed to satisfy constraint:
  Member must have length greater than or equal to 1` (or `less than or
  equal to 25`), one fault for each such table, with no echo of the request
  and ahead of a bad `ReturnConsumedCapacity` or
  `ReturnItemCollectionMetrics`, which are no longer listed beside it. More
  than 25 requests across tables that each hold 25 or fewer is `Too many
  items requested for the BatchWriteItem call`. A table name that breaks its
  constraints echoes the request as JSON and is listed ahead of those enum
  faults, where it used to follow them. us-east-1 still gave the older
  answers when captured.

- BatchGetItem and BatchWriteItem refuse a table written twice in
  `RequestItems` with a `SerializationException`, `Duplicate key found in
  payload`, once the whole map is read, as DynamoDB does. A member of the
  wrong JSON type written ahead of `RequestItems` is reported instead, and
  so is a value of the wrong JSON type in a table's entry, either copy
  included. A value that breaks a constraint, such as one with two data
  types, loses to the repeat wherever it is written. Dynoxide used the last
  copy. Dynoxide still differs from DynamoDB where a value that breaks a
  constraint is written ahead of a value of the wrong JSON type in the same
  entry: DynamoDB reports the type fault, and Dynoxide reports the repeat,
  or with no repeat the constraint fault
  ([#302](https://github.com/nubo-db/dynoxide/issues/302)). Tables with
  empty `Keys` are listed one fault per table, ten at most, as
  BatchWriteItem's empty or overlong lists are; BatchGetItem used to report
  only one of them.

- BatchGetItem and BatchWriteItem no longer check the JSON type of a member
  they don't have, such as `TableName`, as DynamoDB doesn't; a request
  carrying one of the wrong JSON type was refused with a
  `SerializationException`. A member of the wrong JSON type written ahead of
  `RequestItems` is now reported ahead of one in the map.

- A `ConditionalOperator` other than `AND` or `OR` is refused in the words
  DynamoDB uses now, `Value 'XOR' at 'conditionalOperator' failed to satisfy
  constraint: Member must satisfy enum value set: [AND, OR]`. DynamoDB has
  changed this message since October, when it named neither the value nor
  the member and listed `[ALL, OR]`, and the Parity Suite's Query ordering
  test caught the difference. Lower case and the empty string are refused the
  same way on Query, Scan, PutItem, UpdateItem and DeleteItem. With no table
  name, a Query now lists the operator beside the missing name, as Scan
  already did, and so does a PutItem; a DeleteItem with no key lists it ahead
  of the key, as UpdateItem does. `KeyConditions` now conflicts only with
  `KeyConditionExpression`, so a Query that pairs it with a `FilterExpression`
  or a `ProjectionExpression` runs, where it used to be refused, and the
  mixing message no longer names it beside a `FilterExpression`. The
  placeholders Dynoxide names the key conditions through internally never
  take the place of the caller's own, so a caller's `:kc_v0` or `#kc_0` means
  what the caller defined. Query, Scan, GetItem and BatchGetItem now check
  their expressions through before the table is looked up, as DynamoDB does:
  syntax, a name or value nobody defined, overlapping projection paths, and
  then a name or value no expression uses. A filter value nobody defined used
  to go unnoticed when no item was read. A key condition value nobody defined
  is named as the key condition's, and a projection syntax error, such as
  `#a,,` or `a[-1]`, names the offending token and where it sits, in
  DynamoDB's usual form. A BatchGetItem reports a fault in a table's
  projection ahead of a repeated key. `ExpressionAttributeValues` on a Query or Scan
  with only a `ProjectionExpression` is now refused, and on Query and Scan the
  refusal no longer ends with `: FilterExpression is null`
  ([#319](https://github.com/nubo-db/dynoxide/issues/319)).
- A `B` value, or a `BS` member, is read the way DynamoDB reads base64.
  The refusals now carry DynamoDB's `SerializationException` messages
  (`Buffer is too short for base64 encoding` for one character, `Base64
  encoded length is expected a multiple of 4 bytes but found: 2` for `!!`,
  `Invalid last non-pad Base64 character dectected` for `ab==`, or no
  message at all) and come ahead of the request's validation, where before
  they gave the base64 crate's error with a line and column. Values DynamoDB
  accepts that Dynoxide used to refuse are now accepted as the same bytes:
  unpadded and part-padded values such as `QQ`, `QQ=` and `QUI`, and the
  final-group forms such as `-Q==`, which DynamoDB stores as `0xfd`. The
  crate's own `AttributeValue` deserialiser reads them the same way
  ([#316](https://github.com/nubo-db/dynoxide/issues/316)).
- **Opening a database checks what it reads before it changes anything.** A
  schema version that isn't a whole number, or is too large to be one, is
  refused rather than read as no version, which ran every migration on the
  file. A newer build writing the file while it opens is now caught under each
  write lock the open takes, before any migration step runs. A schema change
  the open needs that fails, on a full disk for example, now fails the open
  instead of being ignored, and each migration step records its version in the
  same transaction as its changes, so the recorded version can't go backwards
  when two processes open one file. A file refused when it is first read
  keeps its `-wal` as it was, rather than having it written into the main
  file as the refused connection closes. Files left with a table listed whose
  data or index table is missing still open. A write whose transaction SQLite
  had already ended now says it was not committed, and what SQLite kept,
  rather than giving SQLite's bare commit error
  ([#235](https://github.com/nubo-db/dynoxide/issues/235)).
- ExecuteStatement and ExecuteTransaction report a request's member errors
  (`Limit`, `ReturnConsumedCapacity`, a statement's mode or text, the token,
  an empty `Parameters`) ahead of a parameter they refuse, as DynamoDB does.
  `Limit: 0` beside `{"N":"abc"}` used to come back as the number error, and
  so did any other parameter refused for its value: an empty one, one with
  two types, a `NULL` that isn't true. A parameter of the wrong JSON type,
  such as `{"N":1}` or a bare string, still fails the request first, now even
  when an earlier parameter was refused for its value. A bare string now
  answers `Unexpected value type in payload`
  ([#308](https://github.com/nubo-db/dynoxide/issues/308)).
- A number written in a way JSON doesn't allow, such as `1.5.5`, `1e`, `01`
  or `-`, is read as DynamoDB reads it, rather than failing the whole request
  with a bare `SerializationException`. Where DynamoDB doesn't read the member
  it is accepted. Where the member holds another type it gets the answer a
  well-formed number gets: `DECIMAL_VALUE cannot be converted to String` for
  one with a point or an exponent and `NUMBER_VALUE` for one without, `Unexpected
  field type` in a list or map member, `Unexpected value type in payload` as an
  attribute value or PartiQL parameter. In `Limit`, Scan's `Segment` and
  `TotalSegments` and the throughput units, DynamoDB's looser rule applies:
  `-`, `00` and `-.5` read as 0, `01` as 1 and `1.e5` as 100000, while a token
  it can't read, such as `1.5.5`, `1e` or `--1`, is refused with `Bad number
  format`. `1e400.5` no longer leaks the parser's own message. ListTables
  `Limit` and the throughput units also read a well-formed fraction or a number
  past the range as Query's `Limit` does, so `0.5` gets the at-least-1 error
  instead of serde's `floating point` text, and ListTables `Limit: 1e400` the
  at-most-100 error. Streams `Limit`, SearchVectors `TopK` and a vector index's
  `Dimensions` still refuse such a token with a bare `SerializationException`,
  since DynamoDB's reading there hasn't been captured
  ([#309](https://github.com/nubo-db/dynoxide/issues/309)).
- An attribute value with a member of the wrong JSON type is refused with
  DynamoDB's `SerializationException` message, which names what was found and
  what was expected. A number where `S` or `N` belongs gives `NUMBER_VALUE
  cannot be converted to String`, or `DECIMAL_VALUE` for one written with a
  point or an exponent, `1e400` included. A non-string in `B` or `BS` gives
  `only base-64-encoded strings are convertible to bytes`, a scalar where `SS`,
  `NS`, `BS`, `L` or `M` belongs gives `Unexpected field type`, and a scalar
  inside `L` or `M` gives `Unexpected value type in payload`. This holds in
  items, keys, expression values, PartiQL parameters, legacy conditions and a
  Query or Scan `ExclusiveStartKey`, at any depth in an `L` or `M`, and ahead
  of the "more than one datatypes" check. A `BOOL` or `NULL` given a decimal
  past a double's range, such as `1e400`, gives `DECIMAL_VALUE cannot be
  converted to Boolean`. Most of these used to say `TRUE_VALUE`, give no message, leak an
  internal message, or come back as a `ValidationException`. Captured against
  eu-west-2 and us-east-1 on 6 and 8 November 2026
  ([#294](https://github.com/nubo-db/dynoxide/issues/294)).
- A PartiQL statement whose parameters hold both a value nested past 32 levels
  and a number DynamoDB can't read, such as `abc` or `1e126`, is refused for
  whichever DynamoDB meets first. It walks a list in written order and a map's
  members in the order a Java `HashMap` holding them iterates, which is
  usually not the order they were written in. Dynoxide used to give the number
  error whenever the value was shallow enough to parse, and past that lost a
  bad number written inside or after the deep value. This holds on
  ExecuteStatement and per statement on BatchExecuteStatement.
  ExecuteTransaction reads every statement's parameters as one list, so a deep
  value in the first statement now comes ahead of a bad number in the second.
  It holds over HTTP and in the wasm engine. Captured against eu-west-2 and
  us-east-1 on 9 October 2026, and the map order against eu-west-2 on
  9 November 2026 ([#261](https://github.com/nubo-db/dynoxide/issues/261)).
- A PartiQL UPDATE that sets or removes a path into a key attribute, such as
  `SET pk.x = 1` or `REMOVE sk[0]`, is refused as an update of that key:
  `Cannot update attribute pk. This attribute is part of the key`. It used to
  say the document path was invalid, or fail its condition when the item was
  missing. With both keys named, the sort key is the one reported, whichever
  comes first. `SET m.pk = 2` still runs. Captured against eu-west-2 and
  us-east-1 on 11 November 2026 ([#230](https://github.com/nubo-db/dynoxide/issues/230)).
- ExecuteStatement and a BatchExecuteStatement member read a `ConsistentRead`
  written as a string, such as `"true"` or `"no"`, as GetItem does, where they
  used to refuse it with a `SerializationException`. A list there is refused
  with no message, as DynamoDB refuses it. Captured against eu-west-2 and
  us-east-1 on 11 November 2026 ([#230](https://github.com/nubo-db/dynoxide/issues/230)).
- The refusal of an ORDER BY term that isn't a key prints a quoted name
  without its quotes, so `ORDER BY "a.b"` names `a.b`. Captured against
  eu-west-2 and us-east-1 on 11 November 2026 ([#230](https://github.com/nubo-db/dynoxide/issues/230)).
- In a PartiQL WHERE clause, a call to `attribute_exists`,
  `attribute_not_exists` or `attribute_type` can be a BETWEEN bound or
  subject, the operand of `size` or `attribute_type`, or the argument of
  `attribute_exists`, and it answers as a boolean written there would.
  `attribute_type(attribute_exists(n), 'BOOL')` is true, and `n BETWEEN
  attribute_exists(n) AND 5` is refused for its boolean bound. These used to
  fail to parse. `size` now refuses a number, a boolean or a null operand, as
  a literal, a parameter, a call or another `size`, where it used to match
  nothing. Captured against eu-west-2 and us-east-1 on 11 November 2026
  ([#230](https://github.com/nubo-db/dynoxide/issues/230)).
- A PartiQL WHERE clause is checked in one pass, in the order it's written,
  and the first fault met is the one reported. Inside a condition each
  operand comes before its operator, and an operand's own operands before it,
  so `size(true) < attribute_exists(n)` is refused for size's boolean and
  `attribute_exists(size(s, s))` for size's operand count. A wrong operand
  count, a type a call or operator can't take, an operand that isn't
  distinct, an IN with more than 100 operands and a parameter of the wrong
  type all count as faults in the same pass. Before, some of these were
  reported ahead of others wherever they were written. A `size` given two
  operands and standing on its own, as in `WHERE size(s, s) AND n = 1`, is
  refused for its count, where it used to be called a malformed statement.
- That pass is the statement's own validation. A write naming an index is
  refused first, then a read of an index keyed on more than one attribute
  outside a transaction, then the parameter count, then the pass, and only
  after that are the table, the key, ORDER BY and RETURNING looked at. A
  refused `set_add` or `set_delete` comes after the pass. In
  BatchExecuteStatement a fault is that member's own error, and the other
  members run; the member is no longer counted for the duplicate, mixed read
  and write, or missing key checks. In ExecuteTransaction it is
  `Validation failed in TransactStatements[i]`, ahead of the same-item check
  and never a cancellation reason. A `COUNT(*)` read of a multi-attribute
  index in a batch is refused for the index, as ExecuteStatement refuses it.
- Arithmetic that starts the left side of a condition is refused for its
  first `+` or `-` ahead of anything wrong with its operands, on a size, a
  value or a path, and inside brackets: `size(true) + 1 > size(s)`,
  `1 + size(s) > 0`, `(size(s) + 1) > 0` and `n + 1 > 0` all name the `+`.
  All but the first used to be called malformed statements. Arithmetic on
  the right of a comparison, in a BETWEEN bound or in an IN list is still
  called malformed. IS on any `size` is refused for the IS, even one given
  two operands.
- A PartiQL UPDATE, DELETE or INSERT sent with a `NextToken` runs as it
  would without one, where it used to be refused. An empty `NextToken` is
  refused as a member error on any statement. This and the three entries
  above were captured against eu-west-2 on 11 November 2026, in rounds five
  to thirteen of the capture; rounds one to four went to us-east-1 as well,
  and the regions agreed ([#230](https://github.com/nubo-db/dynoxide/issues/230)).
- The MCP tools read `consistent_read` (`get_item`, and `ConsistentRead`
  inside `batch_get_item`'s `request_items`) and `scan_index_forward`
  (`query`) as the HTTP API does: the strings DynamoDB reads as booleans,
  such as `"true"`, `"yes"`, `"0"` and `"N"`, work, and anything else is
  refused with the HTTP API's `SerializationException`. A string used to be
  refused as a malformed argument on `get_item` and `query`, and inside
  `batch_get_item` it was dropped without a word, so `"true"` read eventually
  consistent. The listed schema still says boolean. One difference remains:
  a flag given as `-0`, or as an integer past 64 bits, is refused as a
  `DECIMAL_VALUE` where the HTTP API says `NUMBER_VALUE`, because MCP
  arguments arrive already parsed
  ([#237](https://github.com/nubo-db/dynoxide/issues/237)).
- The MCP tools read values on the validation layer the HTTP API would use
  for the same request. Arguments holding a `BOOL` or `NULL` written as a
  string, or a value with two members, move the call to the older layer,
  where `put_item`, `update_item` and `delete_item` report a refused value
  bare rather than inside `1 validation error detected: `, and `update_item`
  names the key in `expression_attribute_values`. The batch, transaction and
  PartiQL tools now read on their operation's older layer too, so
  `batch_write_item` calls `1e2147483647` an underflow, as BatchWriteItem
  does ([#237](https://github.com/nubo-db/dynoxide/issues/237)).
- The MCP `scan` tool takes a negative `segment` or `total_segments` and
  answers with Scan's member check, such as `Value at 'Segment' failed to
  satisfy constraint: Member must have value greater than or equal to 0`. It
  used to refuse it as a malformed argument. An integer past what 32 bits
  hold reads as the nearest 32-bit integer, as it does over HTTP, and so does
  `limit`; either moves a segment refusal to the older wording, which echoes
  the value. A fraction, an integer past 64 bits or a string now gets Scan's
  own answer too, where it used to be refused as a malformed argument
  ([#237](https://github.com/nubo-db/dynoxide/issues/237)).
- The MCP `execute_partiql` tool reports a member error (`limit` 0, a bad
  `return_consumed_capacity` or `return_values_on_condition_check_failure`,
  an empty statement) ahead of a parameter refused for its value, and
  `parameters` that isn't a list as a `SerializationException` rather than a
  protocol error, as ExecuteStatement does over HTTP. `consistent_read` goes
  to ExecuteStatement as given, so a string gets ExecuteStatement's answer:
  one DynamoDB reads as a boolean runs, and any other is refused
  ([#237](https://github.com/nubo-db/dynoxide/issues/237)).
- An empty `ClientRequestToken` is refused on TransactWriteItems and
  ExecuteTransaction. Before, it was accepted and the request went on to look
  up its tables. TransactWriteItems now checks its members in the order
  DynamoDB does. A required member left out (`TransactItems`, or an action's
  `TableName`, `Item`, `Key`, `UpdateExpression` or a ConditionCheck's
  `ConditionExpression`) is reported first as `Value null at '...'`, with a
  bad `ReturnValuesOnConditionCheckFailure` on the same action, a bad token
  and the request's enums listed beside it, where it used to be a serde
  `missing field` error. Then the token's length and the length of
  `TransactItems` are reported on their own, in DynamoDB's older wording with
  no value or list echoed (`Value at 'ClientRequestToken' ...`). An item with
  no action comes next, as `Value '' at 'transactItems'`, or else every table
  name refused, either listed with a bad `ReturnConsumedCapacity` or
  `ReturnItemCollectionMetrics`. Then an item naming more than one action,
  then the first number refused in an item, key or expression value, then
  the first action's bad `ReturnValuesOnConditionCheckFailure` rather than
  every one. An item given as null is refused with `TransactItems can't be
  null` unless a member left out, the token, an enum or another item's bad
  `ReturnValuesOnConditionCheckFailure` is reported first. An item given as a
  string, a number or a list with anything in it, or an action given as a
  list, gets a `SerializationException`; before, an item given as a list was
  read by position and could run as a Put. TransactWriteItems reads its
  numbers and sets as DynamoDB now does in every region: a refused expression
  value is no longer wrapped in `ExpressionAttributeValues contains invalid
  value: ... for key`, `1e2147483647` is an overflow, as on PutItem, and a
  repeated string set member is listed quoted and sorted. The MCP `transact_write_items`
  tool reads its arguments the same way. ExecuteTransaction lists the empty
  token first, and a missing `TransactStatements` is
  `Value null at 'transactStatements'`
  ([#318](https://github.com/nubo-db/dynoxide/issues/318)).
- An MCP tool error for a failed condition asked for `ALL_OLD` writes the
  item's number sets in the order the HTTP API uses for that operation:
  numeric for `put_item`, `update_item` and `delete_item`, and DynamoDB's
  hash order for `execute_partiql`, which used to give them numerically
  ([#237](https://github.com/nubo-db/dynoxide/issues/237)).
- A cancelled transaction from `transact_write_items` or
  `execute_transaction_partiql` now carries `cancellation_reasons` in the
  tool error, one entry per action or statement as the HTTP API's
  `CancellationReasons` gives them, `{"Code": "None"}` entries included, with
  the `ALL_OLD` item where one was asked for. Before, the reasons were only
  in the message
  ([#237](https://github.com/nubo-db/dynoxide/issues/237)).
- `query` and `scan` decode their whole request as Query and Scan do over
  HTTP, so `limit` takes a negative, fractional or string value and answers
  with the operation's own check, and member errors (`limit`, `select`,
  `return_consumed_capacity`, `segment`) come in the operation's order and
  wording. `limit` on `execute_partiql`, `list_streams`, `describe_stream`
  and `get_records`, and `top_k` on `search_vectors`, are read the same way.
  `search_vectors` also reports a bad `return_consumed_capacity` bare, as
  SearchVectors does, and reads its expression values as SearchVectors does
  ([#237](https://github.com/nubo-db/dynoxide/issues/237)).
- `get_item`, `put_item`, `update_item` and `delete_item` check their members
  as their operations do: a refused key, item or expression value comes ahead
  of a bad `return_consumed_capacity`, `return_values` and the capacity mode
  are listed together where the operation lists them, and `update_item`
  reports a bad mode bare. `return_values_on_condition_check_failure` outside
  `ALL_OLD` and `NONE` is now refused on the three write tools, where it was
  ignored. `delete_item` reads `expression_attribute_values` after the member
  checks and names a refused value by its key, as DeleteItem does, and
  `batch_write_item` reports a bad capacity mode after a refused value
  ([#237](https://github.com/nubo-db/dynoxide/issues/237)).
- `batch_get_item` and `batch_write_item` decode `request_items` as
  BatchGetItem and BatchWriteItem do, after the snake_case spellings they
  accept (`keys`, `projection_expression`, `expression_attribute_names`,
  `consistent_read`, `put_request`, `item`, `delete_request`, `key`) are
  given their wire names; where an entry gives both spellings, the wire one
  is read. A malformed entry now gets the HTTP API's answer rather than an
  `InvalidRequestItems` error of the tools' own. `batch_get_item` now applies
  an entry's `AttributesToGet` and returns only those attributes, as
  BatchGetItem does; it used to ignore it and return the whole item. A
  non-string `ProjectionExpression`, malformed `ExpressionAttributeNames` or
  a bad `AttributesToGet`, which the tool also ignored, are now refused
  ([#237](https://github.com/nubo-db/dynoxide/issues/237)).
- PartiQL reads `begins_with` and `contains` as calls, as it already read
  `attribute_exists` and `attribute_type`. Either operand can be a literal, a
  parameter, a path or another call, so `begins_with('abc', 'a')`,
  `begins_with(?, ?)` and `contains([1, 2], 1)` match where they used to
  match nothing or fail to parse. The call is a boolean wherever an operand
  can stand, IS refuses it as its left side, and a wrong number of operands,
  the same path twice, `MISSING`, or a fixed operand of `begins_with` that
  isn't a string or a binary is refused as DynamoDB refuses it. `contains`
  now finds a binary inside a binary and a member of a binary set.
- Arithmetic in a PartiQL WHERE clause is refused naming its operator (`+`,
  `-`, `*` or `/`) on either side of a comparison, in a BETWEEN bound and in
  an IN list, where it used to be a malformed statement; `n IN [6 - 1]` is no
  longer read as two members. A bracketed value, `n = (5)`, is the value.
- A PartiQL SET sum takes paths, numbers and parameters in any mix, chained
  and bracketed, so `SET z = 1 + n` and `SET z = (1 + 1)` run.
  `if_not_exists(path, value)` and `list_append` are terms, so
  `SET n = if_not_exists(n, 0) + 1` runs. A type fault names the operator
  written beside it, and a sum is held to the operator limit. A function such
  as `size` is refused as not allowed in an update expression, one DynamoDB
  doesn't know (`abs(n)`) as unrecognised, `*` and `/` as unsupported
  operators, and `-n` for its operand count. An operand of `if_not_exists` or
  `list_append` is read the same way, so `if_not_exists(q, n + 1)` runs and
  `if_not_exists(q, size(s))` is refused naming `size`. `if_not_exists`
  resolves and checks its value even when the attribute is there, so
  `if_not_exists(n, nope)` is refused when the item has no `nope`. A literal
  of the wrong type in a sum or a `list_append` operand is refused ahead of an
  attribute the item lacks, even when the attribute is read by an earlier SET.
  A sum needing more than 38 significant digits is refused as a number
  overflow once every attribute has been read, and each running total of a
  sum is checked in the order written.
- A parallel scan of a table last written before Dynoxide 0.9.5 returned
  fewer items than the table held. Items written by those builds were stored
  without the hash prefix that places an item in a segment, so they fell in
  no segment at all, and a scan over every segment missed them. A plain Scan
  was not affected. Opening the database now gives each such item the prefix
  a fresh write of its key would get, and changes nothing else, so it comes
  back in the same segment and the same place as a fresh write. That open
  moves the file to schema version 12, and the upgrade is one way: Dynoxide
  1.3.0 to 1.6.0 read up to version 11 and will refuse the file afterwards.
  Looking for such items reads each table once, in the order it is stored.
  Recording version 12 is a write, so the first open by this release writes
  to the file. A database kept read-only that has items to fill is refused
  until it has been opened writable once; one with nothing to fill still
  opens read-only, and is left at version 11. Before that writable open,
  make the `-wal` and `-shm` files beside the database writable as well as
  the database itself: a read-only open creates them when they are missing,
  and gives them the database file's permissions when it creates them or
  finds them empty
  ([#296](https://github.com/nubo-db/dynoxide/issues/296)).

## [1.6.0] - 2026-11-07

The crate moves to `dynoxide-rs` 3.3.0, which adds public items and removes
none. Everything else a user installs carries 1.6.0. The release brings PartiQL
reads, request validation and number handling closer to DynamoDB, so some
requests answer differently: see Behaviour changes and
`docs/compatibility-summary.md`.

### Security

- **`zstd` moves to 0.13.4, `zstd-safe` to 7.4.0 and `zstd-sys` to 2.1.2** for
  RUSTSEC-2026-0391, RUSTSEC-2026-0398, RUSTSEC-2026-0403 and
  RUSTSEC-2026-0410. They cover context reuse across streams, seekable and
  legacy-frame decompression, and the wasm32 allocator shim. Dynoxide only
  compresses import output with a fresh `zstd::Encoder` on native targets, so
  none of them reach its code, but zstd is built into the binary with the
  `import` feature, so it ships in this release.

### Behaviour changes

- **Expressions refuse attribute names starting with `_` unless they use an
  `ExpressionAttributeNames` alias**, as DynamoDB does, in key condition,
  filter, projection, condition and update expressions alike. This includes
  an import rule's `match` expression, so a rule matching such an attribute
  now needs an alias in its `names`. A rule's `path` is unaffected
  ([#274](https://github.com/nubo-db/dynoxide/issues/274)).
- **PartiQL reads one partition where DynamoDB does.** A `SELECT` whose OR
  branches all name the same partition key, or whose sort key is matched with
  `IN`, now reads and charges only those keys, and `Limit` counts only their
  rows. These used to scan the table or read the whole partition, so their
  charges and page counts change. The entries under Fixed give the detail.

### Fixed

- An `UpdateItem` that creates its item returns no `Attributes` for
  `ReturnValues: ALL_OLD`, whether it uses `SET`, `REMOVE` or no update
  expression. It used to return the key attributes as the old image.
  Captured against eu-west-2 and us-east-1 on 5 November 2026
  ([#278](https://github.com/nubo-db/dynoxide/issues/278),
  [#292](https://github.com/nubo-db/dynoxide/pull/292), thanks
  [@alfaproject](https://github.com/alfaproject)).
- A PartiQL `SELECT` on one partition refuses a `NOT` written over a key
  attribute inside an OR whose other branch names no key attribute, such as
  `pk = 'k' AND (NOT sk = 's0' OR x = 0)`, with DynamoDB's `Filter Expression
  can only contain non-primary key attributes` error. Every written `NOT`
  counts, two as much as one, and so do `NOT IN`, `NOT BETWEEN`, `IS NOT
  MISSING` and `IS NOT <type>`. A `NOT` wrapping such an OR is refused too, as
  is one over an AND such as `NOT (sk = 's0' AND x = 0)`. A partition key of
  the wrong type is reported first. On an index the check uses the index's
  keys. These used to run, or fail as too complex or as overlapping key
  conditions. Captured against eu-west-2 and us-east-1 on 5 and 6 November
  2026 ([#282](https://github.com/nubo-db/dynoxide/issues/282)).
- A PartiQL `SELECT` runs `attribute_exists`, `attribute_not_exists` or `IS
  MISSING` on a key beside a branch naming no key attribute, such as
  `pk = 'k' AND (attribute_not_exists(sk) OR x = 1)`, as a filter over the
  partition, on tables and on both kinds of index. It used to be refused for
  overlapping key conditions. Captured against eu-west-2 and us-east-1 on
  6 November 2026.
- PartiQL `SELECT` reads one partition when every OR branch names the same
  partition key. It used to scan the table, charging for unrelated rows and
  counting them towards `Limit`. Separate parameters holding the same key,
  including equivalent numeric spellings, use the same partition read.
  Captured against eu-west-2 and us-east-1 on 23 October 2026
  ([#229](https://github.com/nubo-db/dynoxide/issues/229),
  [#269](https://github.com/nubo-db/dynoxide/pull/269), thanks
  [@jay23606](https://github.com/jay23606)).
- A PartiQL OR of sort-key conditions reads only their union within the
  shared partition, on tables and on global and local secondary indexes,
  including beside a filter too wide to expand. A `Limit` read that ends on
  the last of a set of sort keys, or on a range's closed bound, returns no
  `NextToken`, so two keys under `Limit: 1` take two pages rather than
  three, on an index and under `ORDER BY` too.
  Read capacity is charged per OR branch, as DynamoDB charges it, so each
  requested key costs a read whether or not it exists. Captured against
  eu-west-2 and us-east-1 on 3 and 4 November 2026
  ([#271](https://github.com/nubo-db/dynoxide/issues/271)).
- A PartiQL sort-key `IN` with more than one value reads, charges and pages
  like the OR of its keys, on tables and on global and local secondary
  indexes. It used to read the whole partition, so `pk = 'k' AND
  sk IN ['row-1', 'row-3']` cost what the partition did and a `Limit` walk
  kept its token past the last key. Each listed key is charged a read whether
  or not it exists, and a last listed key with no item keeps the token for one
  empty page, as the OR form does. Captured against eu-west-2 and us-east-1 on
  5 November 2026
  ([#289](https://github.com/nubo-db/dynoxide/issues/289)).
- PartiQL accepts `ORDER BY` on the sort key when OR branches share one
  partition. It used to count that partition more than once and demand the
  partition key in `ORDER BY`
  ([#273](https://github.com/nubo-db/dynoxide/issues/273)).
- A PartiQL filter on an attribute an index doesn't project is refused when
  OR branches share the index partition key, including through one
  multi-value `IN`. It used to return no items
  ([#272](https://github.com/nubo-db/dynoxide/issues/272)).
- PartiQL evaluates large OR filters as a tree when expanding their
  combinations would exceed the read planner's budget. A partition key
  equality beside the filter still reads that partition. Nine, sixteen and
  forty pairs of OR conditions now run, with key-type and overlapping-range
  checks preserved when the filter exceeds the expansion budget. A string
  partition key given `1` and `1.0` is refused for its type, where it used to
  read nothing
  ([#225](https://github.com/nubo-db/dynoxide/issues/225)).
- Request-member errors follow DynamoDB's wording and order for deep
  `DeleteItem`, `PutItem` and `UpdateItem` requests. An `UpdateItem` without
  a key joins an empty table name or invalid `ConditionalOperator` with the
  missing-key error, and Query reports a misused `ConditionalOperator` before
  an invalid `Select`. A deep `PutItem`, `UpdateItem` or `DeleteItem` reports
  every invalid member together, in DynamoDB's order: the enum members, a
  missing `Item` or `Key`, and a missing or empty table name. As in DynamoDB,
  a table name's length and pattern are reported only once those pass
  ([#262](https://github.com/nubo-db/dynoxide/issues/262)).
- ExecuteStatement reads `Limit` as any JSON number, as DynamoDB does. A
  fraction truncates, so `1.5` and `1.0` read as 1, and a value past
  2147483647, such as `1e+20`, one near or past 9223372036854775807, or
  `1e400`, reads every row. These used to be refused with serde's own message
  or fail the read. A `Limit` of `-1` is refused with `Member must have value
  greater than or equal to 1`, echoing the value and listed with the
  request's other member errors, and `-1e400` echoes `-2147483648`. Captured
  against eu-west-2 and us-east-1 on 5 and 6 November 2026
  ([#287](https://github.com/nubo-db/dynoxide/issues/287)).
- Query's `Limit` and Scan's `Limit`, `Segment` and `TotalSegments` read a
  number past the range of a double, such as `1e400` or `-1e400`, as the
  32-bit integer it saturates to, and check it as they check any other
  value. They used to answer with a bare `SerializationException`. A `Limit`
  of `0.0` or `-0.0` is reported as `Value '0' at 'limit'`, as `0.5` is,
  where it used to get the message for a `Limit` of `0`. Captured against
  eu-west-2 and us-east-1 on 6 November 2026.
- A number where a string or boolean member belongs, such as `TableName`,
  `Select` or `ConsistentRead`, is named by how it is written, as DynamoDB
  names it. A whole number gets `NUMBER_VALUE cannot be converted to String`
  (or `Boolean`) at any size, including `-0`, `100000000000000000000` and a
  400-digit number, and one written with a point or an exponent gets
  `DECIMAL_VALUE`, including `1e400`. In a string member, `-0` and whole
  numbers past 64 bits used to get `DECIMAL_VALUE`, and anywhere, a number
  past the range of a double got a bare `SerializationException`. Captured against eu-west-2 and us-east-1 on
  6 November 2026.
- A `PutItem`, `UpdateItem`, `DeleteItem`, `GetItem`, `Query` or `Scan`
  table name is measured in characters, as DynamoDB measures it, so `😀😀` is
  too short and 128 emoji aren't too long. `SearchVectors` shares the check.
  A deep `PutItem`, `UpdateItem` or `DeleteItem` measures it in UTF-16 units,
  as DynamoDB does there.
- `--port 0` reports the port the server bound. The startup line used to
  print the requested address, `Dynoxide listening on http://127.0.0.1:0`, so
  nothing outside the process could tell which port the OS had assigned. The
  line is unchanged for any other port
  ([#277](https://github.com/nubo-db/dynoxide/pull/277), thanks
  [@samchungy](https://github.com/samchungy)).

## [1.5.0] - 2026-10-23

The crate moves to `dynoxide-rs` 3.2.0. Everything else a user installs carries
1.5.0. The release brings read capacity, stream records and SearchVectors
errors in line with DynamoDB, so some requests answer differently: see
Behaviour changes and `docs/compatibility-summary.md`.

### Security

- **`tokio` moves to 1.54.1** for RUSTSEC-2026-0386. `AsyncFd`'s safe
  constructors accepted a file descriptor the caller didn't own, which could
  lead to a use-after-free in the runtime if that descriptor was closed and its
  number reused. Dynoxide doesn't use `AsyncFd`, but tokio is built into the
  binary and the `http-server` and `mcp-server` features, so the fix ships in
  this release.
- **`ctutils` moves to 0.4.5** for RUSTSEC-2026-0385, non-constant-time mask
  generation and `u128` comparisons. It reaches the tree through the AWS SDK,
  a dev-dependency only, and never shipped in a released artefact.

### Behaviour changes

- **The `http-server` and `mcp-server` features no longer turn on `cli`.** A
  library that embeds either server stops compiling clap and
  `tracing-subscriber`, which only the binary uses: 22 fewer crates for
  `native-sqlite,http-server`. The default features, `full` and the
  `encrypted-*` bundles include `cli` already, but a build that names the
  server features explicitly needs `cli` added to get the binary. A crate that
  relied on Dynoxide to turn on `tracing-subscriber`'s `env-filter` feature
  needs to enable it itself.
- **A read of a table with a vector index is charged on the billed size.**
  DynamoDB bills a vector attribute at four bytes per dimension on reads now,
  as it already did on writes, so an item whose numbers took it over a 4 KB
  boundary costs a unit less. This applies to `GetItem`, `BatchGetItem`,
  `TransactGetItems`, `Query`, `Scan` and every PartiQL read of the table. A
  read served from a secondary index and the 400 KB item limit still size the
  vector by its numbers ([#264](https://github.com/nubo-db/dynoxide/issues/264)).
- **`GetItem` and `TransactGetItems` charge the whole item whatever the
  projection returns**, as `BatchGetItem` and DynamoDB already did. A read of
  one attribute of a large item used to cost only what it returned.
- An import with `record_streams` records a `MODIFY` carrying the item it
  replaced when it overwrites a key, whether that item was stored before the
  import or came earlier in it, as a `PutItem` over the key does. It used to
  record an `INSERT` with no old image
  ([#265](https://github.com/nubo-db/dynoxide/issues/265)).
- **A stream record's `SequenceNumber` is 21 digits**, within DynamoDB's 21 to
  40, and records already in a database file are shown in the same 21-digit
  form. Every table's next number is at least the current time in
  microseconds, so an in-memory server doesn't normally reissue the numbers
  an earlier run gave out. Numbers keep their order as strings and as numbers.
- **`GetShardIterator` validates `SequenceNumber` as DynamoDB does**, with a
  `ValidationException`. An `AT_SEQUENCE_NUMBER` or `AFTER_SEQUENCE_NUMBER`
  request refuses a missing number, one outside 21 to 40 characters, and one
  that names no record that could have been issued; it used to read the stream
  from its start. `TRIM_HORIZON` and `LATEST` refuse a `SequenceNumber`, where
  they used to ignore it. The short numbers earlier builds returned fail the
  length check, so a consumer holding one has to restart from
  `TRIM_HORIZON`.
- **Downgrading replays the stream.** A `SequenceNumber` saved under this
  release does not resolve on an earlier release, so a consumer that resumes
  from one after a downgrade reads the stream again from its start. Records
  written under this release also report a different eventID on an earlier
  release, so a consumer that de-duplicates by eventID processes them again.

### Fixed

- **A stream record's `eventID` is globally unique.** It was the record's
  sequence number, so an in-memory server issued `1`, `2`, `3` again after
  every restart, and a consumer that skips eventIDs it has already processed
  silently dropped new events. Each new record gets a random 32-character
  hex id when it is written, stored with it so every read returns the same
  one. Records already in a database file keep the eventIDs they reported
  before ([#258](https://github.com/nubo-db/dynoxide/issues/258)).
- Stream records written by an import with `record_streams` go to the shard
  `DescribeStream` lists and follow the table's `StreamViewType`. A consumer
  following `DescribeStream` never saw them, and a `KEYS_ONLY` table got the
  new image anyway ([#260](https://github.com/nubo-db/dynoxide/issues/260)).
- `SearchVectors` answers an explicit null `IndexName`, `TableName`,
  `SearchVector` or `TopK` with a `SerializationException` quoting the
  deserialiser, as DynamoDB does. A missing `TableName` gets the same
  missing-field `ValidationException` as the other three required members,
  ahead of a too-short `IndexName`
  ([#263](https://github.com/nubo-db/dynoxide/issues/263)).
- `SearchVectors` answers a null, empty or two-type value in `SearchVector` or
  `ExpressionAttributeValues` with a `SerializationException` carrying no
  message, and a null where a member's value belongs with the deserialiser's
  `invalid type: null, expected ...`, as DynamoDB does. Other operations are
  unchanged ([#266](https://github.com/nubo-db/dynoxide/issues/266)).
- `SearchVectors` answers a malformed request as DynamoDB's search endpoint
  does. A wrongly typed member quotes the deserialiser, an unknown type lists
  the ones it accepts, and the search vector, expression values and expression
  names are checked before the table is looked up, in DynamoDB's order. An
  invalid `ReturnConsumedCapacity` is refused on its own, without the
  `1 validation error detected:` envelope, and a `TopK` beyond the 32-bit range
  is a `ValidationException`. Its `SerializationException` bodies use a
  lowercase `message`, as that endpoint writes them. Other operations are
  unchanged ([#267](https://github.com/nubo-db/dynoxide/issues/267)).

## [1.4.0] - 2026-10-21

The crate moves to `dynoxide-rs` 3.1.0 for the new `server::serve_with_shutdown`.
Everything else a user installs carries 1.4.0. Most of the release brings
answers in line with DynamoDB, so some requests answer differently: see
Behaviour changes and `docs/compatibility-summary.md`.

### Security

- **`rustls-webpki` moves to 0.103.16** for RUSTSEC-2026-0382. Earlier
  versions could accept a certificate chain through one of the distrusted
  emSign intermediates, whose private keys are now public. `rustls` moves to
  0.23.46 alongside it for RUSTSEC-2026-0346 to RUSTSEC-2026-0349. Both reach
  the tree through dev-dependencies only and never shipped in a released
  artefact.

### Behaviour changes

- `Database::scan` and `Database::query` check a request built in Rust as the
  HTTP path checks it, so they refuse requests they used to run: a `Limit` of
  0 on either, and on `Database::scan` a `Select` or `ReturnConsumedCapacity`
  outside its enum and a `Segment` above 999999. Scan's member errors now come
  from `Database::scan` rather than from decoding the request, so a
  `ScanRequest` with a `Select` of `BAD` decodes.
- For a request built in Rust, an empty `UpdateExpression` comes back as
  `DynoxideError::EnvelopedValidation` rather than `ValidationException`; the
  message is unchanged.
- `dynoxide mcp` refuses `--max-items 0` as it starts, and its `scan` and
  `query` tools refuse a `limit` of 0, as DynamoDB refuses a `Limit` of 0.

### Added

- **`server::serve_with_shutdown` stops an embedded HTTP server cleanly.** It
  serves on a listener you bind until a future you supply resolves, then stops
  accepting, closes idle keep-alive connections, lets running requests finish
  and returns. Stopping a server you had started yourself used to mean
  aborting its task, which left the connection tasks holding the database, so
  a file-backed database's files stayed open (and could not be deleted on
  Windows). `start` now runs on it too, with its Ctrl-C and SIGTERM handling
  unchanged.
- `dynoxide import` reads JSON Lines files named `.jsonl` and `.jsonl.gz`, in a DynamoDB Export directory (`<dir>/<TableName>/data/`) or a flat directory of those files, alongside the `.json` and `.json.gz` parts it already accepted ([#250](https://github.com/nubo-db/dynoxide/pull/250), thanks [@samchungy](https://github.com/samchungy)).

### Fixed

- **A `SearchVectorsRequest` built in Rust now meets the `IndexName`,
  `SearchVector` and `TopK` checks.** An `IndexName` shorter than three
  characters, an empty `SearchVector` or a `TopK` below 1 used to get past
  `Database::search_vectors` and fail later with whatever came next. They now
  get the same validation message as the same request sent over HTTP, in the
  same order. A `TopK` below 1 now gets the `1 validation error detected:`
  form it has over HTTP rather than the bare out-of-range message; `TopK` above
  100 keeps the bare message.
- **Five request-validation messages now match DynamoDB when more than one
  thing is wrong.** UpdateItem with no `TableName` keeps that error beside a
  bad `ReturnValues`, and, when the key is missing too, beside a bad
  `ReturnConsumedCapacity` or `ReturnItemCollectionMetrics`, in the order
  DynamoDB lists them. Query with
  no `TableName` and a `Limit` of 0 reports both, with a bad `Select` first.
  BatchGetItem reports a malformed table name ahead of the total key count.
  DeleteItem treats a `ReturnValues` of `ALL_NEW` or `UPDATED_NEW` as a request
  member: it is joined after the other member errors and reported ahead of any
  expression error. UpdateItem puts an empty `UpdateExpression` in the
  `1 validation error detected:` envelope and reports an empty
  `ConditionExpression` before it.
- `UpdateItem` and PartiQL `UPDATE` refuse a `SET`, `REMOVE`, `ADD` or `DELETE` whose path has a missing or wrong-typed parent: `The document path provided in the update expression is invalid for update`. PartiQL `SET zz.y = 1` no longer creates `zz`.
- Every clause of an update reads the item as it was before the update, in `UpdateItem` and PartiQL: `REMOVE l[0], l[1]` removes both elements, and `SET n = 7, s = n + 1` gives `s` the old `n` plus one.
- PartiQL `UPDATE` refuses overlapping paths (`Two document paths overlap with each other`) and takes one path per `REMOVE` keyword, so `REMOVE a, b` is a syntax error.
- `SET` arithmetic and `list_append` return DynamoDB's errors for a missing attribute, a stored value of the wrong type and a value of the wrong type. A PartiQL `SET n = zz + 1` on a missing `zz` is refused, not read as zero. `ADD` and `DELETE` name the operand type in full with a `typeSet`; the others use the short code (`S`, `N`, `L`).
- PartiQL `+`, `-` and `list_append` take an attribute on either side, and a quoted string is a string.
- An update that appends past the end of a list reads every other index on that list as the list was: an `ADD`, `DELETE` or `REMOVE` at an index the list did not reach leaves the appended element alone, and the appends land in index order, PartiQL's included. A `DELETE` that empties a set held in a list element takes the element out at its original index.
- `Scan` checks its request members as the newer validation layer does, which 20 of 33 regions now run: `Limit`, `Segment`, `TotalSegments` and an empty `TableName` come first in the newer wording, then the table-name format and `ReturnConsumedCapacity`, then `Select`, with an `ExclusiveStartKey` mismatch answered as `The provided starting key is invalid` ([#254](https://github.com/nubo-db/dynoxide/issues/254)).
- `Scan` refuses `Select` of `COUNT`, `ALL_ATTRIBUTES` or `ALL_PROJECTED_ATTRIBUTES` beside `AttributesToGet`, and answers an empty attribute name in an `ExclusiveStartKey` or an expression value bare.
- `Scan` words a bad number or a repeated set member in an attribute value as the newer layer does, with no `ExpressionAttributeValues contains invalid value` wrapper.
- `Scan` reads `Limit`, `Segment` and `TotalSegments` as 32-bit integers that saturate and drop a fraction, so `Limit` 4294967296 is accepted and a negative `TotalSegments` is a validation error rather than a decoding one. It refuses a `Segment` above 999999, checks `Select` of `ALL_ATTRIBUTES` against a keys-only index ahead of the `ExclusiveStartKey`, and on a table with indexes reports an `ExclusiveStartKey` attribute of the wrong type as an index key mismatch.
- `Query` refuses `Select` of `COUNT`, `ALL_ATTRIBUTES` or `ALL_PROJECTED_ATTRIBUTES` beside `AttributesToGet`, puts its `Cannot specify ...` and `ALL_PROJECTED_ATTRIBUTES` messages in the `1 validation error detected:` envelope, reads `Limit` as `Scan` does, and answers an index key of the wrong type in an `ExclusiveStartKey` with `The provided starting key is invalid`. With no `TableName` it reports a bad `ReturnConsumedCapacity` beside the missing name.
- A parallel `Scan` of a table with `TotalSegments` above 4096 returns each item once. The segments past the last hash bucket used to return almost every item.
- A parallel `Scan` that deletes each page as it goes sees its whole segment. Once the item its `ExclusiveStartKey` named was deleted, the next page used to come back empty, with no `LastEvaluatedKey`.

## [1.3.0] - 2026-10-10

The crate moves to `dynoxide-rs` 3.0.0: the `expressions` and `partiql`
modules are no longer public, and three request types gain fields. Everything
else a user installs carries 1.3.0.

### Security

- **An expression containing a multi-byte character could stop the server**
  ([GHSA-gwhp-7jch-7xj6](https://github.com/nubo-db/dynoxide/security/advisories/GHSA-gwhp-7jch-7xj6),
  High). From 0.9.10 to 1.2.1, a character such as `€` or an emoji outside a
  string in an `UpdateExpression` or `ProjectionExpression` made Dynoxide panic
  while building the syntax error, and release builds abort on panic. It is
  now refused with DynamoDB's syntax error.
- **`--help` showed the MCP auth token**
  ([GHSA-3rv6-mrj3-vf9j](https://github.com/nubo-db/dynoxide/security/advisories/GHSA-3rv6-mrj3-vf9j),
  Low). From 0.10.0 to 1.2.1, subcommand help printed the value of
  `DYNOXIDE_MCP_AUTH_TOKEN` when it was set. Help now names the variable
  without showing its value.
- **`aws-smithy-json` moves to 0.63.1** for GHSA-8ffr-xgwf-xj56. It reaches the
  tree only through the AWS SDK the tests and the benchmarks use, never in a
  released artefact, and the advisory covers smithy-rs generated servers,
  which Dynoxide isn't. The fixed release needs Rust 1.94.1, so the test suite
  now needs Rust 1.94.1 or later. The crate, and every build of it, still
  compiles on 1.88.

### Behaviour changes

- A PartiQL `NextToken` is bound to its statement the way DynamoDB binds it:
  to the statement's text exactly as written, and to its parameters by value.
  The same statement pages on, and may change its `Limit`. A page whose
  statement differs at all (a space, a keyword's case, the projection, a map
  literal's key order) or whose parameters are different values is refused
  with `NextToken does not match request`, where a statement that parsed
  alike used to resume. A number parameter is the same value when it is the
  same decimal at the same scale, so `1E2` against `1e+2`, `01` against `1`
  and `1.5E1` against `15` resume, and `0` against `0.0` or `100` against
  `1E2` are refused. A set parameter is the same value with its members in
  any order, a number set's members compared by value whatever their scale.
  A statement with a list or map parameter is never resumed, even with the
  same parameter sent again: its first page still hands out a token, and the
  next page is refused with it. A map literal with more than one key used to
  be refused on its own next page, because its key order was drawn afresh
  for every request; it pages now. Captured against eu-west-2 and us-east-1.
- `UpdateItem` is held to the 400KB limit the way DynamoDB holds it: by a
  charge worked out from the request, alongside the finished item's own size,
  rather than by the finished item less its key. Nothing the table already
  stores enters the charge, so an update beside large attributes, maps, lists
  or sets it leaves alone now succeeds where it was refused. Operands are
  charged for what the request writes, so an arithmetic update, an
  `if_not_exists`, a `list_append` or a copy from another path near the limit
  can now be refused where it succeeded, though the item barely grows. An
  update whose charge is over the limit is refused before its condition is
  evaluated. The legacy `AttributeUpdates` parameter is measured by the
  finished item alone. Captured against eu-west-2. `TransactWriteItems`
  updates and PartiQL `UPDATE` are measured as before.
- A `SET` through a list index past the end of the list appends the value, as
  DynamoDB does, where it used to pad the gap with NULLs; several such writes
  to one list append in the order of their indexes. A path that steps through
  an element past the end of a list, or through a NULL, is refused with
  DynamoDB's document path error where it used to create a map or a list
  there. This covers `UpdateItem` and `TransactWriteItems` updates; PartiQL
  `UPDATE` already appended. Captured against eu-west-2.
- For Rust users of the crate: `AttributeValue`'s `Serialize` writes set
  members in DynamoDB's order (string and binary sets by their bytes, number
  sets by value), so a set no longer keeps the order it was built in through
  serde. Normalising an item for a write sorts its sets in place.
- `ReturnValuesOnConditionCheckFailure` works on the three PartiQL
  operations. Set to `ALL_OLD`, an `UPDATE` or `DELETE` whose WHERE clause is
  false on an item that exists hands back the whole item: on that statement's
  cancellation reason in `ExecuteTransaction`, on the member's `Error` in
  `BatchExecuteStatement`, and on `ExecuteStatement`'s
  `ConditionalCheckFailedException`, which then writes its message as
  `Message` and its number sets in hash order. `NONE`, leaving it out, a
  missing item, a duplicate `INSERT` and a statement without a condition give
  no item. A value other than `ALL_OLD` or `NONE`, an empty string included,
  is refused as a member, ahead of the statement and its parameters, where
  `ExecuteStatement` and `ExecuteTransaction` used to accept anything. A
  transaction's mode takes part in its `ClientRequestToken` match, leaving it
  out counting as `NONE`, and its over-long echo prints the value sent.
  `ExecuteStatement` lists its member errors in DynamoDB's order: the mode,
  `Limit`, the statement, `ReturnConsumedCapacity`, then the parameters.
  Captured against eu-west-2 and us-east-1; this corrects the 1.0.0 entry
  that found the option inert on a batch.
- Opening a database brings it up to schema version 11, and the upgrade is
  one way. It changes what an older Dynoxide reads only for a global secondary
  index with a multi-attribute key, whose entries are rebuilt, and a table with
  a vector index, whose stored item sizes are recomputed. Earlier versions
  don't check the version a file records, so one would open such a file and
  read those indexes or sizes wrongly: if a file has either and you may need
  to take it back to 1.2.x, keep a copy. From this release a file written by a newer Dynoxide is refused,
  with an error naming its schema version and the newest this build reads,
  and is left unchanged, where it used to be opened as it was. That covers
  `Database::new`, an encrypted open, the snapshot a restore reads from, and
  the browser build's database.
- While it opens, a database file waits up to 30 seconds for a lock another
  process holds, where it gave up after five, so a second Dynoxide opening a
  file while the first brings it up to date waits for it and then finds the
  work done. Once open it waits five seconds, as before, so a request held up
  by another process's lock gives up after five seconds rather than holding
  every other request up behind it. A restore still gives up on a busy
  snapshot after five seconds, and an in-memory database is unchanged.

### Added

- The MCP tools that wrap a DynamoDB read or write take
  `return_consumed_capacity` (`TOTAL`, `INDEXES` or `NONE`) and return the
  `ConsumedCapacity` block the DynamoDB API returns for the same request. That
  covers the item tools, `query`, `scan`, `search_vectors`, `batch_get_item`,
  `batch_write_item`, both transaction tools and the three PartiQL tools. Any
  other value is refused with DynamoDB's validation error.
- The MCP `execute_partiql` tool takes `return_values_on_condition_check_failure`
  (`ALL_OLD` or `NONE`), as `ExecuteStatement` does. A tool error for a failed
  condition now carries the item the condition was evaluated against when
  `ALL_OLD` was asked for, on `execute_partiql` and on the item tools, which
  took the argument before but never handed the item back.
- `--log quiet` suppresses informational startup and shutdown messages on
  stderr. It works on `serve` and the no-subcommand form, `serve --mcp`, `mcp`
  (stdio and `--http`), and `import --serve` or `--mcp`. Warnings, errors, the
  first-run MCP token message and the import's own report still print. On
  `import`, `--log` conflicts with `--output`. Without the flag the output is
  unchanged.
- `ServerOptions` (at the crate root, and at `server::ServerOptions`),
  `server::start_with_options` and `mcp::serve_http_with_options` give embedded
  Rust callers the same switch for both servers.
- `Storage::item_count_and_size`, `gsi_item_count_and_size`,
  `lsi_item_count_and_size` and `vector_item_count_and_size` return a table's
  or an index's item count and total size, the figures DescribeTable reports.

### Changed

#### Breaking (Rust API)

- The `expressions` and `partiql` modules are no longer public. They hold the
  parsers for DynamoDB's expression syntax and for PartiQL, whose shape changes
  as compatibility work lands, and this release changed both substantially.
  Expressions and PartiQL statements are still sent through `Database` and the
  `actions` request types, which this does not change.
- `ParameterizedStatement` and `ExecuteStatementRequest` gain
  `return_values_on_condition_check_failure`, and `BatchStatementError` gains
  `item`, so struct literals of them need the field adding, or
  `..Default::default()`.
- `actions::index_capacity::WriteCapacity::condition_check` takes the table's
  vector indexes, so a vector attribute is charged at its billed size.

### Fixed

- An `UpdateItem` whose `UpdateExpression` was only whitespace, such as
  `"   "`, answered 200 and wrote the item: the key alone for a new item, or
  the item as it was for an existing one. 1.2.1 did this too. An expression made
  only of whitespace is now refused as DynamoDB refuses it, as a syntax error
  at its end with the whitespace as sent: `Invalid UpdateExpression: Syntax
  error; token: "<EOF>", near: "   "`, and nothing is written. A
  `ProjectionExpression` of whitespace is refused the same way on every read
  that takes one, where it returned items with no attributes. A
  `ConditionExpression`, `KeyConditionExpression` or `FilterExpression` of
  whitespace was already refused, but with an empty `near`; it now gives the
  whitespace too, in the envelope on `PutItem`, `UpdateItem` and `DeleteItem`
  and bare elsewhere. A transaction's `Update` with an empty
  `UpdateExpression` is refused up front with `Invalid UpdateExpression: The
  expression can not be empty;`, where it wrote an item holding only its key.
  Captured against eu-west-2 and us-east-1, the transactions also against
  ap-southeast-2 and eu-central-1. `TransactGetItems` refuses an empty or
  whitespace `ProjectionExpression` with the same messages `GetItem` gives,
  and does so before it looks up any table, so a `Get` on a table that doesn't
  exist gets the projection error (captured against eu-west-2).
- A legacy `QueryFilter` or `ScanFilter` condition with a `ComparisonOperator`
  DynamoDB doesn't have, such as `FOO`, or with none at all, was dropped, so
  the Query or Scan ran without it, and one whose every condition dropped
  returned every item. A lower-case `eq` ran as `EQ`. 1.2.1 did both. An
  unknown operator, `eq` included, is now refused with `One or more parameter
  values were invalid: Invalid comparison operator`, and a missing one with `1
  validation error detected: Value null at
  'scanFilter.a.member.comparisonOperator' failed to satisfy constraint:
  Member must not be null` (`queryFilter` on a Query). `KeyConditions` takes
  the same rule, where it also ran `eq` as `EQ` and refused an unknown or
  missing operator in Dynoxide's own words. Captured against eu-west-2,
  ap-southeast-2, eu-central-1 and us-east-1; us-east-1 answers an unknown
  operator with the member's enum constraint instead, and the other three
  regions are followed.
- A legacy `AttributeUpdates` action written in another case, such as `put`
  or `Delete`, was read as its upper-case form and applied. 1.2.1 did this
  too. An action other than `ADD`, `DELETE` or `PUT` is now refused before the
  table is looked up, with DynamoDB's own text: `1 validation error detected:
  Member must satisfy enum value set: [ADD, DELETE, PUT]' for Action`.
  Captured against eu-west-2 and us-east-1.
- A legacy condition on an attribute whose name holds a `-`, a `.` or a
  character outside ASCII, such as `user-id` or `s.k`, was refused with a
  syntax error naming an internal placeholder, such as `near: "#kc_user-id"`.
  1.2.1 did this too. `KeyConditions`, `QueryFilter`, `ScanFilter` and
  `Expected` now run on any attribute name, as DynamoDB runs them. Captured
  against eu-west-2 and us-east-1.
- A legacy `QueryFilter` or `ScanFilter` condition whose value didn't read,
  such as `{"NULL": false}` or `{"BOOL": "maybe"}`, was dropped, so the Query
  or Scan ran without that condition and returned items it should have
  filtered out. This was in 1.2.1. Such a condition is now refused as
  DynamoDB refuses it, in `QueryFilter`, `ScanFilter`, `KeyConditions` and
  `Expected` alike: a `NULL` that reads as false (`false`, `"no"`, `"false"`)
  with `Null attribute value types must have the value of true`, ahead of the
  operator's own checks, and a `BOOL` or `NULL` that doesn't read as a
  boolean by failing the whole request with `Unexpected token received from
  parser`. A `KeyConditions` that didn't read no longer leaves the Query
  asking for a key condition. A legacy `IN` checks the type of every value in
  its list, where it looked at the first, and a value whose other member is
  `null` takes the type of the member it has; `Expected` refuses an `IN` of a
  `BOOL` or `NULL` too, as the filters do. A condition's `Exists` reads a
  string as a `BOOL` member does, and one read from a string makes the
  request's refusals bare, as a `BOOL` or `NULL` read from a string does.
  Captured against eu-west-2 and us-east-1.
- `ExecuteTransaction` lists a reason for every statement that failed, as
  DynamoDB does, where it stopped at the first and reported `None` for the
  rest. A key of the wrong type on any statement is reported alone, with
  `None` for every other statement, a statement whose condition is false
  included. A `DELETE` with a condition, of an item that isn't there, does
  nothing when the transaction commits, as before, and is reported as a failed
  condition, with no item, when the transaction is cancelled. Captured against
  eu-west-2 and us-east-1.
- A `TransactWriteItems` that SQLite failed part way through, on a full disk
  or an I/O error, could keep the actions that came after the failure. SQLite
  rolls the whole transaction back on such an error, so each later action
  committed on its own and the transaction's own rollback then failed. A
  storage failure now stops the transaction where it happens and is returned
  as an internal error, so nothing the transaction wrote is kept.
  `ExecuteTransaction` does the same. The error is SQLite's own, such as
  `backend: database or disk is full`, on any write, where it went on to say
  that the rollback had failed too because SQLite had already ended the
  transaction.

- Restoring a snapshot taken by an earlier version brings it up to date as
  opening the file would, running the schema migrations its recorded version
  calls for. It used to be restored as it was, so a snapshot from before a
  schema change came back without that change. The copy is brought up to date
  in a private temporary database before it replaces anything, so a restore
  that fails leaves the database as it was, and `Database::restore_from` opens
  the snapshot file read-only: a path that doesn't exist is now an error,
  where it used to create an empty file and restore that over the database,
  and so is a file that isn't a Dynoxide snapshot (an empty file, `:memory:`
  or another program's database). Restoring from a snapshot in WAL mode may
  leave its `-wal` and `-shm` files beside it. After a restore, transactions
  cached for idempotent retries and vector index creation windows are
  forgotten, as the data they described has gone. A backup or restore that
  finds a database busy keeps trying until it has been busy for five seconds by
  the clock (plus at most one busy wait of SQLite's own) and then reports it
  locked; one that keeps starting over because another connection keeps
  changing the database being copied pauses briefly after each restart and
  gives up after 50 of them.
- A number whose exponent is too large for a 32-bit integer is range-checked
  rather than read with an exponent of 0. `1e99999999999` was stored as 1; it
  is now refused as an overflow, and `1e-99999999999` as an underflow, as
  DynamoDB does. An exponent too large for a 64-bit integer is refused as a
  value that cannot be converted, which is DynamoDB's message for it.
- Zero is held to the number range as well, as if its last written digit were
  a 1, so `0e126` is refused as an overflow and `0e-131` as an underflow, where
  both used to be stored as 0.
- A `KeyConditionExpression` rejects an operand its operator does not take, as
  DynamoDB does: `begins_with` takes a string or binary, and `<`, `<=`, `>`,
  `>=` and `BETWEEN` take a string, number or binary
  ([#220](https://github.com/nubo-db/dynoxide/issues/220)). A number in
  `begins_with(sk, :v)` used to run as a prefix match on the stored key, and a
  boolean, null, list, map or set became an empty prefix that matched every
  item in the partition. The check runs before the table is looked up, so a
  missing table or index reports the operand rather than itself.
- PartiQL's `begins_with` rejects an operand that is not a string or binary,
  on any attribute and under `NOT`, where it used to accept the statement.
- A global secondary index whose key has more than one partition key or sort
  key attribute works as DynamoDB's does. Items sort by each sort key attribute
  in turn, an item missing any key attribute is left out of the index, a Query
  takes an equality on every partition key attribute and on a leading run of
  sort key attributes with a range condition allowed only on the last one
  named, and `LastEvaluatedKey` carries every key attribute. Such an index used
  to sort and filter on its first sort key attribute alone, index items missing
  a later one, and refuse any key condition with three clauses. In a database
  an earlier version wrote, on disk or in the browser's OPFS storage (including
  one from Dynoxide 0.10 to 0.13, which recorded no schema version), such an
  index is rebuilt the first time the database is opened, in one transaction,
  and an interrupted step leaves the database at the version before that step. `UpdateTable` can now add one. CreateTable and UpdateTable
  check such a key as DynamoDB does: at most four partition key and four sort
  key attributes, partition key attributes first, no name twice. A local
  secondary index still takes one sort key attribute. A PartiQL `SELECT` on such
  an index is refused, as DynamoDB refuses it, with `PartiQL statements cannot
  be executed on tables with multi-attribute HASH keys or multi-attribute RANGE
  keys.`; the table itself and its other indexes stay readable and writable.
- A `KeyConditionExpression` with more clauses than the key has attributes is
  refused with DynamoDB's message, `The number of query conditions (3) exceeds
  the number of key attributes defined in the schema (2)`, rather than
  `Unexpected token in KeyConditionExpression: AND`. Two conditions on one key
  attribute report that each key takes only one.
- A key condition value whose type differs from its key attribute's type is
  refused with `Condition parameter type does not match schema type`, on a
  table and on any index. That covers a string compared with a number sort
  key, which used to match nothing, and a map, list, boolean, null or set
  value, which used to fail with `Cannot convert partition key value to
  string`.
- `begins_with` in a key condition is case-sensitive. A lower-case prefix
  matched upper-case sort keys too.
- A key condition can name the sort key before the partition key. A range
  condition on a one-attribute partition key, such as `begins_with(pk, :v)`,
  is refused with `Query key condition not supported`, and like every key
  condition problem that needs the key, only once the table and index are
  found: a missing table or index reports itself first.
- CreateTable with an index reports an attribute definition no key uses as
  `Some AttributeDefinitions are not used`, listing the definitions and the keys
  used, rather than as a count mismatch. An index key attribute with no
  definition names the first index missing one, and its lists, like the unused
  ones, come in DynamoDB's own order. When the request defines fewer
  attributes than that index has key attributes, CreateTable and UpdateTable
  both give `Invalid KeySchema: Some index key attribute have no definition`.
  A GSI key schema of more than eight elements is refused as the request is
  read.
- `TransactWriteItems` rejects an expression over 4096 bytes on any action, and
  a `Put` item nested past 32 levels, with a top-level `ValidationException`
  before any action runs, as DynamoDB does. Both used to come back as a
  `TransactionCanceledException` with a `ValidationError` reason. The `Put`
  item-size check moves forward with them, so all three now win over a missing
  table, a duplicate target or an empty key value elsewhere in the request.
- An `ExpressionAttributeValues` entry nested 32 levels deep that a transaction
  action only compares is no longer refused: the condition is evaluated, as
  DynamoDB does. An `Update` that writes one into the item still cancels on the
  item's nesting limit, now with DynamoDB's shorter reason message. From 33
  levels an entry is refused up front with a top-level `ValidationException`
  naming its key, used or not, where a `Put` whose condition compared one used
  to write its item.
- `TransactWriteItems` rejects an empty or unparseable `ConditionExpression` on
  any action with a top-level `ValidationException` before any action runs,
  where it used to cancel the transaction. An unparseable `UpdateExpression`,
  an `ExpressionAttributeNames` or `ExpressionAttributeValues` entry no
  expression uses, and a value a condition names but the request doesn't
  define are refused the same way, ahead of a missing table, a duplicate
  target or a key that doesn't match the schema. A `Put` that carries
  `ExpressionAttributeValues` and no `ConditionExpression` is accepted, as in
  us-east-1, where it used to cancel.
- Expression syntax errors name the token the parse stopped at and the text
  around it, as DynamoDB does: `Syntax error; token: "x", near: ") x y"`, or
  `token: "<EOF>"` for an expression that ends early. This covers condition,
  filter, key condition and update expressions, which used to say things like
  `Expected operand, got end of expression`. A malformed key condition also
  gains its `Invalid KeyConditionExpression:` prefix.
- An expression over 4096 bytes is refused without the trailing
  `expression size: <n>`, as DynamoDB now sends it. A Scan's `FilterExpression`
  and a transaction's `ConditionExpression` keep the figure, which us-east-1
  still sends there.
- PutItem, UpdateItem and DeleteItem wrap the nesting error for a value past
  32 levels in `1 validation error detected: `, and DeleteItem wraps its
  `ConditionExpression` syntax and size errors the same way. From 63 levels a
  stored item's error drops the wrapper and an expression value is refused
  naming its key. An `UpdateExpression` that leaves the item nested too deep
  gets DynamoDB's short `Nesting Levels have exceeded supported limits`.
- UpdateItem reports a `ConditionExpression` syntax error ahead of an unused
  expression attribute value.
- PutItem, UpdateItem and DeleteItem wrap an unused `ExpressionAttributeNames`
  or `ExpressionAttributeValues` entry in `1 validation error detected: `, and
  report it, along with a value or name the condition uses but doesn't define,
  before looking up the table. GetItem, Query and Scan send it bare, as
  before. DeleteItem now envelopes all its `ConditionExpression` errors,
  including reversed or mixed-type BETWEEN bounds and operand types, and an
  undefined value in UpdateItem's condition gains its
  `Invalid ConditionExpression:` prefix.
- A list index written with a leading zero, such as `l[00]` or `l[01]`, is a
  syntax error in every expression (`token: "0", near: "00]"`), as DynamoDB
  reads it. It used to be accepted as the index its digits spell.
- `DescribeTable` reports `TableSizeBytes` as the total size of the table's
  items, where it was always 0, so the MCP server's `size_bytes` is right too.
  `UpdateTable`'s response carries the same `ItemCount` and `TableSizeBytes`,
  where both were 0. DynamoDB refreshes these figures about every six hours;
  Dynoxide reports them live. Captured against eu-west-2.
- `DescribeTable` and `UpdateTable` report each GSI's and LSI's `ItemCount` and
  `IndexSizeBytes`: the number of items the index holds and the total size of
  what it projects for them, where both were always 0. Each vector index
  reports its entries and their billable size, as DynamoDB does: the vector at
  4 bytes per dimension, its attribute's name and the rest of the projection. Captured against eu-west-2.
- On a table with a vector index, a write is charged for the vector at 4 bytes
  per dimension, whatever numbers it holds, and `TableSizeBytes` counts it the
  same way, as DynamoDB does. Dynoxide used to size it as a list of numbers, so
  a write of a 1,024-dimension embedding could cost two or three units more
  than on DynamoDB. Read units and the 400 KB item limit still size the vector
  by its numbers, which is DynamoDB's rule for those, and so do a GSI's and an
  LSI's share of the write and their `IndexSizeBytes`, even when the index
  projects the vector. A database written by an earlier version has its vector
  tables' sizes recomputed once when it is opened, in one transaction, and
  creating or deleting a vector index recomputes that table's.
- `Database::sweep_ttl`, and the MCP `sweep_ttl` tool that calls it, no longer
  hold the database lock for the whole sweep. The sweep takes the lock a page of
  25 items at a time and lets requests already waiting for it go first between
  pages, so a read or write waits for one page rather than for a read of every
  TTL table. The first page of each table also counts its rows, so the longest
  single hold is that count plus a page. Between pages the sweep waits up to a
  second for the queued requests, including the time they hold the lock, before
  it carries on. A sweep reads no more of a table than it held when the sweep
  reached it, so a table that keeps growing cannot keep it running, and an item
  written while the sweep is under way may be left for the next one.
- `--help` no longer shows the value of `DYNOXIDE_MCP_AUTH_TOKEN` when it is
  set. It still names the variable. The MCP auth types' debug output no
  longer shows the token either.
- A prerelease tag such as `v1.3.0-rc.1` no longer ships as if it were the
  latest release. Its GitHub Release is flagged as a prerelease, so the GitHub
  Action's default `version: latest` stays on the last stable release, and the
  Homebrew tap, the MCP registry and dynoxide.dev are left alone. A stable
  crate version is not published to crates.io from a prerelease tag. npm still
  publishes a prerelease to `next`, and containers still get the exact tag
  only. `docs/versioning.md` has the full list.
- `docs/library.md` no longer tells readers to run
  `cargo add dynoxide-rs --features encryption`, which stops on the
  `native-sqlite` and `encryption` compile guard because the default features
  stay on. It now adds `--no-default-features`, as the rest of the page does.
- PartiQL reads a number written with an exponent as one number, so
  `WHERE pk = 1e5` matches 100000 rather than 1, and `INSERT ... VALUE
  {'pk': 2e3}` parses. A literal whose exponent, or whose scale (the digits
  after the point less the exponent), is out of range is refused as a statement
  that is not well formed, as DynamoDB does.
- PartiQL reads `--` and `/* ... */` comments as whitespace wherever they
  appear. A comment before the WHERE clause used to make a SELECT return every
  row, and a block comment was refused.
- A PartiQL table alias (`FROM "T" t` or `FROM "T" AS t`) on SELECT, UPDATE or
  DELETE is refused with DynamoDB's "Aliasing is not supported". A SELECT used
  to run it as an unfiltered read.
- A PartiQL statement with a token left over after it, such as
  `WHERE pk = 1 foo`, is refused with "Unexpected token after expression"
  rather than run without the extra token. A SELECT's `ORDER BY` clause must
  be well formed and last, so a WHERE written after it is refused rather than
  dropped.
- PartiQL applies a SELECT's `ORDER BY`. It used to be accepted and ignored,
  so `ORDER BY sk DESC` came back ascending. As in DynamoDB, it reads each
  partition the WHERE clause pins, in partition-key order, by the sort key
  term's direction (descending when only the partition key is named), on a
  table or an index, a page at a time when the read is paged. The forms
  DynamoDB refuses are refused with its messages: no WHERE clause, a term that
  is a nested path or not part of the key, a partition key not pinned with `=`
  or `IN`, and more than one partition without the partition key in the
  clause. `NULLS FIRST` and `NULLS LAST` are accepted.
- PartiQL reads a number written with no digit before its point, such as `.5`
  or `-.25e1`, where it used to refuse the statement. A number takes one
  point, so `1.2.3` is refused as a token left over, and an exponent marker
  with no digits (`5e`) is refused as a statement that is not well formed.
- PartiQL checks a number written in a WHERE clause the way it checks one being
  stored, so `WHERE pk = 1e126` is refused with DynamoDB's overflow message
  rather than run as a comparison that matches nothing. Number errors on
  PartiQL literals end with DynamoDB's ` under <path>`, naming where the
  number sits inside the value (`under root`, `under root.x`, `under root[1]`),
  and are reported before the table or item is looked up, the first one
  written first and an UPDATE's WHERE clause before its SET. A literal at the
  very top of the exponent range is reported as an underflow, as DynamoDB's
  PartiQL reports it.
- A PartiQL literal nested 32 levels deep is refused where it reaches that
  level, with DynamoDB's `Nesting Levels have exceeded supported limits` and
  the path to it, and a parameter nested exactly 32 levels deep gets the same
  short message rather than the long one.
- PartiQL statements check every parameter value before reading the
  statement, as any attribute value is checked (its numbers, and empty or
  duplicated sets), so a parameter DynamoDB can't store is refused even when
  the statement doesn't use it: on `ExecuteStatement`, against the statement in
  a `BatchExecuteStatement` (an empty value and `{"NULL": false}` included,
  where a `{"NULL": false}` parameter used to refuse the whole batch), and for
  the whole request in an `ExecuteTransaction`, which writes nothing.
- A PartiQL statement against a table that doesn't exist says `Requested
  resource not found`, as DynamoDB does, without `: Table: <name> not found`;
  in a transaction it cancels with the `ResourceNotFound` reason rather than
  `InternalError`.
- An empty map key anywhere in a PartiQL literal is refused with DynamoDB's
  `Path component cannot be an empty string`, where it used to be stored.
- A PartiQL SELECT whose OR branches name overlapping keys, such as
  `pk = 'a' OR pk = 'a'` or sort-key ranges (`begins_with` included) that meet
  in one partition, is refused with DynamoDB's `Overlapping conditions with
  range keys are not supported in where clause`. As in DynamoDB, a clause with
  a branch that puts two different conditions, or `NOT ... BETWEEN`, on the
  sort key isn't checked, and the check comes after an `ORDER BY` term is
  checked and before the rest of the `ORDER BY` checks.
- A PartiQL key value DynamoDB can't read the key by is refused with its
  messages: `Key value must be of type S, N, or B` naming the key and the type
  for a type no key can have, such as a map, rather than `Invalid key value`,
  and `Key attribute's data type should match its data type in table's schema`
  for a key type that isn't the key's, where a SELECT, UPDATE or DELETE used to
  match nothing and an INSERT gave PutItem's message. Both apply to literals
  and parameters, to the sort key and to an index's keys, and a SELECT's OR
  branches are checked in the order written until one that isn't a key read.
  In a transaction, a SELECT key, or an UPDATE or DELETE key of the wrong key
  type, cancels with GetItem's `The provided key element does not match the
  schema`, an UPDATE or DELETE key no key can have is refused up front, and an
  INSERT keeps PutItem's message.
- A SELECT in a `BatchExecuteStatement` or an `ExecuteTransaction` may name only
  the primary key, as DynamoDB requires: each key attribute once, with `=` or
  an `IN` of one value, the same condition written twice counting once. One
  that also filters on another attribute is refused rather than run, and
  overlapping key conditions are reported first.
- `ExecuteTransaction` reports a statement that doesn't parse with
  `Validation failed in TransactStatements[N]: ` in front, as it already did
  for its other per-statement refusals.
- A PartiQL statement that doesn't begin with SELECT, INSERT, UPDATE or DELETE
  is refused as DynamoDB refuses it, reading it as an expression rather than
  answering `Expected data manipulation` to everything: `Unsupported
  operation: Id` for a lone name, `Path`, `Lit`, `List` and the like for other
  whole expressions, `EXISTS can only be used in ExecuteTransaction write
  requests.` for an operator, comparison or call, and DynamoDB's syntax
  messages where one breaks off or carries on (`Unexpected token after
  expression` for `INSRT INTO ...`, `Expected RIGHT_BRACKET`, `Unexpected
  keyword` and others). `SET a = 1` and `REMOVE a` are refused for having no
  table, and a verb with nothing it needs after it (`DELETE` alone, `INSERT`
  with no `INTO`) is refused in DynamoDB's words.
- A PartiQL statement may end with a semicolon, as in DynamoDB, including
  after a `RETURNING` clause; a second statement after it is refused with
  `Unexpected token after semicolon. (Only one query is allowed.)`.
- A successful PartiQL INSERT, UPDATE or DELETE through `ExecuteStatement`
  returns an empty `Items` list unless it has a `RETURNING` clause, and an
  `ExecuteTransaction` of writes returns an empty `Responses` list, as DynamoDB
  does. They used to return no `Items` at all and one empty entry per
  statement.
- A PartiQL WHERE clause that stops where a condition should start is refused
  in DynamoDB's words: `Unexpected term` when nothing follows `WHERE`, `NOT` or
  an opening parenthesis, `Missing right-hand side expression of infix
  operator` when nothing follows `AND` or `OR`, and `Unexpected operator` or
  `Unexpected keyword` when an operator or a clause keyword stands in its
  place. It used to say `Expected condition in WHERE`.
- PartiQL runs `FROM "T" WHERE ... SET ...` (or `REMOVE ...`) as an UPDATE, as
  DynamoDB does, where it used to say `Expected data manipulation`, and an
  UPDATE of either form takes any number of SET and REMOVE clauses in any
  order. An UPDATE or DELETE takes its key only from equalities among the WHERE
  clause's top-level conditions: a key named only under an `OR`, a `NOT` or an
  `IN`, or no WHERE clause at all, is refused with `Where clause does not
  contain a mandatory equality on all key attributes`, and a key given two
  values with `Multiple conditions on same key`. `pk = 'a' AND pk = 'b'` used
  to update the first item it named. In a transaction, the duplicate-item
  check takes the same key: `(pk = 'b' OR x = 1) AND pk = 'a'` beside another
  statement on `a` is refused as two operations on one item, and beside one on
  `b` it isn't; the check used to read the key from the OR group. Captured
  against eu-west-2 and us-east-1.
- A PartiQL WHERE clause takes `attribute_exists(path)` and
  `attribute_not_exists(path)`, in any case and compared with a boolean, as
  DynamoDB does; both used to fail with `Unknown operator: (`. An operand that
  isn't a document path, or the wrong number of operands, is refused with
  DynamoDB's messages. A call to a function DynamoDB doesn't recognise there,
  `EXISTS(path)` among them, is refused as `Unrecognized function: <name> at
  <line>:<column>:<length>` before the table is looked up; `EXISTS(path)` used
  to run as `attribute_exists`. An OR with no key condition under it no longer
  counts as a second key range for the overlap check, so `pk = 'a' AND (x = 1
  OR x = 2)` runs. A condition function compares with a path, a size, a
  parameter or another call as the boolean it is, with `=`, `<>` or in an
  `IN` list, written on either side (`b = attribute_exists(a)`,
  `? = attribute_exists(a)`, `size(s) = attribute_exists(a)`) and as a
  member of an `IN` list (`b IN [attribute_exists(a)]`), so
  `attribute_exists(a) = b` holds where `b` is the boolean the call is, and
  is unequal to a missing value or one of another type. Each such comparison
  is one condition, so ten `attribute_exists(x) <> y` ANDed run, and
  `pk = 'a' AND attribute_exists(x) = y` reads partition `a` by its key and
  takes an `ORDER BY`. Its `IN` list reads a bare name as an attribute, as
  every other `IN` list does, where a name used to be compared with the
  string of itself. Captured against eu-west-2 and us-east-1.
- PartiQL's `set_add` and `set_delete` work in an UPDATE's SET clause, as in
  DynamoDB, where they used to fail with `Unexpected token after expression`.
  A malformed call is refused with DynamoDB's message and position before the
  table is looked up, members of the wrong type with its incorrect data type
  message, and `<<>>` anywhere with `Empty bags are not supported`. A function
  call in an INSERT value is refused as an unsupported data type.
- A PartiQL number parameter is read the way DynamoDB reads it: an exponent or
  a scale outside a 32-bit integer is `The parameter cannot be converted to a
  numeric value: <text>`, and `1e2147483647` is an underflow, in every position
  and on every PartiQL operation. They used to be range-checked as an item's
  numbers are, as an overflow or underflow by the exponent's sign.
- A PartiQL WHERE clause's `IS` tests NULL, BOOLEAN, BLOB, STRING, NUMERIC,
  STRUCT, TUPLE and LIST as well as MISSING, and `IS NOT` their complement, as
  DynamoDB does; only MISSING used to work. Another type name is refused with
  DynamoDB's `Unsupported data type for IS operator` message, and `INT4`,
  `INT8`, `DOUBLE PRECISION` and `CHARACTER VARYING` read as type names. An
  operator where a value should be, as in `pk = LIKE`, is `Unexpected
  operator`; `pk = LIKE` used to compare with the string `LIKE`. A negated or
  `<>` sort key condition stops the overlap check, as `NOT ... BETWEEN`
  already did. `DELETE FROM` with no table is `Expected identifier for simple
  path`, and `SELECT * FROM` with none is `Unexpected term` or `Unexpected
  keyword`.
- A PartiQL WHERE clause takes `size(path)` and `attribute_type(path, type)`,
  which used to fail with `Unknown operator: (`, and compares any two operands
  as DynamoDB does: a literal or parameter on the left (`'a' = pk` names the
  item an UPDATE or DELETE changes), two paths, two literals, and `size()` on
  either side of a comparison, BETWEEN or IN. A size counts a string's UTF-16
  code units, a binary's bytes and a collection's members. A comparison with a
  missing attribute, or with the size of a value that has none, is true for
  `<>`, as it is in a condition expression; it used to be false. An unknown
  `attribute_type` type, the wrong number of operands, the same path on both
  sides of a comparison, `MISSING` outside `IS`, an ordering operator on a
  condition function and a size standing alone as a condition are each refused
  with DynamoDB's message before the table is looked up, and a comparison with
  nothing after its operator is `Missing right-hand side expression of infix
  operator`. A size takes a number's type checks: a boolean under an ordering
  operator is refused, BETWEEN refuses bounds that are out of order, and a
  string compared with a size is simply unequal (captured against eu-west-2
  and us-east-1). BETWEEN also refuses bounds of different types, as it does
  for a path. A BETWEEN bound or an IN member can be a path or a size as well
  as a value: `size(s) IN [n]` compares with the attribute `n`, where it used
  to compare with the string `'n'`, and `n BETWEEN size(s) AND 10` parses
  (captured against eu-west-2 and us-east-1 for a size on either side; a
  path between path bounds follows the same reading, not yet captured).
- A PartiQL `IN` with one value on a key attribute is read as `=`, as
  DynamoDB reads it: `WHERE pk IN ['a']` reads item a by its key and is
  charged what `pk = 'a'` is, where it used to scan the table, and two
  statements naming the same item that way are duplicates in a batch or a
  transaction (captured against eu-west-2 and us-east-1).
- PartiQL refuses a bag it can't store with DynamoDB's messages and positions:
  one that starts with a string at its first member that isn't one, one that
  starts with a number without a position, and a parameter, `null` or Ion
  literal among its members with their own messages. These used to be `Mixed
  types in ... set literal` or a parse error. An Ion literal between backticks
  is refused by its type where it stands; `X'...'` is a syntax error, as in
  DynamoDB, rather than a name and a string; and a list, map or bag whose
  members aren't separated by commas is a syntax error too.
- A PartiQL keyword such as `inner` or `value` can't be a path's dot component
  unless it is quoted (`m."inner"`), as in DynamoDB; it used to be read as an
  attribute name. Any call in a SELECT list is refused as `Unexpected path
  component` at the function's name, and inside ExecuteTransaction with the
  statement's index; only `COUNT` used to be refused, and without the index.
  `EXISTS(SELECT ...)` in a WHERE clause is refused as `Unsupported token in
  expression: SELECT`.
- When a PartiQL statement has more than one problem, the one reported is the
  one DynamoDB reports: an unrecognised function, an unsupported `IS` type, a
  subquery and a literal it can't store come in the order written, WHERE clause
  first, and ahead of an operand refusal.
- PartiQL refuses a `begins_with` operand that isn't a string or binary, and
  BETWEEN bounds of different types or with the lower above the upper, with
  DynamoDB's messages, `NOT` or not, before the table is looked up.
- A PartiQL INSERT of a key that already exists is reported as a duplicate
  before an item nested to the limit is.
- `BatchGetItem`, `BatchWriteItem`, `TransactGetItems` and
  `TransactWriteItems` refuse a `ReturnConsumedCapacity` other than `INDEXES`,
  `TOTAL` or `NONE` with the ValidationException the single-item operations
  already return, before anything is read or written. They used to accept any
  value and treat it as `NONE`, and the two writes went ahead.
  `TransactWriteItems` now checks its `TransactItems` length, the length of
  its `ClientRequestToken` and then `ReturnConsumedCapacity` before looking the
  token up, so a replayed token is checked too. `BatchWriteItem` checks the
  capacity mode ahead of a table name that fails its pattern, as DynamoDB does.
- `BatchWriteItem` and `TransactWriteItems` refuse a
  `ReturnItemCollectionMetrics` other than `SIZE` or `NONE` before writing
  anything. They used to accept any value. A request with more than one of
  these member errors, such as both enums, or an overlong
  `ClientRequestToken` beside either, now gets them in one
  `N validation errors detected:` message, as DynamoDB gives them.
- A malformed table name in a transaction is a top-level ValidationException
  naming the action's position and type, such as
  `transactItems.2.member.update.tableName`, checked before any action runs.
  `TransactGetItems` used to report it as a cancellation reason, and both
  reported the path as `tableName`. The name must now be 3 to 255 characters,
  as DynamoDB requires inside a request body.
- `BatchGetItem` and `BatchWriteItem` report a malformed table name as a
  constraint on the `RequestItems` map's keys, echoing the map as DynamoDB
  does, and `BatchGetItem` reports it together with an unknown
  `ReturnConsumedCapacity`. An empty request list in `BatchWriteItem`, and an
  empty `Keys` list in `BatchGetItem`, use DynamoDB's messages too.
- A `BatchWriteItem` put whose item has no partition key is refused with "The
  provided key element does not match the schema", as DynamoDB does, where it
  named the missing key.
- A `TransactWriteItems` item with no action is refused with DynamoDB's
  "Invalid Request" message, and one with two actions with "TransactItems can
  only contain one of Check, Put, Update or Delete". An item carrying both a
  `Put` and a `Delete` used to run the `Put` and drop the `Delete`.
- A `TransactGetItems` item without its `Get` is refused with DynamoDB's
  "Value null at 'transactItems.N.member.get' failed to satisfy constraint:
  Member must not be null", together with an unknown
  `ReturnConsumedCapacity`. It used to come back as serde's own "missing
  field" text.
- The single-item operations, `Query`, `Scan` and `SearchVectors` follow the
  member validation most regions now run. DynamoDB is moving each operation to
  a newer validation layer region by region; these match the majority of seven
  regions captured on 2026-10-09, which is the newer layer everywhere except
  `Scan`.
  - A table name of one or two characters is refused for its length before
    the table is looked up, where it used to answer
    `ResourceNotFoundException`. A name that breaks more than one constraint
    gets one error on most operations, both on `UpdateItem` and `Scan`.
  - An empty table name gets the newer "Value at 'TableName'" wording on its
    own, except on `Scan`.
  - `PutItem` and `DeleteItem` report a table-name error together with the
    other member errors; `UpdateItem` reports it alone; `Scan` reports it only
    when nothing else is wrong.
  - `UpdateItem` without its key reports every invalid enum, in the older
    per-value wording, followed by the missing key, as all seven regions do.
  - An unknown `ReturnValues` gets the newer layer's message, which names
    neither the value nor the member.
  - An unknown `ReturnValuesOnConditionCheckFailure` is refused, on the
    single-item operations and on every `TransactWriteItems` action. It used to
    be accepted.
  - `UpdateItem` reports one invalid enum, in DynamoDB's order, without the
    envelope for `ReturnValuesOnConditionCheckFailure` and
    `ReturnConsumedCapacity`.
  - `Query` reports a `Limit` of 0 and an empty name together, ahead of
    everything else, and checks `Select` after mixing `ConditionalOperator`
    with an expression. `Scan`
    reports its member errors in DynamoDB's order.
  - A `ConditionalOperator` is refused unless it joins two or more legacy
    `Expected`, `QueryFilter` or `ScanFilter` conditions, with DynamoDB's
    messages, and joining two or more with a value other than `AND` or `OR`
    gets DynamoDB's generic enum message. Beside an expression it gets the
    mixing message, which `DeleteItem` now wraps in the envelope as `PutItem`
    and `UpdateItem` do. It used to be accepted with nothing to join. `Scan`
    still checks its value as an enum.
  - `SearchVectors` refuses a short or malformed table name without the
    envelope once its other members pass, a `TopK` below 1 in the newer
    wording, and a missing `IndexName`, `SearchVector` or `TopK` with
    DynamoDB's own "missing field" message.
- A request carrying an attribute value nested more than about 60 levels is
  read and refused with DynamoDB's nesting `ValidationException`, rather than
  failing to parse with a bare `SerializationException`. As in DynamoDB, an
  `ExpressionAttributeValues` entry is named in the message and a member such
  as a bad table name or enum is still reported first. Past about 2,000
  levels, where DynamoDB itself stops reading the request, it stays a bare
  `SerializationException`.
- A key, `ExclusiveStartKey`, or legacy `Expected`, `AttributeUpdates`,
  `ScanFilter`, `QueryFilter` or `KeyConditions` value nested 32 or more levels
  is refused with DynamoDB's nesting `ValidationException` before the table is
  looked up. A key used to be reported as not matching the schema, a
  transaction was cancelled, and a legacy condition or filter was evaluated.
  As in DynamoDB, the message sits inside the validation envelope on
  DeleteItem's and UpdateItem's key, `Expected` and `AttributeUpdates`, and
  after the starting-key prefix on a Scan's `ExclusiveStartKey`, and a
  `ScanFilter` value is refused from 33 levels.
- A Query's `ExclusiveStartKey` that doesn't fit the key schema is refused
  with "The provided starting key is invalid" alone, as DynamoDB does, where it
  used to add "The provided key element does not match the schema". An invalid
  value in it (`NULL: false`, an empty set) is reported without the
  starting-key prefix, and a start key from another partition or outside the
  sort key condition is refused with DynamoDB's messages rather than paged
  from.
- A legacy `KeyConditions` value whose type isn't the key's schema type is
  refused with "Condition parameter type does not match schema type", and a
  BETWEEN whose two values differ in type with "AttributeValues inside
  AttributeValueList must be of same type". A map used to be reported as
  "Cannot convert partition key value to string".
- A PartiQL parameter nested 33 or more levels is refused before its statement
  is parsed or its table looked up, as DynamoDB does: at the top level on
  ExecuteStatement and ExecuteTransaction, where a transaction used to be
  cancelled, and against that statement alone in a BatchExecuteStatement. It
  used to run, or come back as "Invalid key value".
- A BatchExecuteStatement member that fails on its own, for a parameter
  nested too deep or holding an empty attribute name, takes no part in the
  batch's read/write and duplicate checks, as DynamoDB does: a read beside a
  write whose parameter is too deep, or two updates of one item where one is,
  now return 200 and run the rest, where the whole batch used to be refused
  (captured against eu-west-2 and us-east-1). The same is applied to a member
  refused for a parameter value DynamoDB can't store or for a COUNT
  projection, not yet captured.
- Set members come back in DynamoDB's order instead of the order they were
  written in. String and binary sets are sorted by their bytes everywhere.
  Number sets are sorted by value from GetItem, BatchGetItem, Query and the
  ReturnValues of PutItem, UpdateItem and DeleteItem, and come back in the
  order of a Java hash set from Scan, TransactGetItems, the PartiQL
  operations, stream records and transaction cancellation reasons, as
  DynamoDB returns them. Sets are now stored sorted, and a row stored before
  this change comes back sorted in responses on the wire (HTTP, MCP and wasm);
  the Rust API returns such a row's sets as they were stored. An update that
  leaves such a set alone no longer fails the type check for an index key the
  set's attribute is named after.
- An empty attribute name is refused with DynamoDB's `Empty attribute name`
  before the table is looked up: in an item or a key, as a map key at any
  depth inside a value, in AttributesToGet, in the legacy Expected,
  AttributeUpdates, QueryFilter and ScanFilter values, in a PartiQL
  parameter, and as an ExpressionAttributeNames value. It used to be stored,
  or ignored. PutItem, UpdateItem and DeleteItem report it inside the
  validation envelope, as DynamoDB does.
- CreateTable lists a GSI's member errors before an LSI's, so two too-short
  index names come back in DynamoDB's order.
- `ItemCollectionMetrics` reports `SizeEstimateRangeGB` as DynamoDB does: a
  lower and an upper bound in whole gigabytes, so a small item collection
  reads `[0.0, 1.0]`. It used to give the collection's exact size twice.
- PutItem, UpdateItem and DeleteItem report more of their request-validation
  errors inside the `1 validation error detected: ` envelope, as DynamoDB does:
  `ExpressionAttributeNames` or `ExpressionAttributeValues` without an
  expression, either map empty, an empty `ConditionExpression`, and every
  malformed legacy `Expected` condition. The values message no longer names
  the missing expressions after it. DeleteItem now envelopes the same families
  PutItem does, including `{"NULL": false}` wherever it sits, and refuses a
  `ReturnValues` other than `ALL_OLD` or `NONE` with DynamoDB's
  `ReturnValues can only be ALL_OLD or NONE`, before the table is looked up.
- A legacy `Expected` value DynamoDB refuses, such as `{"NULL": false}` or a
  number it can't store, is refused on PutItem, UpdateItem and DeleteItem.
  The condition used to be dropped and the write went ahead.
- A number DynamoDB can't store, and a set with a repeated member, are
  refused in the words of the validation layer each operation runs on, as
  DynamoDB refuses them. PutItem, UpdateItem and DeleteItem report them inside
  the validation envelope wherever the value sits, and GetItem, BatchGetItem
  and Query report them bare; an empty number ends `numeric value: `, a
  duplicated string or binary set lists its members quoted, and expression
  values carry no `ExpressionAttributeValues contains invalid value` wrapper.
  BatchWriteItem, the transactions, Scan and PartiQL keep the older wording,
  read numbers as DynamoDB's older layer does (`1e2147483647` is an underflow
  there) and name the key of a bad expression value. The transactions refuse
  an empty or duplicated set in any action up front, before a missing table or
  a condition's syntax error, rather than cancelling. A legacy `Expected`
  value and an `AttributeUpdates` value are checked as an item's are. A
  PartiQL number set literal with a repeated value is refused naming its
  members and path, in a WHERE clause too.
- Expressions containing non-ASCII characters are read as DynamoDB reads
  them. A character such as `é`, `€` or an emoji outside a string is refused
  with the syntax error naming that character, in every expression and in
  transactions, and so is a no-break space, which DynamoDB doesn't treat as
  whitespace. A placeholder whose own name holds one is refused as an invalid
  key of its map, and a PartiQL statement with one outside a string as not
  well formed. Captured against eu-west-2 and us-east-1; us-east-1 names an
  emoji in a filter or a transaction as `?`, and Dynoxide follows eu-west-2.
  In 1.2.1 some of these expressions stopped the server instead of being
  refused, so anyone running Dynoxide where other people's clients can reach
  it should upgrade.
- A `TransactWriteItems` Update whose SET paths overlap, such as
  `SET a.b = :v, a = :m`, is refused before anything is written, with
  DynamoDB's "Two document paths overlap" message, where it used to be
  applied. `UpdateItem` names the two paths in the order they were written.
  Captured against eu-west-2 and us-east-1.
- A PartiQL statement longer than 8,192 characters, or an empty one, is
  refused before it is parsed, as a request member with DynamoDB's message
  (`Member must have length less than or equal to 8192`), on
  `ExecuteStatement`, `BatchExecuteStatement` and `ExecuteTransaction`. The
  limit counts characters, not bytes. Captured against eu-west-2 and
  us-east-1.
- A `BOOL` or `NULL` member's value is read as DynamoDB reads it. The
  strings `true`, `t`, `yes`, `y` and `1`, and `false`, `f`, `no`, `n` and
  `0`, in any case, are taken as the booleans they spell, so `{"BOOL": "no"}`
  stores `false` and `{"NULL": "yes"}` stores a NULL, where both used to be
  refused. Any other string is refused with `Unexpected token received from
  parser`, a number with `NUMBER_VALUE` (or `DECIMAL_VALUE`) `cannot be
  converted to Boolean`, and a list with a `SerializationException` that has
  no message. A number is named by how it is written: a whole number of any
  size, `-0` included, is `NUMBER_VALUE`, and one with a point or an exponent
  `DECIMAL_VALUE`, where `-0` and an integer past 64 bits were named
  `DECIMAL_VALUE`. A `NULL` that reads as false is refused bare as the value is
  read, and named by key in an expression value on `UpdateItem`, `DeleteItem`
  and `Query`, when it was a string or sits beside another member; a lone
  `{"NULL": false}` keeps the envelope. A member set to JSON `null` counts as
  absent, so `{"S": null}` is an empty value and `{"S": "a", "N": null}` a
  string, and `Query` names the key of an empty expression value. Captured
  against eu-west-2 and us-east-1.
- A request that holds a `BOOL` or `NULL` written as a string, or a value with
  more than one member, is read whole by DynamoDB's older validation layer,
  whatever the operation, and Dynoxide now reads it the same way: every value
  it refuses, wherever it sits, comes back bare on `PutItem`, `UpdateItem` and
  `DeleteItem`, where the same refusal alone is wrapped in `1 validation
  error detected:`, and `UpdateItem` names the key of the expression value at
  fault (`ExpressionAttributeValues contains invalid value: ... for key :v`).
  A value with more than one member is checked in DynamoDB's order: a member
  that doesn't read as a boolean, then an empty set, then a number it can't
  read, then a `NULL` that reads as false, and only then the second member,
  where the empty set came after the second member. Captured against
  eu-west-2 and us-east-1.
- A request's own `ConsistentRead`, on `GetItem`, `Query`, `Scan` and each
  table of `BatchGetItem`, and `Query`'s `ScanIndexForward`, read a string by
  the rule a `BOOL` member follows, as DynamoDB reads them: `"yes"` is a
  strongly consistent read and `"no"` reads a Query descending, where every
  string was refused with `Unexpected token received from parser`. Any other
  string still is, and a number is named as it is for a `BOOL`. A `null`
  `ScanIndexForward` reads forward, as leaving it out does, where it was
  refused. Captured against eu-west-2 and us-east-1.
- A PartiQL statement that reads or writes by a key longer than a key can be
  is refused with DynamoDB's words, where it used to run and find nothing: a
  partition key over 2,048 bytes with `Size of hashkey has exceeded the
  maximum size limit of2048 bytes`, and a sort key over 1,024 bytes with
  `Aggregated size of all range keys has exceeded the size limit of 1024
  bytes`. That covers a SELECT on the table or on either kind of index, a
  sort key under any key condition (`=`, a comparison, `BETWEEN` or
  `begins_with`), a partition key beside an `OR` that every alternative
  shares (`pk = <key> AND (x = 1 OR x = 2)`), and the key of an `UPDATE` or a
  `DELETE`; a statement that names several partitions, such as an `OR` of
  keys, still runs. The refusal stands
  on its own on `ExecuteStatement`, against that statement (with its table)
  in a `BatchExecuteStatement`, where it is now charged nothing, and as a
  `ValidationError` cancellation in an `ExecuteTransaction`. Captured against
  eu-west-2 and us-east-1.
- A PartiQL WHERE clause with more than 300 operators is refused with
  DynamoDB's "The expression contains too many operators" message. AND, OR,
  NOT, comparison operators, function calls, `IN`, `BETWEEN` and `IS` each
  count, the NOT in `IS NOT` or `NOT IN` on its own, so `AND size(s) > 0`
  and `AND x IS NOT NULL` cost three; `BETWEEN`'s own AND, an `IN` list's
  members and a bag literal's `<<` and `>>` count nothing. A run of NOTs no
  longer counts as nesting, so one that was refused as nested too deeply now
  runs. Captured against eu-west-2 and us-east-1.
- PartiQL accepts `x NOT IN [...]` and `x NOT BETWEEN lo AND hi`, read as
  `NOT x IN [...]` and `NOT x BETWEEN lo AND hi`, so an item missing `x`, or
  holding a value of another type, matches a numeric range's negation; both
  were refused as an unknown operator. They also follow a `size()`, a literal
  or a parameter, and `NOT IN` follows a condition function, where `NOT
  BETWEEN` takes the same refusal as `BETWEEN`. A sort key read with `NOT
  BETWEEN` reads the range's complement, as `NOT sk BETWEEN` does. A missing
  AND in a WHERE clause's `BETWEEN` is now "Expected AND keyword", and `x NOT`
  followed by anything but `IN`, `BETWEEN` or `LIKE` is an unexpected token
  rather than an unknown operator. Captured against eu-west-2 and us-east-1.
- A PartiQL `IN` or `BETWEEN` on a path that also stands among its own
  members or bounds, such as `x IN [1, x]` or `x BETWEEN 1 AND x`, is refused
  with DynamoDB's "The first operand must be distinct from the remaining
  operands" message, as `x = x` already was. The message names a path by its
  parts, `[m, a]` for `m.a` and `[l, [0]]` for `l[0]`, in a comparison too.
  Where a WHERE clause holds more than one refusal, `MISSING` compared
  without `IS` now outranks a refused operand whichever is written first, and
  an `IN` with too many operands is reported in the order written against a
  refused operand rather than ahead of it. An `IN` with too many operands
  that also holds its own path is refused for the path, wherever it stands
  in the list, where the operand count used to be reported. Captured against
  eu-west-2 and us-east-1.
- A PartiQL `UPDATE` that sets or removes a key attribute is refused with
  `Cannot update attribute <name>. This attribute is part of the key`, and
  writes nothing. It used to store the item under its old key with the new
  key value inside it, so the item no longer matched its own key. It is
  refused before the item is read, so a missing item or a false condition
  makes no difference. In `BatchExecuteStatement` it fails its own statement
  with a `ValidationError` that names the table, and in `ExecuteTransaction`
  it cancels the transaction with a `ValidationError` reason. Captured against
  eu-west-2 and us-east-1 on 10 October 2026.
- A quoted name in a PartiQL statement is one attribute whatever it holds,
  as DynamoDB reads it: `"a.b"` and `"a[0]"` name the top-level attributes
  `a.b` and `a[0]` in a WHERE clause, a condition function, `IS NOT MISSING`
  and a projection, which returns them under those names, and `SET "x.y" =
  5` writes an attribute named `x.y`. They used to be read as `a.b` and
  `a[0]` unquoted, a step into `a`, and `SET "x[0]"` was refused as an
  invalid document path. `"a"."b"` and `"a"[0]` still step into `a`. A key
  attribute whose name holds a `.` or a `[` is named by quoting it, so such
  a table is read by its key and its items can be updated and deleted.
  Captured against eu-west-2 and us-east-1.
- PartiQL `size()` calls nested inside one another, and arithmetic after a
  `size()`, are held to the same depth as nested brackets.
- A PartiQL `IN` with more than 100 operands, negated or not, written as
  literals or as parameters, after a path or a `size()`, is refused with
  DynamoDB's "The IN operator is provided with too many operands" message.
  Captured against eu-west-2.
- A PartiQL WHERE clause that repeats a long value across the alternatives
  it expands to, such as eight `(a = 1 OR a = 2)` pairs alongside a
  4,000-character string, runs as it does on DynamoDB. The engine holds each
  condition once however many alternatives share it, and checks the size of
  an expansion before building it. Captured against eu-west-2.
- A PartiQL condition whose `?` has no parameter to fill it no longer
  matches an item. `flag <> ?` with no parameters used to hold for every item
  without `flag`, so a `DELETE` or `UPDATE` short of its parameters could
  delete or change it.
- A PartiQL statement with more `?` placeholders than the request has
  parameters is refused with DynamoDB's "Number of parameters in request and
  statement don't match." message: on its own on `ExecuteStatement`, against
  that statement alone in `BatchExecuteStatement` (where it no longer counts
  towards the mixed read and write check), and with the statement's index on
  `ExecuteTransaction`. More parameters than placeholders are still accepted.
  An empty `Parameters` list is refused as a request member, on a batch or
  transaction member too, where it refuses the whole request.
  Captured against eu-west-2 and us-east-1.
- A PartiQL request that breaks several member constraints at once, such as
  an over-long statement with an empty `Parameters` list or several over-long
  statements in a batch, lists every one in DynamoDB's "N validation errors
  detected" form rather than the first, and an empty statement in a batch or
  transaction refuses the whole request as a member. `ReturnConsumedCapacity`
  is listed with the rest rather than refused on its own: on
  `BatchExecuteStatement` ahead of the statement list's length, and on
  `ExecuteTransaction` after an over-long `ClientRequestToken` and the
  statements (both orders captured against eu-west-2 and us-east-1). More
  than 25 statements in a batch is refused as a member too, where it used to
  give "Too many statements in BatchExecuteStatement"; its echo of the
  statements is us-east-1's, as eu-west-2 printed a hash in their place that
  can't be reproduced. A batch member's own errors follow
  `ReturnConsumedCapacity` (captured). Inferred rather than captured: an empty
  transaction, or one of more than 100 statements, listed with the token and
  the statements rather than answering after them. The MCP `execute_partiql`, `batch_execute_partiql`
  and `execute_transaction_partiql` tools list a bad mode the same way.
- A transaction's list longer than DynamoDB allows is echoed as DynamoDB
  echoes it: `ExecuteTransaction`'s statements as `ParameterizedStatement(...)`
  and an empty list as `[]`, and the actions of `TransactWriteItems` and
  `TransactGetItems` as `TransactWriteItem(...)` and `TransactGetItem(...)`,
  every field named, where they echoed nothing or Dynoxide's own debugging
  form. An attribute map in any of these echoes, and in `BatchWriteItem`'s,
  lists its entries in the order of a Java hash map sized to its entries, as
  DynamoDB's do, rather than by name: an item, a nested map or
  `ExpressionAttributeNames` of 2 to 6 entries is laid out over four or eight
  buckets, not sixteen. Entries that share a bucket are listed in name order,
  where DynamoDB keeps the order they were sent in. Captured against
  us-east-1, eu-west-1 and us-west-2 (eu-west-2 echoes no action list), the
  map sizes against us-east-1 and eu-west-2.
- A PartiQL WHERE clause's alternatives are held to 16,384 condition slots
  between them, where each alternative was already held to 4,096. Every slot is
  evaluated against every item read, and a clause of a few hundred operators
  could flatten to tens of thousands. The limit is Dynoxide's own, as DynamoDB
  does not flatten a clause; a clause past it is refused as too complex.
- A refused member echoed in a constraint message (`BatchWriteItem`'s and
  `BatchGetItem`'s request items, `BatchExecuteStatement`'s statements, and the
  action list `TransactWriteItems` and `TransactGetItems` echo when it holds
  more than 100) stops at 1 MiB and ends `...`. The Java form these echoes take runs to about
  twenty times the request, so a rejected request near the body limit built
  an error message of hundreds of megabytes. The limit is Dynoxide's own;
  what DynamoDB does with an echo that size has not been captured.
- A malformed `Expected` condition on `PutItem`, `UpdateItem` or `DeleteItem`
  is refused rather than ignored. 1.2.1 ran the write with no condition at
  all, so a guarded `DeleteItem` deleted the item. An unknown `ComparisonOperator` gets
  DynamoDB's "Invalid comparison operator" message, and `EQ` with an empty
  `AttributeValueList` its "Invalid number of argument(s)" message. Captured
  against eu-west-2 and us-east-1.
- The `Debug` form of a map `AttributeValue` writes its entries in key order,
  and the idempotency check on transactions sorts a map's keys itself rather
  than rely on serde_json to, so a build in which another crate turns on
  serde_json's `preserve_order` feature still replays a same-token retry of
  an identical request.
- PartiQL `begins_with` matches a binary attribute against a binary prefix by
  its bytes, and `NOT begins_with` keeps the rest. A binary prefix matched
  nothing and its negation everything. A string prefix still matches only a
  string value. Captured against eu-west-2 and us-east-1.

## [1.2.1] - 2026-09-20

### Security

- **`rmcp` moves to 2.2.0**, clearing GHSA-9pj6-vhgr-3mwh, GHSA-33f5-2c5q-wgwj
  and GHSA-9g45-5xwm-f3wc against the 1.x line. None of the three was reachable
  from a Dynoxide build: two cover client transports this crate never compiles,
  and the session-table leak sits behind rmcp's `stateful_mode`, which the MCP
  HTTP transport sets to `false`. 1.8.0 is the end of the 1.x line, so there was
  no backport to take. The MCP protocol version on the wire is unchanged.
- **`rustls` moves to 0.23.45** for RUSTSEC-2026-0285. It reaches the tree
  through dev-dependencies only and never shipped in a released artefact.

### Changed

- The crate is published to crates.io with Trusted Publishing. The release
  workflow exchanges a short-lived OIDC token for a publish token that expires
  after 30 minutes, so no long-lived registry token is stored on the repository.

## [1.2.0] - 2026-09-11

The crate moves to `dynoxide-rs` 2.0.0 because `ImportCommand` gained a
field. Everything else a user installs carries 1.2.0; see the version split
under Added.

### Behaviour changes

- **`hash` rules now use HMAC-SHA256 keyed on the salt. Every hashed value
  changes.** `SHA256(salt || value)` ran salt and value together as one byte
  string with no boundary between them, and inherited SHA-256's length
  extension. The value is tagged with its DynamoDB type, so the string `"123"`
  and the number `123` no longer share a pseudonym, and a map, list or set is
  hashed over a canonical encoding, so its pseudonym no longer depends on the
  order it was serialised in. A dataset anonymised by 1.1.0 will not join
  against one anonymised by this release: re-import both sides, and rotate the
  salt while you are there.
- **One value has one pseudonym however it is spelled.** `1`, `1.0` and
  `0.1e1` are one number to `hash`, to a seeded `fake` and to the consistency
  map, as they are one number to DynamoDB, and a duplicated set member no
  longer changes a set's pseudonym. The map keeps types apart, so `"42"` and
  `42` are separate entries, and a seeded `fake` on a map, list or set goes
  through the map rather than being treated as deterministic.
- **`dynoxide import` exits 3 when an original value reached the output.**
  That covers a rule that anonymised nothing, a key its template could not
  rebuild, a key the model never templated that still holds a replaced value,
  items matching no entity, keys of an index the model never names on a table
  whose model names an index it lacks, and values a `mask` kept whole. They
  are listed again at the end of the run, `--serve` and `--mcp` refuse to
  start on them, and `--accept-exposure` returns the exit code to 0.
  `ImportSummary` gains a `notices` field carrying every message with its
  concern, and an `exposures` field holding the messages of the ones that
  count.
- **`salt_env` and `seed_env` must be at least 16 bytes.** Generate one with
  `openssl rand -base64 24`. The salt is wiped from memory once the run is
  done with it, as the encryption key already was.
- **`fake` on a numeric attribute draws from the full 64-bit range** rather
  than four digits, so a few hundred items no longer collide.
- **A misspelt table name is an error.** A rule scoped to a table the schema
  file does not have, and a `--tables` name the export does not hold, are
  refused rather than skipped; either used to leave a table out of the output
  with a clean exit. `--tables` also applies to a flat export directory, where
  the filter was ignored before.
- **A rule path is read in full or refused.** `a[0]b` parsed as `a[0]` and
  rewrote the whole list element; it is now an error suggesting `a[0].b`.
- **An export file over the 50 GB limit fails the import** rather than ending
  quietly at the limit, and the cap applies to uncompressed files too. A line
  over 4 MB is refused without first being held in memory.

### Added

- `dynoxide import --data-model <onetable.json>` rebuilds keys from their
  OneTable templates after anonymisation, so `pk = "CUSTOMER#<email>"` and
  every index key built from `email` take the anonymised value and keep their
  prefix. A key is rewritten only where its template reproduces the value it
  arrived with; anything else is left alone and counted. Templates follow
  OneTable's forms, including dotted paths and `${name:length:pad}` padding.
  A model describes one table, so with rules a multi-table export needs
  `--tables` naming the one it describes
  ([#201](https://github.com/nubo-db/dynoxide/issues/201)).
- An import fails when the anonymisation breaks a join: one original key
  taken to two values, by two entities or by one entity across rows that
  shared a partition. Put the attribute in `[consistency] fields`, or use
  `hash`. A split sort key is reported rather than fatal, and `docs/import.md`
  lists what the check cannot see
  ([#202](https://github.com/nubo-db/dynoxide/issues/202)).
- `fake` rules take `seed_env`, naming a secret that makes the generated value
  a function of the original, so a fixture only changes where the source data
  changed. Holds for a fixed build and for scalar values; mixing seeded and
  unseeded rules on one consistency field is reported
  ([#203](https://github.com/nubo-db/dynoxide/issues/203)).
- A rule can name the `tables` it applies to. A rule scoped to tables a run
  leaves out with `--tables` is reported as not applied rather than as having
  anonymised nothing.
- Rules take `values` and `names` tables, in the shape of
  ExpressionAttributeValues and ExpressionAttributeNames, so a match can be
  scoped by key prefix or reach a reserved-word attribute. The rules file is
  validated before any data is read
  ([#200](https://github.com/nubo-db/dynoxide/issues/200)).
- `import --mcp` tells the agent what the import did. `get_database_info`
  returns the run's notices with their concern, and the server instructions
  say how many there were and whether an exposure was accepted with
  `--accept-exposure`. `docs/mcp.md` covers it.
- The crate version and the product version are separate streams. `VERSION`
  holds the product version and every installable artefact reports it;
  `Cargo.toml` holds the crate version. `cargo install dynoxide-rs --version`
  now selects the crate version. `docs/versioning.md` has the rules and
  `scripts/check-versions.sh` enforces them in CI.
- New warnings, counted where a count is possible: a rule that matched nothing
  or rewrote nothing; keys a template could not rebuild; values a `mask` kept
  whole; a rule that rewrites a key or index key directly with no data model;
  an item several entities' templates reproduce; one entity splitting its own
  sort key; a data model supplied with no rules.

### Changed

- Prefer `hash`, or a seeded `safe_email`, for an attribute a key is built
  from. The other `fake` generators repeat within a few hundred items, `mask`
  collides on shared tails, `redact` collapses every item onto one key and
  `null` cannot render a key at all. The up-front warning names the
  consequence per action.
- An import that rebuilds keys, or whose rules name a key attribute, maintains
  secondary indexes on write so an overwritten row leaves no stale index
  entry. Other imports keep the faster path.

#### Breaking (Rust API)

- `ImportCommand` gains a `data_model` field, so struct literals need it
  adding. This is why the crate is 2.0.0.

### Fixed

- `contains` against a number set compares numerically, as DynamoDB does, so
  `contains(tags, :n)` with `:n` as `1` matches a set holding `1.0`. The
  evaluator is shared, so this holds in a `FilterExpression` and a
  `ConditionExpression` alike, not only in an import rule.
- `safe_email` no longer collides at ordinary sizes: addresses carry a 64-bit
  derived suffix in the local part.
- `${name:length:pad}` matches OneTable's rendering for a multi-character pad,
  counting in UTF-16 units as JavaScript does.
- The check for a replaced value left inside a key finds it inside a redacted
  map or list, in another case, and behind any delimiter, and counts only a
  value a rule actually replaced.
- Under `--continue-on-error`, the last batch of a table is covered, and a
  batch that rolled back no longer counts towards the join check, the
  collision count or an exposure: only rows that reached the output do.
- `import --mcp` honours `--mcp-read-only`, as `--serve --mcp` already did.
- Local secondary indexes in the schema file reach the key rebuilder, which
  reports them rather than skipping them, along with any OneTable index the
  table lacks. An index whose hash key is a plain attribute keeps its sort key
  template, and a schema keyed on `PK`/`SK` parses its primary key templates.
- Overwritten rows are counted on the number the database stores, so `1` and
  `1.0` count as the one row they are.
- A rule `path` starting with `#` is rejected rather than silently matching
  nothing, and an empty salt variable is rejected rather than producing
  unsalted SHA-256. A salt or seed that is set but not valid UTF-8 is reported
  as such rather than as unset.
- Compression happens before the rename, so a failed compression leaves nothing
  at the output path.
- `docs/import.md` no longer shows `begins_with(pk, 'USER#')`, which the
  parser rejects; use the `values` table
  ([#200](https://github.com/nubo-db/dynoxide/issues/200)).
- Release pipeline: the container image is version-probed before push, the
  Homebrew formula's test block runs before the tap moves, the website waits on
  both npm packages, prereleases publish with a dist-tag and install through
  the Action, `npm/scripts/publish.sh` refuses a version and release URL that
  name different tags, the npm job checks out the tag it publishes, and a tag
  whose version is not full semver (`v1.2.0-rc..1`) is refused before anything
  is published rather than by npm afterwards.

## [1.1.0] - 2026-09-03

### Behaviour changes

- **`BatchGetItem` with an empty `RequestItems` map now answers the standard
  validation envelope** rather than a bespoke sentence: `1 validation error
  detected: Value at 'RequestItems' failed to satisfy constraint: Member must
  have length greater than or equal to 1`. AWS moved the operation onto that
  message in 32 of the 33 regions observed on 2026-09-02. `BatchWriteItem` has
  not followed and keeps `The requestItems parameter is required for
  BatchWriteItem`, so the two siblings answer differently on purpose.

## [1.0.0] - 2026-08-25

Every artefact moves to 1.0.0 together: the crate, the npm CLI wrapper and its
platform binaries, the browser engine, the container images and the MCP registry
entry. `docs/versioning.md` states what that number promises, what forces a
major, and how conformance fixes are versioned from here.

The browser engine drops its `-preview` suffix and joins the shared version. Its
conformance coverage is unchanged by that; `docs/versioning.md` names what the
suite does and does not exercise.

### Behaviour changes

Read this section before upgrading. This release corrects a large number of
divergences from DynamoDB, and a test that had come to depend on the old answer
will fail. Grouped by what you will actually experience.

**A write can now modify data it previously did not.** These three share one
cause: PartiQL `UPDATE` and `DELETE` evaluate their `WHERE` clause through the
same matcher as `SELECT`, so a change to predicate handling changes which rows a
write touches.

- A predicate on a set, list, map, binary or null attribute compares by value
  instead of never matching. A conditional write on any of those types could
  never fire before and now fires.
- A negated comparison keeps the rows its attribute is missing from. `NOT a='x'`
  skipped rows with no `a` and now matches them, so a write carrying that
  predicate reaches a wider row set.
- Parenthesised grouping and bare `NOT` now parse. `WHERE (a='1')` was a parse
  error, so a write carrying it did nothing; it now executes. Unlike the two
  above, the old behaviour was a visible error rather than a silent no-op.

**Requests that used to be accepted are now rejected**, matching DynamoDB. A
test sending one of these and expecting success fails immediately: the
`UpdateItem` item-size ceiling; the PartiQL 400KB item-size limit;
`ReturnConsumedCapacity` outside `INDEXES`, `TOTAL` and `NONE`; two
`BatchExecuteStatement` and `ExecuteTransaction` request shapes; five rejections
on index-qualified PartiQL `SELECT`; a `SELECT` in `BatchExecuteStatement` that
does not name the primary key or that names an index; ordering comparisons
against operands with no ordering; an index-qualified `SELECT` inside
`ExecuteTransaction`.

One runs the other way and is worth knowing: an ordering comparison against an
unorderable operand used to answer no rows and now rejects the statement, so a
conditional write of that shape fails visibly instead of silently doing nothing.

**Consumed capacity figures move.** Any test asserting exact `ConsumedCapacity`
values will need updating. Index writes are charged on the change to what the
index stores rather than on the finished item, LSI writes are charged at all,
table arms are sized on the larger of an item's before and after images,
transactional and PartiQL surfaces report per-index figures under `INDEXES`,
PartiQL reads are charged on rows walked rather than rows returned, and LSI
base-table reads are charged on bytes moved rather than a flat half unit.

**Results change without an error.** A PartiQL `SELECT` is served from the index
its `FROM` clause names, so sparse membership and projection now apply; an LSI
serves a projection naming an attribute it does not carry by reading the base
item, where it used to return rows of empty objects.

**Crashes became errors.** An unterminated quoted name and a deeply nested
statement are rejected rather than aborting the process, and `wasm-sqlite`
alongside the default features now fails with a message that explains itself.

Every individual change is listed in the sections below, and
`docs/compatibility-summary.md` carries the cumulative behaviour-change record.

### Added

- **Vector indexes and `SearchVectors`.** `CreateTable` and `UpdateTable` take vector index definitions, `DescribeTable` reports them, the item write paths maintain them, and `SearchVectors` returns the nearest entries to a query vector over `COSINE`, `EUCLIDEAN` or `DOT_PRODUCT`. A search can be scoped by a `SearchSchema` HASH attribute and filtered on `INLINE_FILTER` attributes, and reports `VectorSearchRequestBytes`; a write to a vector-indexed table reports a per-index `VectorIndexes` map under `INDEXES`. Available on the native build, the wasm build, and through the MCP tools, which gain a `search_vectors` tool. Scoring is exact brute-force KNN, so the top-k is the true top-k.

  An index added to a live table through `UpdateTable` walks a creation lifecycle rather than arriving ready: it walks the same four phases DynamoDB walks. While it allocates, the base table reports `UPDATING`, `Backfilling` reports `false`, and an `UpdateTable` that cancels the index is refused with the phase to retry in; then it backfills with the table back to `ACTIVE`, the index still `CREATING` and `Backfilling` `true`, where a cancel is accepted; then it reports `ACTIVE` while still refusing searches with `Cannot search backfilling vector index: <name>`; then it answers. A `DeleteTable` is refused for both creating phases. The one online index limit goes with it, and is per table rather than per call: a second index cannot start creating while the first still is, whether the two arrive in one `UpdateTable` or in separate ones. Only a delete of the creating index gets through, which is how a create is cancelled. That reproduces the shape DynamoDB has, including the trap that `ACTIVE` arrives before the index will answer, so a readiness check written against Dynoxide behaves the way it will against the real thing. The durations are not AWS's: the backfill is synchronous here and the window is tens of seconds rather than minutes. An index created as part of `CreateTable` is `ACTIVE` and searchable at once, on both. `docs/compatibility-summary.md` has the detail and a check that works against both.

- The `execute_partiql` MCP tool accepts `ConsistentRead`. Omitting it was harmless while the field only chose a rate; it now also decides whether a select qualified by a GSI is rejected, so an agent had no way to reach either behaviour.

- `BatchExecuteStatement` accepts `ReturnConsumedCapacity` and reports capacity, which it previously had no way to do at all. Per-table entries with index arms, aggregated across the batch. A failed statement is still charged the write it attempted, sized on the larger of the row already stored and the item it carried; a batch in which nothing succeeds reports no capacity, and a table whose statements all failed is omitted entirely. Captured against eu-west-2.

### Changed

- The declared MSRV is now 1.88, which is what the crate has actually needed since the vector index and PartiQL work landed. `rust-version` had read 1.85 since 0.9.5 with nothing verifying it, so the requirement moved while the declaration stayed put: let chains in the action layer and `rmcp`'s reach into `darling 0.23` both want 1.88, and building 1.0.0 on 1.85 would have failed. Raising the floor also unblocked the let-chain suggestions clippy had been suppressing against the old one, so the shipped tree collapses around a hundred nested conditionals into let chains across the action, expression, PartiQL, MCP and import paths. A CI job now compiles against whatever `rust-version` declares, so raising the floor has to be a deliberate edit.

- **Breaking (Rust API):** `storage_backend::StorageBackend` is sealed. It stays public and can still be named and used as a bound, which is what `Database<S>` and the wasm dispatch functions need, but only Dynoxide's own backends implement it. The trait's method set tracks what the engine can do rather than a stable interface, and vector index support alone added seven methods to it. Left open, each such addition would have been a major. `docs/versioning.md` carries the reasoning; unsealing is a minor if third-party backends ever earn their place.

- The wasm surface runs the same pre-deserialisation type checks as the HTTP server, so a mistyped field answers with the captured `SerializationException` on both rather than raw serde text on one. Affects every operation carrying such a check.

- **Breaking (behaviour):** numbers are sized the way DynamoDB sizes them, so consumed capacity moves. Captured byte-exact against eu-west-2 by bisecting the 400KB gate: a number costs one byte, plus `ceil(integer significant digits / 2)` and `ceil(fraction significant digits / 2)`, over the value with leading and trailing zeros trimmed. The old measure was wrong in both directions. It charged for zeros DynamoDB trims, so `0.0000001` was sized at 5 bytes rather than 2; it rounded the halving down where DynamoDB rounds up, so every number with an odd count of significant digits was a byte light; and it never charged for a minus sign, which costs a byte, so every negative number was light too. Both fed consumed capacity on every write, `table_stats`, the query and scan byte budgets, and index capacity, so those figures change. An item sitting on the 400KB boundary can flip either way with it.

- **Breaking (behaviour):** `UpdateItem` measures the limit the way DynamoDB does, which is not the way a put is measured. It applied the same ceiling to the finished item as `PutItem`, where DynamoDB leaves the key attributes out of the figure and charges a fixed amount per action: three bytes for the update, nineteen for each action that writes a value, two for each that clears one, and nothing for the value written, the attribute name, or the expression text. With a one-character key that puts an update's ceiling nineteen bytes below a put's, so an item can be reachable by `PutItem` and out of reach by `UpdateItem`. Updates in that band used to succeed and now fail. Two forms are charged less than DynamoDB charges them, so the engine still accepts a little more rather than less: assigning through a list index costs a byte more, and an arithmetic assignment such as `SET n = n + :one` costs fifty more. The legacy `AttributeUpdates` parameter is charged on the same shapes, inferred from the expression form rather than captured separately.

  The finished item is held to the 400KB limit as well, so the rule is `max(item, item - key attributes + action cost)`. Taking the key out never buys back more than the actions cost: once the key attributes reach that cost the item's own size binds, and the ceiling sits flat at 400KB however long the key gets. With a 20-byte key the two meet exactly. Measured across key lengths from 1 to 1,024 bytes, DynamoDB never accepts a finished item above 409,600.

- **Breaking (behaviour):** `TransactWriteItems` reports an oversized item as DynamoDB does, where both actions used to come back as a cancellation carrying the put wording. A put's size is knowable from the request, so it is now rejected up front with a top-level `ValidationException` before the transaction opens; an update's depends on the stored item, so it stays a `ValidationError` cancellation reason, now reading `Item size to update has exceeded the maximum allowed size`. Code matching on the error type for an oversized put in a transaction sees a `ValidationException` where it saw a `TransactionCanceledException`. A transacted update is measured flat against the resulting item, without the key exclusion and per-action cost the standalone `UpdateItem` carries, so an item `UpdateItem` refuses can still be written inside a transaction. Captured against eu-west-2.

- **Breaking (behaviour):** the PartiQL write surfaces hold the 400KB item-size limit, where they did not check it at all. `INSERT` and `UPDATE` computed an item's size, handed it to storage and never compared it to anything, so `ExecuteStatement`, `BatchExecuteStatement` and `ExecuteTransaction` would store an over-limit row and report its size in table statistics. Both are measured flat against the item, captured against eu-west-2 at a ceiling of 409,600, and report in DynamoDB's words: `Item size has exceeded the maximum allowed size` for an insert, `Item size to update has exceeded the maximum allowed size` for an update. A PartiQL update is not charged the key exclusion and per-action cost that the standalone `UpdateItem` carries, so the two surfaces genuinely differ on the same finished item. Statements that used to succeed now fail.

- **Breaking (behaviour):** the three PartiQL surfaces reject a `ReturnConsumedCapacity` outside `INDEXES`, `TOTAL` and `NONE`, as `GetItem`, `PutItem`, `UpdateItem`, `DeleteItem`, `Query` and `Scan` already did. They derived their requests rather than validating them, so a typo was read as `NONE` and reported nothing. It now also decides whether a write sizes its indexes, so the same typo quietly skipped that too. A request carrying an unrecognised value used to succeed and now fails.

- **Breaking (behaviour):** `BatchExecuteStatement` and `ExecuteTransaction` now reject two request shapes they used to accept, matching DynamoDB. A batch or transaction may not mix reads and writes, and may not name the same item twice, reads included. Both are rejected up front with a top-level `ValidationException` before any statement runs; a request that previously succeeded in either shape now fails. An unparseable member is unaffected and still reports against itself while the rest of the batch runs. Captured against eu-west-2.

  The four checks cost about 7% on a 25-statement `BatchExecuteStatement`, measured against `958e340`.

#### Breaking (Rust API)

The wire API and the CLI, server and MCP surfaces are unaffected by all of these.

- `StorageBackend` gained seven required methods for vector indexes: `create_vector_table`, `drop_vector_table`, `update_vector_index_definitions`, `insert_vector_items`, `delete_vector_item`, `query_vector_candidates` and `vector_items_for_keys`. `VectorItemRow` and `VectorCandidateRow` are new. A backend outside the crate must add all seven.
- `types::ConsumedCapacity` gained `vector_indexes`, and `actions::index_capacity::WriteCapacity` and `TableCapacity` each gained `vector_bytes`. A struct literal needs `..Default::default()` or the existing constructor.
- `partiql::parser::Statement` variants are `#[non_exhaustive]`, and `Select`, `Update` and `Delete` carry `index_name`. A downstream `match` needs a `..`.
- `partiql::parser::WhereClause` is `#[non_exhaustive]` and carries `wrote_or`.
- `partiql::parser::WhereCondition` is `#[non_exhaustive]` and gained a `NotComparison` variant.
- `actions::batch_execute_statement::BatchStatementRequest` is `#[non_exhaustive]`. Build it from `Default` and assign, or deserialise it.
- `actions::describe_table::execute`, `delete_table::execute`, `update_table::execute` and `search_vectors::execute` take a further `&actions::vector_lifecycle::VectorIndexLifecycle`, which is where the vector index creation lifecycle lives. `Database` owns one and passes its own; a caller driving the actions directly can construct one with `VectorIndexLifecycle::new()`.
- `wasm_api::DispatchContext::new` takes a `&VectorIndexLifecycle` alongside the token caches, so a dispatch reports and enforces the lifecycle the way the native surfaces do.
- `Database::memory_with_clock` is new: an in-memory engine reading time from a caller-supplied `Clock`, so a test outside the crate can drive the vector index creation window without waiting on it. The window's two thresholds are `actions::vector_lifecycle::ACTIVE_AFTER_SECS` and `SEARCHABLE_AFTER_SECS`.
- `partiql::executor::statement_target` is removed. Use `statement_target_in`, which takes a table the caller has already resolved.
- `partiql::executor::execute_page` takes three further arguments: `consistent_read`, `capacity_mode` and an optional `resolved` table.
- `partiql::parser::parse` returns `Result<Statement, ParseError>` rather than `Result<Statement, String>`.
- `WASM_PREVIEW` is renamed `WASM_BACKEND`. It named a maturity level on a build that is no longer a preview, and 1.0.0 freezes the constant into the version contract, so renaming it later would have cost a major. The value and meaning are unchanged: `true` under `wasm-sqlite`, `false` otherwise.
- `partiql::parser::WhereClause::from_conditions` and `from_groups` are removed. Use `from_groups_written`, which also takes whether the clause as written joined anything with `OR`.
- `partiql::parser::CompOp` is a re-export of `expressions::condition::CompOp` rather than its own enum.


### Fixed

- The write paths no longer disagree about the 400KB item-size limit ([#187](https://github.com/nubo-db/dynoxide/issues/187)). A number was sized by counting the digit characters of whatever string it held, and storage expands scientific notation, so the same item measured one size as it arrived and another once stored. `PutItem` checked the limit before that expansion and the other three after it, which is how an item of 8000 attributes holding `N "1E125"` passed `PutItem`, was refused by `BatchWriteItem`, and was then recorded at 552,004 bytes against a 409,600 limit. The recorded size feeds table statistics and the `ItemCollectionMetrics` estimate. Sizing a number by its significant digits makes the figure survive storage, so where each path checks no longer matters. The surfaces that measure differently on purpose, and the two that were not checking at all, are covered in the behaviour changes above.

- `ConsumedCapacity` under `INDEXES` charges index writes on the change to what an index stores, not on the item the write leaves behind ([#176](https://github.com/nubo-db/dynoxide/issues/176)). Each index used to be charged a unit whenever the finished item belonged to it, which is right for a plain insert and wrong for most else:

  - LSI writes are charged. The `LocalSecondaryIndexes` arm never appeared before, and its units never reached the total.
  - An identical overwrite is free, and a write outside a GSI's projection no longer charges that GSI.
  - Moving an index key costs two writes; removing one costs a single delete.
  - `DeleteItem` charges an index only when the deleted item was in it.

  Units are sized on the projected index entry rather than the base item: an insert or delete costs its own image, an in-place update the larger of the two, and a key move both halves rounded separately. `BatchWriteItem` inherits all of it. Two of the old figures over-reported rather than under-reported, so any downstream correction for the old numbers needs removing. Captured against eu-west-2.

- `PutItem`, `UpdateItem` and `BatchWriteItem` size the table arm on the larger of the item's before and after images, matching DynamoDB. They used to size it on the finished item, so shrinking a 3KB item to 100B reported one unit against DynamoDB's three. Items under 1KB are unaffected, and `DeleteItem` already sized on the old image.

- `PutItem` sizes the item after normalising it rather than as it arrived. Normalising expands scientific notation, so an item carrying `1E100` grows on the way to storage; the table arm was measuring the request and the stored size was recording it, while the same item read back measured larger. The same write reported one figure as an insert and another as an overwrite, and disagreed with `BatchWriteItem`, which already sized after normalising.

- An overwrite that reorders a set's members is free, as it is on DynamoDB. Sets are unordered, so re-listing the same members leaves an index's stored view alone, but they are held in order internally and the comparison read that as a change, charging every index projecting the set.

- Enabling `wasm-sqlite` alongside the default features now fails with a message that says so. Cargo adds the default features to whatever a manifest lists, so `dynoxide-rs = { version = "0.13", features = ["wasm-sqlite"] }` also enabled the native backend and the CLI, and the build stopped on three type errors naming neither the feature nor the conflict. The combination was never valid and still is not; what was missing was the diagnosis. Enable the wasm backend with `default-features = false`.

- `TransactWriteItems`, `ExecuteStatement`, `ExecuteTransaction` and `BatchExecuteStatement` report per-index `ConsumedCapacity` under `INDEXES`, where they used to report a `Table` arm and nothing else ([#178](https://github.com/nubo-db/dynoxide/issues/178)). The transactional 2x factor applies to the base table arm alone: an index arm inside a transaction costs what the same write costs outside one. Index units fold into the total, so totals grow on an indexed table under `TOTAL` as well.

- The transactional table arm is sized on the larger of the item's before and after images rather than on the request payload. `Delete` and `ConditionCheck` carry a key and no item, so both used to be sized on the key: deleting a 3KB item reported 2 units against DynamoDB's 6. Invisible below 1KB. A `ConditionCheck` writes nothing and is still charged on the image it read.

- A same-token `TransactWriteItems` or `ExecuteTransaction` replay is charged against the images the first call was sized on, at 4KB read granularity. It used to recompute from the request, which carries no item for a `Delete` or a `ConditionCheck`, so a replayed delete of a 9KB item reported 2 against DynamoDB's 6.

- A PartiQL `SELECT` is served from the index its `FROM` clause names ([#179](https://github.com/nubo-db/dynoxide/issues/179)). `SELECT * FROM "table"."index"` used to discard the index and scan the base table, so it returned items the index does not contain and a name matching no index quietly succeeded. The qualifier tokenises as three tokens and the table name parser took one, which left the rest for the next clause to parse against, so the `WHERE` went with it. That single mis-parse cost `UPDATE` its `SET` clause and made `DELETE` report requiring a `WHERE` clause it plainly had.

  The read now follows the index: sparse membership excludes items the index does not hold, and a `KEYS_ONLY` or `INCLUDE` projection returns what it projects and no more. Capacity lands on the index arm with the table arm at zero, matching `Query` and `Scan`. Continuation tokens carry the base table key, so rows sharing an index key are no longer skipped, and a token is bound to the index that minted it.

  Five rejections come with it, each with DynamoDB's own wording: an unknown index name, a `FROM` path of more than two components, an empty path component, a strongly consistent read of a GSI, and a qualifier on a write statement. A GSI rejects a projection naming an attribute it does not carry; either kind rejects a filter on one, but only when the read is keyed on the index partition key, because an unkeyed read is a scan and a scan matches nothing. Captured against eu-west-2.

- A PartiQL predicate on a set, list, map, binary or null attribute compares by value instead of never matching ([#186](https://github.com/nubo-db/dynoxide/issues/186)). PartiQL carried its own comparison covering strings, numbers and booleans, and answered every other type from a catch-all returning false for `=` and true for `<>`. The same code gates `UPDATE` and `DELETE`, so a write conditioned on any of those types could never fire. Sets compare without regard to order, lists in order, maps on their key set. PartiQL now shares the condition-expression engine's comparison rather than carrying a second copy of it. Captured against eu-west-2: the two surfaces agree on every type.

- An unterminated quoted name is rejected instead of panicking the parser. `SELECT * FROM "` sliced a one-character string from index 1, which panics, and the release profile aborts on panic, so a single malformed statement took the process down. Predates the index qualifier, which added a second way to reach it.

- `BatchStatementRequest` carries `ConsistentRead` ([#183](https://github.com/nubo-db/dynoxide/issues/183)) and `ReturnValuesOnConditionCheckFailure` ([#184](https://github.com/nubo-db/dynoxide/issues/184)). Both were absent, so a member setting either was parsed as though it had not.

  `ConsistentRead` is per member and sets the rate that member's read is charged at: a keyed batch `SELECT` costs 0.5 without it and 1 with it, and a batch mixing the two sums both rates. It does not change which rows come back.

  `ReturnValuesOnConditionCheckFailure` is accepted and inert, which is what DynamoDB does with it. A member whose condition fails returns the same response whether it is `ALL_OLD`, `NONE` or absent, and never carries the item; the same option on a `TransactWriteItems` `ConditionCheck` does return it, which is what rules out a bad measurement. The field is deserialised so a client setting it meets a field dynoxide knows rather than one it drops. Captured against eu-west-2.

- A `SELECT` inside `BatchExecuteStatement` must name the table's primary key, and may not name an index. Both shapes were accepted and served; DynamoDB rejects each against that member while the rest of the batch runs, with the same message. An index-qualified batch read is therefore unreachable even when it does name the key.

- A batch member whose statement ran and failed echoes its table, where one rejected before it ran does not. `ConditionalCheckFailed` and `DuplicateItem` carry `TableName` and a `ValidationError` does not, which is what an invalid `RETURNING` variant is.

- Parenthesised grouping and `NOT` work in a `WHERE` clause. Both were documented as supported and neither was: the clause parser was a flat OR of ANDs, so even `WHERE (a='1')` was a parse error, and `NOT` was recognised only inside `NOT EXISTS` and `NOT BEGINS_WITH`. `AND` binds tighter than `OR`, and a `NOT` over a group is applied by De Morgan. A clause whose flattened form exceeds 256 alternatives is rejected as too complex rather than expanded.

- An ordering comparison rejects an operand whose type has no ordering. DynamoDB orders `S`, `N` and `B`, and rejects `<`, `<=`, `>`, `>=` and `BETWEEN` against anything else before it resolves the table; dynoxide answered no rows. `=` and `<>` are unaffected, being defined for every type. Captured against eu-west-2.

- An index-qualified `SELECT` inside `ExecuteTransaction` is rejected, as it is on DynamoDB, rather than served and charged to the base table arm.

- A PartiQL read is charged on the rows it walked rather than the rows it handed back. DynamoDB sizes a read before the `WHERE` clause and before the projection, so a `SELECT` matching one row costs what one matching every row costs, and naming one attribute costs what naming all of them costs. `Query` and `Scan` already did this; the PartiQL executor summed the rows it was about to return, so any filtered or projected statement under-reported. Captured against eu-west-2.

- A statement nested deeper than the parser can walk is rejected rather than taking the process with it. Around 250 nested parentheses in a `WHERE` clause, or a few thousand leading `NOT`s, overflowed the stack, and the release profile aborts on panic, so a statement of about a kilobyte was enough to stop the host. Nested list and map literals reached the same end by a second route. Both descents now carry a depth budget and reject past it, as an over-complex clause already was.

- A negated comparison keeps the rows its attribute is missing from. `NOT a='x'` answered on rows holding an `a` and skipped the rest, because negation flipped the operator and `<>` is false on a missing path, while `NOT CONTAINS` wrapped instead and kept them. The two disagreed with each other on the same data. Negation now wraps in every form, so a row the comparison cannot answer for is a row the negation matches.

- A `SELECT` inside `BatchExecuteStatement` naming a table that does not exist reports the missing table. It reported that the statement must specify a primary key in the where clause, which it had, because the check that reads a member's target cannot tell a missing key from a missing table and only the reads went through it. The same batch reported a missing table correctly for a write and misleadingly for a read.

- An LSI read that reaches back to the base table is charged on the bytes each base read moved, not a flat half unit apiece. The flat figure came from one capture of three small rows and holds up to 4KB. Captured again across item sizes: the same three rows at 9KB each cost 4.5 rather than 1.5, and 9 under `ConsistentRead`. A `SELECT *` against an `INCLUDE` index does not reach back at all, and did not before.

- Two pieces of repeated work on the write and batch paths are gone. Index writes were sized on every write, and `ReturnConsumedCapacity` defaults to `NONE`, where the response builders discard the figure, so a default write projected the old image of every index for nobody. An overwrite against a table with two indexes now builds two projected entries rather than four. Separately, a batch resolved each statement's table metadata and parsed its key schema twice, and a failing statement a third time; both are per-table facts, so a batch resolves each table once however many statements it carries. A 25-statement batch goes from 51 metadata loads and 51 key schema parses to one of each, which matters most on the wasm backend, where every load crosses the bridge to a JS worker and nothing caches the result.

- An LSI serves a projection naming an attribute it does not carry by reading the base item, which is what DynamoDB does and a GSI cannot. dynoxide returned rows of empty objects. The base reads land on the table arm at read granularity apiece, so three rows served this way report total 2, table 1.5, lsi 0.5.

## [0.13.0] - 2026-07-30

### Added

- PartiQL now works in the browser. The wasm engine serves `ExecuteStatement`, `BatchExecuteStatement` and `ExecuteTransaction`, where it previously answered all three with a 501. Behaviour matches the native build statement for statement, including the `RETURNING` projections, the per-statement error codes `BatchExecuteStatement` reports, and `ClientRequestToken` idempotency on `ExecuteTransaction`. The engine's advertised capability list grows from 14 operations to 17; `CONTRACT_VERSION` is unchanged at 1, since adding an operation is additive, so a pinned client keeps working. The engine bundle grows by about 143 KB raw and 53 KB gzipped, which is the parser and executor now being reachable from the wasm entry points.

### Changed

- **Breaking (Rust API):** `wasm_api::dispatch` and `wasm_api::dispatch_http` take a `DispatchContext`, which borrows the idempotency caches a `ClientRequestToken` needs. Both are behind the `wasm-sqlite` feature, so a native library consumer is unaffected, and the `#[wasm_bindgen]` surface the npm package calls (`open`, `execute`, `dispatchHttp`, `capabilities`, `contract_version`) is unchanged. Callers of `dispatch` build a context from the new public `TokenCaches`. This is separate from `CONTRACT_VERSION`, which does not move.
- The wasm build's documentation no longer describes it as unverified. The preview label stays, and now rests on what remains unimplemented - `TransactWriteItems`, streams, tags and TTL - rather than on an absence of test data.

### Fixed

- PartiQL `SELECT` on `ExecuteStatement` now paginates: `NextToken` is honoured and returned, and `Limit` bounds the rows evaluated rather than the rows matched, matching DynamoDB and the existing Query and Scan semantics. A filtered `SELECT` with a `Limit` can therefore return fewer rows than before for the identical request, and a page can come back short or empty while still carrying a `NextToken`, so callers should follow the token rather than treat a short page as the end of the result. A `SELECT` bound to a partition key now reads in ascending sort-key order, and its sort-key conditions are pushed into the read, so `Limit` paces against rows in the key-condition range rather than the whole partition; a condition a key condition cannot express falls back to the partition-wide read and filters as before. A `NextToken` is now rejected when replayed against a different statement or different `Parameters`, not just a different table, where it previously resumed the walk and silently skipped rows; the mismatch carries DynamoDB's `NextToken does not match request` message (captured eu-west-2) while an undecodable token keeps `Invalid NextToken`. `Limit: 0` is rejected with the message DynamoDB's ExecuteStatement returns (the Scan-shaped wording, also captured); it previously read nothing and returned no token, making a paginated walk look complete.
- PartiQL `SELECT COUNT(*)` is removed. It was a dynoxide-only extension: real DynamoDB rejects the projection outright, so a statement that worked locally broke in production. A `COUNT(...)` projection now returns DynamoDB's exact `ValidationException`, the bare `Unexpected path component` message with the 1-based position of the `COUNT` token (captured eu-west-2), fired before the table-existence check, on `ExecuteStatement`, `BatchExecuteStatement` and `ExecuteTransaction` alike. Note this removes a previously shipped dynoxide feature rather than fixing it in place; there is no replacement, matching DynamoDB, where counting means paging the rows yourself or using Query/Scan with `Select: COUNT`.
- The wasm engine refuses a `CreateTable` carrying an enabled `StreamSpecification` or `Tags`, and an `UpdateTable` carrying a `StreamSpecification`, before creating or changing anything, with the same typed `UnsupportedOperation` envelope and 501 status the unimplemented operations use. Previously the table was created first and the stream or tag step then failed with a 500, so an AWS SDK retried the error and surfaced `ResourceInUseException` for the half-created table; the conformance suite's streams probe scored that as a failure where it now correctly records a skip. Every backend capability refusal (`BackendError::Unsupported`) now maps to this envelope rather than to a 500 `InternalServerError`, so a client - and an SDK retry policy - can tell a scope gap from a server fault.

## [0.12.0] - 2026-07-24

### Changed

- **Breaking (Rust API):** the public `partiql::parser::Statement` enum gained a `returning` field on its `Update` and `Delete` variants, and both variants are now `#[non_exhaustive]`; the public `actions::batch_execute_statement::BatchStatementResponse` struct gained a `table_name` field and is now `#[non_exhaustive]` too. Library consumers that construct or exhaustively match these types must add `..`. This is a source-breaking change for the crate's public API, so the next release is a minor bump (0.12.0). The DynamoDB wire API and the CLI/server/MCP surfaces are unaffected.

### Added

- PartiQL now honours the `RETURNING` clause on `ExecuteStatement`, where dynoxide previously parsed the statement but silently dropped the clause. `DELETE ... RETURNING ALL OLD *` returns the deleted item in `Items` (a present but empty `Items` array on a missing target, matching DynamoDB rather than the classic `DeleteItem` path), and `UPDATE ... RETURNING <ALL|MODIFIED> <OLD|NEW> *` returns the matching projection of the item; the `MODIFIED` variants return only the changed paths (a nested `SET a.b` returns just the changed leaf, not the whole `a` attribute), exclude the primary key, and return an empty `Items` array when nothing was projected. `BatchExecuteStatement` honours a member's `RETURNING` clause; `ExecuteTransaction` rejects one with a top-level `ValidationException`. The `RETURNING` variants DynamoDB does not allow on `DELETE` (`MODIFIED OLD *`, `ALL NEW *`, `MODIFIED NEW *`) are rejected with its exact validation message instead of being ignored ([#137](https://github.com/nubo-db/dynoxide/issues/137)).
- **A test-only HTTP server for the wasm engine, `npm run wasm:serve`.** It exists so the conformance suite can reach the browser build over a socket. It is not a way to run dynoxide and is deliberately not distributed: not in the release binary, not on npm. To run dynoxide, use the native build. It drives the shipping `dist/` bundle in a headless Chromium it installs itself and serves DynamoDB JSON-1.0 on port 8003, with one browser page's worth of concurrency and no TLS. Each start is a fresh in-memory database. The engine gained a `dispatchHttp` worker op so the wire envelope is decided there instead of in the transport, and an operation the preview does not implement returns HTTP 501. See [docs/wasm.md](docs/wasm.md).
- `dynoxide serve` and `dynoxide` (no-subcommand) now accept a `--schema` flag, taking the same DynamoDB DescribeTable JSON format as `import --schema`. On startup, dynoxide creates each table defined in the file and skips any that already exist. This lets you pre-populate an empty database (in-memory or persistent) with the correct table structure without running an import first.

### Fixed

- `OnDemandThroughput` now follows real DynamoDB's semantics on every surface, captured against eu-west-2: CreateTable and UpdateTable both reject it when the effective billing mode is PROVISIONED (each operation with its own captured wording, naming the first present member, read checked first), members must be at least 1 (`-1` is valid only on UpdateTable, where it removes that ceiling), a partial UpdateTable object merges member-wise over the stored ceilings instead of replacing them, the UpdateTable response echoes the merge with `-1` kept verbatim while DescribeTable reports the post-removal state, and switching billing mode to PROVISIONED clears the stored ceilings. The billing gate fires before the range check on both operations, and an `OnDemandThroughput` object with no members is treated as absent: real DynamoDB accepts one at creation and returns `InternalFailure` for one on UpdateTable, which dynoxide deliberately replaces with its deterministic no-change validation error rather than emulating a 500. dynoxide previously stored whatever it was given, on any billing mode, and replaced wholesale on update ([#159](https://github.com/nubo-db/dynoxide/issues/159)).
- The MCP `describe_table` default view now includes `billing_mode`, `table_class` and the capacity settings for the mode the table is in (`provisioned_throughput` or `on_demand_throughput`), where it previously showed none of the table configuration fields and only the `raw: true` view carried them.
- The MCP `create_table` and `update_table` tools now accept `on_demand_throughput`, so the on-demand ceilings that HTTP and wasm could already set and round-trip are reachable over MCP too ([#157](https://github.com/nubo-db/dynoxide/issues/157)).
- The MCP `update_table` tool now accepts `billing_mode`, `provisioned_throughput` and `table_class`, so a table can be switched between PROVISIONED and PAY_PER_REQUEST or moved to STANDARD_INFREQUENT_ACCESS over MCP, as it already could over HTTP and wasm. The handler previously hardcoded all three to none, so the engine saw an empty update ([#156](https://github.com/nubo-db/dynoxide/issues/156)).
- The MCP `create_table` tool now accepts `billing_mode` and `provisioned_throughput`; it previously had neither, so every table created over MCP was PROVISIONED with default throughput. An invalid billing mode is now rejected with DynamoDB's enum validation message on every surface, not just over HTTP ([#154](https://github.com/nubo-db/dynoxide/issues/154)).
- `import --schema` and `serve --schema` no longer drop `BillingMode` and `TableClass` from a DescribeTable response. DescribeTable wraps both in summary objects (`BillingModeSummary`, `TableClassSummary`) that the rebuilt `CreateTableRequest` never read, so an on-demand table came back `PROVISIONED` and `STANDARD_INFREQUENT_ACCESS` came back `STANDARD`. The schema path now unwraps both summaries and, when the billing mode came from the summary, drops the zeroed `ProvisionedThroughput` blocks DescribeTable reports for an on-demand table and its GSIs, which CreateTable would otherwise reject as zero capacity units. A table's own DescribeTable output round-trips without degrading or failing, a provisioned table's capacity values survive intact, and a schema already in CreateTable shape passes through untouched, so an inconsistent one still fails validation exactly as it would on the CreateTable API ([#140](https://github.com/nubo-db/dynoxide/issues/140)).
- PutItem and UpdateItem validation errors now carry DynamoDB's `1 validation error detected: ` envelope on exactly the request-validation families real DynamoDB envelopes: empty and duplicate sets, `{"NULL": false}` in any position (item body, key or expression attribute values), expression syntax and oversize errors, redundant parentheses, the distinct-operand rule for `contains`, expression parameter misuse (`ExpressionAttributeValues` without an expression, mixing `Expected` with `ConditionExpression`), and invalid `ReturnValues`. Data-plane, structural and limit families stay bare, matching DynamoDB: key and index-key type mismatches, cannot-update-key, invalid document paths, references to missing attributes, empty-string key values, empty or multi-typed `AttributeValue` objects, and oversized items. dynoxide previously enveloped only its constraint-collection path and left the rest bare. The split is classified per family at the raising site, never by matching message text, so an attribute value that echoes a bare-family phrase cannot shed its envelope, and the message is identical on every surface: HTTP, wasm, MCP and the in-process Rust API, whose errors gain the prefix for these families. Deserialisation failures on the wasm and MCP surfaces now classify the same way the HTTP server does, instead of leaking an internal marker inside a mis-typed `SerializationException`. Read operations are unchanged and their expression errors stay bare. Confirmed against real DynamoDB in eu-west-2.
- PartiQL `UPDATE` now performs real list-index writes. `SET tags[0] = :v` updates the list element (appending when the index is at or beyond the end) and `REMOVE tags[0]` deletes it and shifts the rest, where dynoxide previously treated `tags[0]` as a literal map key so both the stored item and a `RETURNING MODIFIED` projection over it diverged from DynamoDB. A `RETURNING MODIFIED` projection over list-index paths now packs the changed elements into a dense list in ascending index order (`SET a[0], a[2]` yields `{a: [v0, v2]}`), matching DynamoDB.
- `BatchExecuteStatement` now echoes `TableName` on each successful member response, and a member that fails to parse now carries the short-form `ValidationError` code (matching a per-statement execution error) instead of the long-form `ValidationException`. Both match DynamoDB.
- PartiQL `UPDATE` on a non-existent key now fails with `ConditionalCheckFailedException` (`The conditional request failed`) and creates nothing, where dynoxide upserted the item. `UPDATE` is not an upsert: the target must already exist, matching DynamoDB.
- PartiQL parse errors now use DynamoDB's message wording: `Statement wasn't well formed, can't be processed: <detail>` (previously `... got error: ...`), and a statement that does not begin with a DML keyword reports `Expected data manipulation`. Applies to `ExecuteStatement`, `BatchExecuteStatement`, and `ExecuteTransaction`.
- A `{ "NULL": false }` attribute value is now rejected with the `ValidationException` real DynamoDB returns (`One or more parameter values were invalid: Null attribute value types must have the value of true`), where dynoxide normalised it to `{ "NULL": true }` and accepted it. The `NULL` member must be exactly `true`; this specific input flipped behaviour across AWS regions and has since settled on rejection everywhere. The fix covers the item body and the `DeleteItem` raw expression-value path, where the rejection had surfaced as a mis-typed `SerializationException` leaking an internal prefix rather than the plain `ValidationException`. Confirmed against real DynamoDB in eu-west-2 ([#145](https://github.com/nubo-db/dynoxide/issues/145)).
- `UpdateTable` adding a global secondary index now validates the index's key attributes against the request's own `AttributeDefinitions`, where dynoxide resolved them from the merged stored set and so accepted a new index keyed on an existing table attribute the request did not re-declare. DynamoDB requires a new index's key attributes to appear in the request itself and rejects the omission with `One or more parameter values were invalid: Some index key attributes are not defined in AttributeDefinitions`. An unused definition supplied in the delta is still dropped, and a redeclared attribute still keeps its stored type. Confirmed against real DynamoDB in eu-west-2 ([#144](https://github.com/nubo-db/dynoxide/issues/144)).
- An expression parameter over 4096 bytes is now rejected with DynamoDB's `Invalid <Type>Expression: Expression size has exceeded the maximum allowed size` message, where dynoxide parsed it regardless of length. The length is measured on the raw string as sent, before name and value substitution. The guard covers every expression surface, each carrying the surface-specific `Invalid <Type>Expression:` prefix: `UpdateExpression`, `ConditionExpression`, `FilterExpression` (Query and Scan), `ProjectionExpression`, and `KeyConditionExpression`; on the key-condition surface the size check runs before parsing, so an oversized key condition is rejected for size even when otherwise malformed. Confirmed against real DynamoDB in eu-west-2 ([#146](https://github.com/nubo-db/dynoxide/issues/146)).

## [0.11.4] - 2026-07-17

### Fixed

- Passing a top-level argument together with a subcommand is now a hard parse error, where the argument was silently ignored. The top-level `--host`, `--port`, `--db-path` and `--encryption-key-file` exist for the bare pre-subcommand form (`dynoxide --port 8000`) and only fed the no-subcommand path, so `dynoxide --db-path data.db serve` started an in-memory server, never created the file, and the data was gone on exit with nothing said about it; `dynoxide --port 8893 serve` listened on 8000. Combining one with `serve`, `mcp`, `import` or `healthcheck` now fails up front with clap's conflict error naming the offending option, and the same option after the subcommand keeps working as before ([#141](https://github.com/nubo-db/dynoxide/issues/141)).

## [0.11.3] - 2026-07-05

### Security

- On Windows, the HTTP and MCP listeners now bind with `SO_EXCLUSIVEADDRUSE`, closing a hole where another process running as the same user could take over either port with `SO_REUSEADDR` while dynoxide was serving. Restarting immediately after a clean shutdown still works; a regression test covers the rebind, and CI now runs the unit tests on Windows ([#23](https://github.com/nubo-db/dynoxide/issues/23)).

## [0.11.2] - 2026-07-02

### Fixed

- A `CreateTable` request whose `StreamSpecification` sets `StreamEnabled: false` but also supplies a `StreamViewType` is now rejected with the `ValidationException` real DynamoDB returns (`One or more parameter values were invalid: Table is being created with a stream disabled, UpdateViewType should not be specified`), where dynoxide accepted it. A view type only has meaning when the stream is enabled, so the two cannot be combined at table creation ([#115](https://github.com/nubo-db/dynoxide/issues/115)).
- A `CreateTable` global or local secondary index using `ProjectionType: INCLUDE` without a `NonKeyAttributes` list is now rejected with the `ValidationException` real DynamoDB returns (`One or more parameter values were invalid: ProjectionType is INCLUDE, but NonKeyAttributes is not specified`), where dynoxide accepted it and created the table. `INCLUDE` projects the index key attributes plus an explicit list, so the list is mandatory; the shared projection validator now requires it, closing the gap for both index types ([#116](https://github.com/nubo-db/dynoxide/issues/116)).
- `Query` and `Scan` now return DynamoDB's exact message when `Select: SPECIFIC_ATTRIBUTES` is given with no `ProjectionExpression` or `AttributesToGet`, where dynoxide rejected the request correctly but with its own wording. Both carried the same non-AWS string; the corrected phrase is `Must specify the AttributesToGet or ProjectionExpression when choosing to get SPECIFIC_ATTRIBUTES`, which `Query` wraps in the `1 validation error detected:` envelope and `Scan` returns bare, matching real DynamoDB ([#121](https://github.com/nubo-db/dynoxide/issues/121)).
- `TransactWriteItems` now reports top-level `ReadCapacityUnits` and `WriteCapacityUnits` in its `ConsumedCapacity`, where only the nested `Table` breakdown carried them. A transactional write reports write capacity (a standalone `ConditionCheck` costs 2 write units on its own table line under `INDEXES`), and a same-token idempotent replay now reports a recomputed transactional read cost, rounded at 4KB read granularity, rather than re-reporting the first call's write units relabelled as read. The two magnitudes diverge above 1KB (writes round at 1KB, reads at 4KB); for a ~1.5KB item the first call reports 4 write units and the replay 2 read units. The replay honours its own `ReturnConsumedCapacity` mode. Single-item operations are unchanged. Confirmed against real DynamoDB by the conformance suite.
- A `TransactWriteItems` call with a `ClientRequestToken` now holds the idempotency lock across the whole first call, closing a window where two concurrent same-token calls could both execute the transaction. The lock was previously released between the cache check and execution, so racing same-token calls each ran the transaction; the second now waits and replays the first's result. Transactions without a token are unaffected.
- PartiQL `ExecuteTransaction` now honours `ClientRequestToken` idempotency, where it ignored the token and re-applied the statements on every call. A same-token, same-statements call within the 600-second window replays the stored result without re-executing (a same-token call with different statements returns `IdempotentParameterMismatchException`), using the same hold-the-lock-across-execute guard as `TransactWriteItems` so concurrent same-token calls serialise rather than double-apply. The cache is separate from the `TransactWriteItems` one, since idempotency is scoped per API operation. `ExecuteTransaction` also now reports transactional `ConsumedCapacity` split by statement kind (write capacity for a write set, read capacity for an all-`SELECT` read set, and read on a replay) at 2 units per statement, replacing a flat 1-unit-per-statement estimate with no read/write split. Confirmed against real DynamoDB by the conformance suite.
- `GetItem`, `Query`, `Scan`, `BatchGetItem`, and `TransactGetItems` now reject an invalid `ProjectionExpression` before any item is read, where dynoxide validated it lazily per row. Overlapping paths (`a` and `a.b`), duplicate paths (`a` and `a`), and undefined expression-attribute names are rejected with DynamoDB's `Invalid ProjectionExpression:` messages, so a lookup that matches nothing still rejects rather than returning an empty result. Confirmed against real DynamoDB in eu-west-2.
- A `ProjectionExpression` selecting several indices of one list now returns them compacted and in ascending index order, where dynoxide returned them in request order: `#l[2], #l[0]` on `[l0, l1, l2]` now yields `[l0, l2]`. Confirmed against real DynamoDB in eu-west-2.
- A `ProjectionExpression` naming two or more sub-attributes of the same list index now returns them merged into a single list element, where dynoxide split each path into its own element: `l[0].a, l[0].b` on `{ l: [ { a, b } ] }` returned `[ { a }, { b } ]` and now returns `[ { a, b } ]`. The merge holds at depth (nested maps and nested lists under one index), distinct indices still stay separate and compact to ascending order, and the fix reaches every projecting read through the shared reconstruction path (`GetItem`, `Query`, `Scan`, `BatchGetItem`, `TransactGetItems`). Confirmed against real DynamoDB in eu-west-2 ([#126](https://github.com/nubo-db/dynoxide/issues/126)).
- `Query` now accepts a `KeyConditionExpression` sort-key comparison with the value on the left (`:lo <= #sk`), treating it as the attribute-on-left form (`#sk >= :lo`) for each of `<`, `<=`, `>`, `>=`, where dynoxide rejected it. A nested or indexed path on a key attribute is now rejected with DynamoDB's message (`Invalid KeyConditionExpression: KeyConditionExpressions cannot have conditions on nested attributes`), replacing dynoxide's own wording. Confirmed against real DynamoDB in eu-west-2.
- `BatchGetItem` now rejects a request that uses an expression `ProjectionExpression` on one table's block and a non-expression `AttributesToGet` on another, where dynoxide accepted it. Real DynamoDB rejects the whole request even when each block is internally consistent. Confirmed against real DynamoDB in eu-west-2.
- `PutItem` and `UpdateItem` validation ordering now matches real DynamoDB: an empty or invalid `TableName` is reported on its own, before the `Return*` enum checks, where dynoxide aggregated them into one envelope. `UpdateItem` additionally stops at the first invalid enum (reporting `ReturnValues`), where `PutItem` continues to aggregate every invalid enum, matching each operation's own behaviour. Confirmed against real DynamoDB in eu-west-2.
- `UpdateTable` now merges the request's `AttributeDefinitions` into the table's existing set, where each call replaced the stored list with only the attributes it carried. DynamoDB treats these as a delta: adding a global secondary index only requires the new index's key attributes, so the table keys and prior indexes' attributes need not be re-declared. Adding two GSIs with delta-only attributes therefore dropped the table keys and the first index's attributes from `DescribeTable`, and a later `PutItem` failed index-key validation with `Index key attribute GSI1PK missing from AttributeDefinitions`. The definitions are now unioned by attribute name, preserving those declared earlier; a redeclared attribute keeps its existing type, matching real DynamoDB, which ignores a conflicting type in the delta rather than overwriting or rejecting it. `UpdateTable` now also keeps `AttributeDefinitions` equal to exactly the attributes used by the table key schema and the current index key schemas: deleting a GSI prunes its now-orphaned key attributes, and an entry supplied in the delta that is used by no key schema is dropped rather than stored (neither is an error). All verified against AWS in eu-west-2 ([#129](https://github.com/nubo-db/dynoxide/issues/129)).

## [0.11.1] - 2026-06-26

### Fixed

- A `ConditionExpression` comparing a Map (`M`) or List (`L`) attribute for equality now works, where `=` always reported not-equal and `<>` always equal regardless of the values. `compare_values` had no arm for document types, so every map or list comparison fell through to the not-equal default; it now compares them deeply - maps order-independently, lists element-wise in order - with nested numbers normalised as elsewhere. The same path backs `IN`, `BETWEEN`, and `contains` over document operands, so those are fixed too ([#103](https://github.com/nubo-db/dynoxide/issues/103)).
- `ExpressionAttributeValues` nested beyond DynamoDB's 32-level document limit are now rejected up front with the same `ValidationException` AWS returns, where before they were accepted and evaluated. The check runs on every path that takes expression values - PutItem, UpdateItem, DeleteItem, Query, Scan, and TransactWriteItems. The stored-item nesting check was also one level too lenient (it accepted a value AWS rejects) and carried a non-AWS message; both now match DynamoDB's limit and wording, confirmed against real AWS in eu-west-2 ([#110](https://github.com/nubo-db/dynoxide/issues/110)).
- Number-set equality in a condition or filter expression now compares at full precision, where it parsed each member to `f64` and so reported two sets differing only beyond ~15 significant digits as equal. It now uses the canonical numeric form, matching DynamoDB and the way number-set duplicates are already detected on write; the fix also covers number sets nested inside a map or list ([#111](https://github.com/nubo-db/dynoxide/issues/111)).
- A `Number` with a leading `+` on the mantissa (`+5`, `+1.5`, `+1e2`) is now accepted and stored normalised (`+5` reads back as `5`), matching real DynamoDB, where dynoxide rejected it with a `ValidationException`. The validator was reworked to accept exactly DynamoDB's numeric grammar, which also closes two pre-existing gaps in the same direction: malformed forms such as `1+2`, `1.2.3`, `+e2`, and a digitless exponent are now rejected, as is any surrounding or internal whitespace (`" 5"` was previously trimmed and accepted). The accept and reject boundary was verified against real DynamoDB ([#109](https://github.com/nubo-db/dynoxide/issues/109)).

## [0.11.0] - 2026-06-24

### Added

- `UpdateTable` on the wasm preview engine: add or delete a global secondary index, with existing rows backfilled into a newly added index, and change the simple table settings (provisioned throughput, billing mode, table class, on-demand throughput, deletion protection). A stream-specification change through `UpdateTable` stays unsupported, since streams remain a preview gap, and a newly added GSI is reported immediately `ACTIVE` rather than transitioning through `CREATING`.
- The wasm engine gained an operation-level `execute` API, and a new npm package, `@dynoxide/wasm-engine`, that ships it. The Worker answers a small versioned RPC - `open`, `execute`, `capabilities`, `contractVersion` - with `{id, op, payload}` in and `{id, ok, result|error}` out, and a bundled `EngineClient` owns the round trip so you deal in objects instead of hand-building postMessage envelopes. `npm run build:wasm` assembles the package: the Worker, the two `.wasm`, the `EngineClient`, and a `manifest.json` stamped with the engine and contract versions. Depend on that built package, not this repo's source. The client checks its `CONTRACT_VERSION` against the engine on boot and fails loudly if they differ, so a stale embed can't quietly mis-read a newer one. The package ships TypeScript types for the client. Still a preview: the wasm path isn't run against the conformance suite.

### Changed

- On the wasm backend, the per-write and per-delete secondary-index fan-out now crosses the JS bridge once per index type rather than once per index operation. Keeping a table's GSIs and LSIs in step with a write is a delete and a re-insert per index, each previously its own bridge crossing; a new `exec_script` primitive carries the whole ordered batch over in a single crossing, so an indexed `PutItem` or `DeleteItem` on a table with K GSIs and L LSIs drops from order K+L crossings to a constant two. Index contents and native behaviour are unchanged ([#85](https://github.com/nubo-db/dynoxide/issues/85)).
- The browser backend moved from `wa-sqlite` to the official [`@sqlite.org/sqlite-wasm`](https://github.com/sqlite/sqlite-wasm) engine, maintained by the SQLite team and versioned to track SQLite releases. The bridge now runs through the `sqlite3.oo1` API over the OPFS SAHPool VFS, which keeps the no-COOP/COEP guarantee that motivated the original VFS choice (it needs no `SharedArrayBuffer`). The `open`/`exec`/`query`/`close` contract is unchanged, so consumers of `@dynoxide/wasm-engine` need no code change. A busy database now recovers once the holder releases it rather than staying busy until reload, and the full 64-bit integer round-trip and the `fnv1a_hash` scalar are re-proven on the new engine ([#61](https://github.com/nubo-db/dynoxide/issues/61)). The shipped SQLite `.wasm` is larger than before (~845 KB against wa-sqlite's ~545 KB).

### Fixed

- An empty-binary key value now surfaces as a top-level `ValidationException` on every path, matching DynamoDB. Previously the lookup path (`GetItem`/`DeleteItem`/`UpdateItem`, batch, and a transact `Update`/`Delete`/`ConditionCheck` `Key`) returned the older `...were invalid:...` wording and, inside a transaction, a `ValidationError` cancellation reason rather than hoisting; the same cancellation-instead-of-hoist gap also affected an empty-binary table item key and an empty-binary secondary-index key in a transaction. This is the binary counterpart to the empty-string key fix [#98](https://github.com/nubo-db/dynoxide/issues/98); real DynamoDB returns the same top-level `...are not valid. ... empty binary value...` messages (table keys, and the put and update forms for secondary-index keys), confirmed identical across four regions.
- Inside a `TransactWriteItems`, an empty-string value in the lookup `Key` of an `Update`, `Delete`, or `ConditionCheck` was wrapped in a `TransactionCanceledException`; it now surfaces as a top-level `ValidationException`, matching DynamoDB and completing the empty-string key fix [#95](https://github.com/nubo-db/dynoxide/issues/95) made for the `Put` item key. Wrong-type and non-scalar lookup keys still cancel with a `ValidationError` reason, and the corrected empty-string message now also matches DynamoDB on the single-action `GetItem`/`DeleteItem`/`UpdateItem` and batch lookup paths ([#98](https://github.com/nubo-db/dynoxide/issues/98)).
- `BatchWriteItem` now reports a wrong-type or non-scalar table key in a put request with DynamoDB's generic `The provided key element does not match the schema`, rather than borrowing `PutItem`'s `Type mismatch for key ...` wording. Real DynamoDB collapses both cases to the schema error inside a batch. The empty-string table-key message and the secondary-index key messages already matched and are unchanged, and `PutItem` and the other put-shaped paths keep the specific type-mismatch message ([#97](https://github.com/nubo-db/dynoxide/issues/97)).
- `Query` and `Scan` now reject two `Select`/`ProjectionExpression` combinations that real DynamoDB rejects before reading any item, where dynoxide previously returned results: a `ProjectionExpression` with any `Select` other than `SPECIFIC_ATTRIBUTES` (such as `ALL_ATTRIBUTES`), and `Select: ALL_PROJECTED_ATTRIBUTES` without an `IndexName`. Both now return a `ValidationException` with DynamoDB's message ([#96](https://github.com/nubo-db/dynoxide/issues/96)).
- Inside a `TransactWriteItems`, a key (table or secondary index) carrying an empty string was wrapped in a `TransactionCanceledException`; it now surfaces as a top-level `ValidationException`, matching DynamoDB. Wrong-type and non-scalar key values still cancel with a `ValidationError` reason, so only the empty-string case changes. A non-scalar table key no longer fails as an internal error before the transaction runs, and an update that sets a secondary-index key to an empty string now returns DynamoDB's distinct update-path message rather than the put-shaped one ([#95](https://github.com/nubo-db/dynoxide/issues/95)).
- A write whose secondary-index (GSI or LSI) key attribute is the wrong type, a non-scalar, or an empty string is now rejected with a `ValidationException` matching DynamoDB's exact message, where before it was silently accepted (kept out of the index but still written to the base table). Validation runs on every write path - put, update, batch, transactional, PartiQL, and import. An update only re-checks an index key it actually changes, so an unrelated update to a row holding a pre-existing bad value still succeeds ([#92](https://github.com/nubo-db/dynoxide/issues/92)).
- A `Scan` or `Query` on a composite global secondary index no longer returns items that are missing the index sort key; they are now excluded from the index (sparse-index behaviour), matching DynamoDB. Index membership was gated on the partition key alone, so an item carrying the partition key but no sort key was written into the index at an empty sort-key position. Membership is now a single shared rule across both global and local secondary indexes, applied on every write path - put, update, batch, transactional, PartiQL, import, and GSI backfill - and it also excludes an item whose index key attribute is present but not a scalar. In-memory databases start fresh each run and are unaffected; only a file-backed database, or a snapshot taken from one, written by an older build carries stray index rows. They clear as each affected item is next written, and a persisted store can rebuild an index by dropping and re-adding it ([#91](https://github.com/nubo-db/dynoxide/issues/91)).
- `PutItem` and the other write paths now accept a `{"NULL": false}` attribute value and read it back as `{"NULL": true}`, where before they rejected it with `One or more parameter values were invalid: Null attribute value types must have the value of true`. The NULL member is typed as a plain boolean in the model, so `false` was valid input all along; AWS has dropped the server-side true-only rule and normalises `false` to `true` on read, and dynoxide now matches. A non-boolean NULL such as `{"NULL": "no"}` is still rejected as a type error ([#62](https://github.com/nubo-db/dynoxide/issues/62)).
- Hardened the wasm engine preview ahead of a stable `@dynoxide/wasm-engine` publish. A body-less operation such as `ListTables` now round-trips instead of failing as a `SerializationException` ([#65](https://github.com/nubo-db/dynoxide/issues/65)). OPFS open tells a busy database (another tab holding its lock) apart from one that is genuinely unavailable: the busy case surfaces a stable `com.dynoxide.wasm#OpfsUnavailable` error rather than silently forking to a separate in-memory store, while a private window or quota error still degrades to an ephemeral session. Re-opening opens the new database before closing the old, so a failed re-open leaves the working session intact, and closing a database releases its OPFS handles so the name is free for another tab ([#64](https://github.com/nubo-db/dynoxide/issues/64)). The bridge round-trips full 64-bit integers, and a cross-backend test pins the `fnv1a_hash` scalar the wasm and native backends share ([#61](https://github.com/nubo-db/dynoxide/issues/61)). A headless-browser CI job exercises the shipped bundle against the real wasm engine and OPFS on every PR ([#68](https://github.com/nubo-db/dynoxide/issues/68)).

## [0.10.0] - 2026-05-29

### Added

- A `StorageBackend` trait in the new `dynoxide::storage_backend` module, decoupling the data layer from a specific SQLite binding. The native rusqlite-backed `Storage` implements the trait, and the action handlers and `Database` now consume it (see Changed). The trait surface also carries a `clock()` accessor for the stream and TTL paths and batch-shaped `put_base_items` / `insert_gsi_items` methods that replaced the last two raw `Storage::conn()` escape hatches in the handlers.
- A `BackendError` enum returned by the trait surface, with an explicit `rusqlite::Error -> BackendError` mapping for the common failure modes (`NotADatabase`, locked / busy, constraint violations, I/O failures), plus an `Unsupported { capability }` variant for a capability a backend cannot serve (the wasm preview uses it for TTL). It is `#[non_exhaustive]` so future backends can add failure modes without a breaking change.
- A `Clock` capability on `Storage` so the trait surface does not assume `std::time`. Stream and TTL paths route their `created_at` and sweep timestamps through the clock; `SystemClock` is the default and `ManualClock` ships as a deterministic test helper. Other `std::time` call sites (idempotency cache, action-handler timestamps, snapshots) remain native-only and are unchanged.
- A `wasm-sqlite` cargo feature and a working WebAssembly backend. dynoxide compiles to `wasm32-unknown-unknown` and runs in the browser against [wa-sqlite](https://github.com/rhashimoto/wa-sqlite) (a WASM build of SQLite) over a wasm-bindgen bridge, persisting to OPFS. `WasmBridgeBackend` implements `StorageBackend`, and `WasmDatabase` (`Database<WasmBridgeBackend>`) exposes the handlers as `async fn` with no `block_on`. It covers create-table, put, get, delete, query, and scan over base tables and both index types (GSI and LSI), with index fan-out atomic with the base write. TTL returns `BackendError::Unsupported`; streams return a preview "not yet implemented" error pending a delivery design; `TransactWriteItems`, tags, table-setting updates, stats, and bulk import are preview placeholders. The native and wasm backends share one set of SQL builders (`storage_backend::sql_builders`), so both issue identical SQL.
- A self-contained browser build: `npm run build:wasm` (wasm-pack + esbuild) emits a `dist/` of three files - a bundled Web Worker plus the two `.wasm` assets (dynoxide ~550 KB, wa-sqlite ~545 KB; ~1.2 MB total). The engine runs in a Web Worker because wa-sqlite's OPFS persistence uses synchronous access handles, which browsers expose only in a Worker; pairing wa-sqlite's synchronous VFS (`AccessHandlePoolVFS`) with its non-async build needs no `SharedArrayBuffer`, and so **no cross-origin isolation (COOP/COEP)** - it drops onto ordinary static hosting. A build-visible `WASM_PREVIEW` constant (`true` under `wasm-sqlite`) marks the preview. The harness under `harness/` loads the same bundled Worker that ships, so a green harness means the shipping artefact works; it exercises CRUD, GSI query/scan, and error-envelope fidelity on OPFS. CI builds the `wasm32-unknown-unknown` target for both the `wasm-sqlite` and `wasm-harness` features on every PR, so the harness's use of `WasmDatabase` and the action types is type-checked too.
- Official Docker image. `docker run -p 8000:8000 ghcr.io/nubo-db/dynoxide` is a ~5 MB drop-in for `amazon/dynamodb-local` in containerised test suites: multi-arch (`linux/amd64` and `linux/arm64`), `FROM scratch`, published to GHCR on each release with Docker Hub and ECR Public mirrors pushed best-effort. The image ships a `HEALTHCHECK` backed by a new `dynoxide healthcheck` subcommand, so `docker ps` and Compose health gates report status without extra tooling ([#3](https://github.com/nubo-db/dynoxide/issues/3)).
- `SECURITY.md`, documenting the MCP HTTP transport's threat model: the bearer-token authentication it now requires, plus the Host and Origin allowlists that back it ([#27](https://github.com/nubo-db/dynoxide/issues/27)).
- MCP HTTP transport options: `--mcp-host`/`--host` to bind beyond loopback, `--mcp-allowed-host`/`--allowed-host` to accept additional `Host` headers by name, and `--mcp-no-auth`/`--no-auth` to disable authentication on loopback binds only. With a token set, these make the transport reachable from outside a container, unblocking the Docker MCP path ([#24](https://github.com/nubo-db/dynoxide/issues/24)).

### Changed

- `Database` is now generic over its storage backend: `Database<S>`, monomorphised, no `dyn`. The parameter defaults to the native rusqlite backend, so existing code that names `Database` is unaffected, and a new `NativeDatabase` alias names that default explicitly. The action handlers are now `async` and route through the `StorageBackend` trait. `NativeDatabase` keeps the historical synchronous public API: each method drives the handler future to completion with `block_on` (via `pollster`), and because the native backend's futures never suspend, that `block_on` never parks the thread, so it stays safe inside the tokio-based HTTP and MCP servers.
- `DynoxideError` is now `#[non_exhaustive]`. Match arms in downstream code must include a wildcard. Done now, while 0.10.0 is already a breaking release, so later variant additions stay non-breaking.
- **Breaking:** the MCP HTTP transport (`dynoxide mcp --http`, `dynoxide serve --mcp`) now requires bearer-token authentication on every request. On a loopback bind, dynoxide generates a token on first run, persists it to a per-user config file, and prints a client-config snippet; later runs reuse it silently. **Existing clients break until updated**: add `"headers": { "Authorization": "Bearer <token>" }` to your MCP client config. A non-loopback bind requires an explicit token via `--mcp-token`/`--token` or `DYNOXIDE_MCP_AUTH_TOKEN` and will not start without one. The stdio transport is unaffected ([#27](https://github.com/nubo-db/dynoxide/issues/27)).
- **Breaking (library API):** `dynoxide::mcp::serve_http` and `serve_http_with_shutdown` now take an `HttpOptions` struct (bind host, `AuthMode`, extra allowed hosts) in place of a bare `port: u16`. Embedders constructing the MCP HTTP server must build `HttpOptions` and choose an `AuthMode`.
- `rusqlite` is now an optional dependency behind the `native-sqlite` feature (on by default, so native builds are unchanged). The crate type-checks with rusqlite absent, which is the precondition for the wasm build. Cross-platform wall-clock paths (the idempotency cache, `created_at` stamps, and `SystemClock`) moved to `web-time` - `std::time` on native, the browser clock on wasm. The native binary now builds behind a `cli` marker feature (pulled in by `http-server`, `mcp-server`, and `import`), so it is skipped in backend-neutral builds such as `--features wasm-sqlite`. The `DynoxideError::SqliteError` variant is consequently `native-sqlite`-gated and absent on backend-neutral builds, which matters only for code that matches it by name on a wasm target.

### Fixed

- PartiQL `DELETE` and `UPDATE` now evaluate the non-key predicates in a `WHERE` clause instead of acting on the key alone. Before, the executor pulled the primary key out of the `WHERE` and ignored the rest, so `DELETE FROM "t" WHERE pk = 'a' AND NOT begins_with(name, 'x')` deleted the row even when `name` began with `x`, mutating a row the filter should have excluded (a data-correctness bug predating v0.9.5). The write paths now run the full condition against the fetched item, the same `matches_where` pass `SELECT` already uses: a present item whose non-key predicate is false raises `ConditionalCheckFailedException`, matching how AWS treats a PartiQL write whose condition fails, and a missing item stays a silent no-op ([#54](https://github.com/nubo-db/dynoxide/issues/54)).
- `DescribeTable` now returns a stable `TableId` instead of a freshly generated UUID on every call. The id is a random UUID assigned once at create time and persisted (a new `table_id` column, added to existing databases through the versioned schema migration and backfilled), so it stays the same across calls, `CreateTable` returns the same value, and a dropped-and-recreated table gets a new one, matching AWS ([#55](https://github.com/nubo-db/dynoxide/issues/55)).
- `UpdateItem` evaluates an `UpdateExpression` against the pre-update item image and accepts parenthesised arithmetic. `SET a = :v, b = a` now gives `b` the old value of `a` rather than the value assigned earlier in the same call, and `SET c = (c - :v)` parses and applies on the `BigDecimal` path instead of being rejected with `Expected operand in SET, got (` ([#35](https://github.com/nubo-db/dynoxide/issues/35)).
- `UpdateItem` `ReturnValues: UPDATED_NEW` matches AWS granularity. A nested `SET parent.child = :v` returns only the changed fragment `{parent: {M: {child}}}` instead of the whole `parent` map, and a REMOVE-only update omits `Attributes` entirely rather than returning an empty map ([#36](https://github.com/nubo-db/dynoxide/issues/36)).
- Paginating a `Query` over a GSI no longer drops items when several entries share the same index key and the base table has only a partition key. On a hash-only base table the continuation cursor lost its base-key component and stalled after the first page, the same defect [#38](https://github.com/nubo-db/dynoxide/issues/38) fixed for `Scan`; the `Query` path now carries the base partition key, so every tied item is returned across the paged walk ([#52](https://github.com/nubo-db/dynoxide/issues/52)).
- `TransactWriteItems`, `TransactGetItems` and PartiQL `ExecuteStatement` now report `ConsumedCapacity` the way AWS does. A transactional write charges 2 WCU per item and a transactional read 2 RCU per item including a missing one (each item rounded up before the 2x factor); the `TransactGetItems` `INDEXES` breakdown carries `Table.ReadCapacityUnits`; and `ExecuteStatement` returns the `ConsumedCapacity` block whenever `ReturnConsumedCapacity` is requested instead of omitting it ([#37](https://github.com/nubo-db/dynoxide/issues/37)).
- PartiQL `ExecuteStatement` accepts the bracket `IN [...]` list form, not just `IN (...)`, and evaluates `NOT begins_with(...)` as a negated predicate. `IS NOT MISSING` already evaluated; the gaps were the bracket list and the `NOT` function arm, which the same statement bundles together ([#40](https://github.com/nubo-db/dynoxide/issues/40)).
- `DescribeTable` now round-trips `OnDemandThroughput` and reports the full `SSEDescription` shape. A table created with `OnDemandThroughput` reports its `MaxReadRequestUnits` and `MaxWriteRequestUnits` back; the value lives in a new `on_demand_throughput` column added through the versioned schema migration, so existing on-disk databases pick it up on open. Server-side encryption enabled with the AWS-managed key now reports `SSEType: KMS` and a `KMSMasterKeyArn` alongside `Status: ENABLED`, where before it returned the status alone ([#44](https://github.com/nubo-db/dynoxide/issues/44)).
- `UpdateTable` now accepts a lone `TableClass` or `OnDemandThroughput` change instead of rejecting it with `At least one of ProvisionedThroughput, BillingMode, ... is required`. Both fields are validated (an unknown `TableClass` is a `ValidationException`) and persisted, so the change shows up on the next `DescribeTable` ([#45](https://github.com/nubo-db/dynoxide/issues/45)).
- `DeleteTable` on a table with deletion protection enabled now returns the exact AWS message, `Resource cannot be deleted as it is currently protected against deletion. Disable deletion protection first.`, in place of the ARN-prefixed wording dynoxide used before ([#46](https://github.com/nubo-db/dynoxide/issues/46)).
- `TransactGetItems` now omits `Item` from a response entry when a `ProjectionExpression` matches no attribute on an otherwise-present item, matching AWS. The projection always re-injects the table key, so the entry previously came back as a key-only object instead of being omitted ([#39](https://github.com/nubo-db/dynoxide/issues/39)).
- `BatchWriteItem` now rejects a `PutRequest` whose item is missing the table key with a 400 `ValidationException` rather than a 500 `InternalServerError`. The duplicate-key detection pass extracted keys before validating them; it now validates first, the same ordering the single-item write paths already use ([#39](https://github.com/nubo-db/dynoxide/issues/39)).
- Paginating a `Scan` over a GSI no longer drops items when several entries share the same index key and the base table has only a partition key. On a hash-only base table the continuation cursor lost its base-key component and stalled after the first page; it now carries the base partition key, so every tied item is returned across the paged walk ([#38](https://github.com/nubo-db/dynoxide/issues/38)).
- A single-item write (`PutItem`, `DeleteItem`, `UpdateItem`) and its GSI/LSI index fan-out now run in a single transaction. A failure partway through the fan-out rolls the whole write back rather than leaving a base row with a half-applied (torn) index. The same per-item atomicity now also covers `BatchWriteItem` (each write request) and the TTL sweep (each expired-item delete). This matches DynamoDB, where a single-item write does not half-apply to its indexes.
- Write paths now roll back on a failed `COMMIT` and surface a failed `ROLLBACK` rather than leaving the connection stuck mid-transaction, which would make the next write fail. Every write path shares one transaction helper for this.
- A client-facing `ValidationException` raised inside a backend method (the 50-tag limit in `set_tags`) keeps its 400 status across the `StorageBackend` boundary instead of collapsing to a 500.
- Tighter expression and scan validation, to match what real DynamoDB rejects
  (surfaced by the conformance suite). Dynoxide now turns away redundant
  parentheses like `((a = :b))` in condition, filter, and key-condition
  expressions; `contains(x, x)` with the same operand on both sides; and
  `begins_with` handed a number instead of a string or binary. These are
  rejected up front, before any items are scanned
  ([#31](https://github.com/nubo-db/dynoxide/issues/31)).
- `size()` now measures strings in UTF-16 code units rather than bytes, so
  values with emoji or accented characters report the length DynamoDB returns.
- A negative `Segment` on a parallel scan is now rejected rather than accepted.

### Notes

- Existing native code that names `Database` keeps working unchanged: the new generic parameter defaults to the rusqlite backend and the synchronous method signatures are identical. The one deliberate behaviour change is index fan-out atomicity (see Fixed); it is more DynamoDB-correct, and the conformance suite still passes. Tests, conformance, and benchmarks pass against the same observable surface as before.
- Building dynoxide for `wasm32-unknown-unknown` is now supported via the `wasm-sqlite` feature (see Added). The wasm backend is a preview: it is not run against the conformance suite that covers the native build, so its correctness rests on its own CRUD/query/scan/GSI/LSI tests for now. The engine runs in a Web Worker (OPFS's synchronous file handles are Worker-only) and needs no cross-origin isolation, so it works on ordinary static hosting.

## [0.9.13] - 2026-05-11

### Security

- Close a DNS rebinding vulnerability in the MCP HTTP transport
  ([GHSA-89vp-x53w-74fx](https://github.com/modelcontextprotocol/rust-sdk/security/advisories/GHSA-89vp-x53w-74fx) /
  [CVE-2026-42559](https://www.cve.org/CVERecord?id=CVE-2026-42559)) by upgrading `rmcp`
  from 1.1.1 to 1.6.0 in both lockfiles. A malicious page could make the
  user's browser send requests to a loopback MCP server with a non-loopback
  `Host` header, which the server would then process. Affects 0.9.3 to 0.9.12.
  Users running `dynoxide mcp --http` or `dynoxide serve --mcp` should
  upgrade; stdio transport is unaffected.

- Close a related cross-origin CSRF gap: a page could `fetch` the loopback
  endpoint with `mode: 'no-cors'`, and the Host check would pass while the
  Origin header went unchecked. Affected write tools: `put_item`,
  `update_item`, `delete_item`, `create_table`, and `batch_write_item`.
  Fixed by setting an explicit Host and Origin allowlist on
  `StreamableHttpServerConfig`. Native MCP clients (Claude Code, Cursor,
  the dynoxide CLI) don't send an Origin header and are unaffected.

## [0.9.12] - 2026-05-04

### Fixed

- Unix: port releases immediately after `dynoxide serve` shuts down. The listener used to skip `SO_REUSEADDR`, leaving leftover `TIME_WAIT` sockets from connected clients to block restart for ~60s. Live-listener conflict detection is unaffected: `SO_REUSEADDR` only bypasses `TIME_WAIT`, not active sockets.

  Windows: unchanged. `SO_REUSEADDR` lets another process hijack an active bind there, so we leave it off.

## [0.9.11] - 2026-05-04

### Fixed

- `dynoxide serve --mcp` now exits cleanly on Ctrl+C when an MCP client (Claude Code, Cursor) is holding a connection open. The MCP server's graceful-shutdown drain used to wait for those connections forever, hanging the process until something SIGKILLed it ([#22](https://github.com/nubo-db/dynoxide/issues/22))

### Security

- Refresh `Cargo.lock` for the dependabot patches reachable within MSRV: `aws-lc-sys` 0.37.1 to 0.40.0 (5 high-severity AWS-LC issues), `openssl` 0.10.75 to 0.10.79 (5 buffer-overflow advisories), `rand` 0.8.5 to 0.8.6. Remaining `rustls-webpki` / `time` / `aws-sdk-dynamodb` alerts are dev-dependency only (test-suite AWS SDK chain, not the production binary) and stay pinned by MSRV 1.85 until v0.10.0

## [0.9.10] - 2026-04-27

### Fixed

- 16 places where dynoxide's error strings drifted from real AWS DynamoDB. Mostly small things you only notice when you assert the message: `tableName` length validation is now per-operation (1 char on read/write, 3 stays on `CreateTable`), `Select` enum order matches AWS rather than alphabetical, `Query` vs `Scan` `Limit=0` messages are different on purpose now, batch/transact empty and oversize requests use the standard validation envelope, and `UpdateExpression`/`ProjectionExpression` syntax errors include the AWS `near: "..."` window ([#11](https://github.com/nubo-db/dynoxide/issues/11), [#12](https://github.com/nubo-db/dynoxide/issues/12), [#13](https://github.com/nubo-db/dynoxide/issues/13), [#15](https://github.com/nubo-db/dynoxide/issues/15), [#16](https://github.com/nubo-db/dynoxide/issues/16), [#17](https://github.com/nubo-db/dynoxide/issues/17), [#18](https://github.com/nubo-db/dynoxide/issues/18))
- `TransactGetItems` with a bad action key now comes back as a `TransactionCanceledException` with `ValidationError` rather than HTTP 500. The 500 was a real leak: the dedup loop called the server-fault helper before key validation ([#19](https://github.com/nubo-db/dynoxide/issues/19))

## [0.9.9] - 2026-04-24

### Fixed

- `KeyConditionExpression` now accepts parenthesised sub-expressions, matching DynamoDB. Forms like `(#pk = :pk) AND (#sk = :sk)` previously returned `ValidationException: Expected attribute name, got (`. Both outer-wrap and per-condition parens are now handled ([#4](https://github.com/nubo-db/dynoxide/issues/4), [#7](https://github.com/nubo-db/dynoxide/pull/7))
- `UpdateItem` and `TransactWriteItems.Update` now evaluate `ConditionExpression` against the existing item before populating key attributes for upsert. Previously `attribute_exists(pk)` on a non-existent key succeeded and created a ghost item ([#5](https://github.com/nubo-db/dynoxide/pull/5))
- Paginated `Scan` on a GSI now returns all items when multiple items share the same GSI partition key. Previously the second page returned 0 items because the pagination cursor used only `(gsi_pk, gsi_sk)` instead of the full 4-tuple primary key ([#6](https://github.com/nubo-db/dynoxide/pull/6))
- `<>` on missing attributes now returns true, matching DynamoDB. All other comparison operators continue to return false on missing operands. Previously `<>` also returned false, breaking `PutItem` conditional idioms like `status <> "working"` against fresh keys ([#8](https://github.com/nubo-db/dynoxide/pull/8))

## [0.9.8] - 2026-04-06

### Fixed

- Dynoxide no longer orphans when backgrounded in npm scripts (`dynoxide & sleep 1 && npm run seed && react-router dev`) -- the port is released when the parent process exits ([nubo-db/dynoxide#2](https://github.com/nubo-db/dynoxide/issues/2))
- The Rust server now handles SIGTERM for graceful shutdown, not just SIGINT (Ctrl+C) -- `kill <pid>` now works as expected
- The npm wrapper switches from `spawnSync` to async `spawn` with explicit signal forwarding (SIGINT, SIGTERM, SIGHUP) and double-signal SIGKILL escalation
- Parent-death detection via PPID polling catches the backgrounded case where no signal is delivered to the wrapper

## [0.9.7] - 2026-04-02

### Fixed

- Benchmark sanity checks were blocking README updates during release - 10 stale values from the v0.9.6 pipeline now corrected
- Binary download size in README was wrong (~5 MB, actually ~3 MB compressed / ~6 MB on disk)
- Docker image sizes now show both download and on-disk measurements - the old "225 MB" was the compressed download, the actual on-disk size is 471 MB
- MCP tool count in README was 33, should be 34 - `execute_transaction_partiql` was missing from the list
- npm README had incorrect `--input` and `--db-path` flags for the import command (should be `--source`, `--schema`, `--output`)
- Dropped the `serve` subcommand from npm examples (bare `dynoxide --port 8000` is the preferred form)

### Changed

- Restructured release pipeline for token efficiency and reliability - dispatch verification, idempotent crate/npm publishing, template-based Homebrew formula updates
- npm publishing uses OIDC provenance via a dedicated `npm.yml` workflow
- Cross-compilation switched to cargo-zigbuild for aarch64-musl targets
- Commit Cargo.lock for reproducible CI builds (was previously gitignored)
- Updated npm package README to reflect current CLI usage and features

### Security

- Updated `aws-lc-sys` 0.37.1 to 0.39.1 (10 high-severity advisories - PKCS7 verification bypass, timing side-channel in AES-CCM, CRL/name constraint issues)
- Updated `rustls-webpki` 0.103.9 to 0.103.10 (2 medium-severity CRL Distribution Point matching issues)

## [0.9.6] - 2026-03-27

### Fixed

- Statically link the MSVC C runtime on Windows so the release binary no longer requires VCRUNTIME140.dll
- Switch Linux aarch64 target to musl for fully static binaries (matching x86_64)

### Changed

- Drop the separate x86_64-unknown-linux-gnu release target (the musl build is already fully portable)

## [0.9.5] - 2026-03-24

### Added

- **DynamoDB conformance suite** - 526 independently written tests across 3 tiers, validated against real DynamoDB ground truth. Dynoxide: 100%. DynamoDB Local: 92%. See [dynamodb-conformance](https://github.com/paritysuite/dynamodb-conformance).
- **Dynalite external conformance** - 817/1039 passing (87.1% DynamoDB parity) against Dynalite's test suite, where real DynamoDB itself only passes 51%
- **DynamoDB compatibility documentation** - a public compatibility summary covering operation, expression, index, and PartiQL support, with a DynamoDB Local comparison column
- **Correctness fixes** - 41 issues resolved across core operations and PartiQL
- **Reserved word validation** - 573 DynamoDB reserved keywords rejected in ConditionExpression, UpdateExpression, FilterExpression, and ProjectionExpression with correct error messages
- **README benchmark automation** - CI benchmark numbers auto-updated via template markers and Python script; PR-based review with sanity checking
- **IdempotentParameterMismatchException** - TransactWriteItems detects same token with different payload
- **AccessDeniedException** - returned for tag operations on non-existent ARNs (matches DynamoDB behaviour)

### Changed

- **BigDecimal replaces f64** for all number comparisons and arithmetic - eliminates silent precision loss beyond 15 significant digits; f64 fast-path for ≤15 significant digits preserves performance
- **PartiQL INSERT** now fails with `DuplicateItemException` if item already exists (previously silently overwrote)
- **PartiQL tokeniser** - correct handling of negative numbers, escaped single quotes, unknown characters (error instead of silent skip)
- **Query/Scan COUNT** now returns filtered count, not scanned count, when `FilterExpression` is present
- **begins_with sort key** - SQL LIKE wildcards (`%`, `_`) properly escaped
- **Condition + write operations** wrapped in SQLite transactions to prevent TOCTOU races
- **1MB response limit** now counts all scanned items, not just filtered results
- **GSI query/scan LastEvaluatedKey** now includes base table key attributes
- **BatchWriteItem** rejects duplicate keys within the same request
- **TransactWriteItems** - 4MB size check uses accurate item size calculation; CancellationReasons returned as structured top-level JSON field; `ReturnValuesOnConditionCheckFailure` returns ALL_OLD item on condition failure
- **UpdateItem** rejects empty update expressions; protects key attributes from REMOVE/ADD/DELETE
- **ReturnValues** validated against allowed values per operation
- **UnprocessedKeys** in BatchGetItem preserves per-table settings
- **SET on list index beyond bounds** extends the list with NULL padding (previously returned error)
- **SET on empty list** at index 0 now succeeds
- **Projection with list index** correctly reconstructs list structure (previously created Map where List was needed)
- **Select validation** - invalid Select values and SPECIFIC_ATTRIBUTES without ProjectionExpression rejected
- **ConsistentRead on GSI** rejected with correct error message
- **Limit of 0** rejected with constraint error
- **Query/Scan validation ordering** matches DynamoDB (input validation before table existence check)
- **Expression attribute usage** validated syntactically (at parse time) not semantically (at runtime) - fixes false positives with `if_not_exists` short-circuiting
- **SerializationException** pre-checks for non-list field types with DynamoDB-compatible error format
- **Error type prefix** - `ValidationException` uses `com.amazon.coral.validate#` prefix matching real DynamoDB
- **BatchExecuteStatement** uses short error codes (`ResourceNotFound` not fully qualified type) and rejects empty Statements array
- **UpdateTable GSI delete** returns `ResourceNotFoundException` for non-existent GSI (previously `ValidationException`)
- **StreamSpecification** included in DescribeTable response
- Stack overflow protection: 32-level nesting depth limit on item validation (matches DynamoDB)
- AND/OR short-circuit evaluation in condition expressions

### Fixed

- `size()` function no longer evaluates on invalid attribute types
- Idempotency tokens correctly compared in TransactWriteItems
- PutItem no longer double-reads item for conditional checks
- GSI sort key replacement handles all edge cases
- Nested projection preserves document structure (no longer flattens)
- Double-quote identifier escaping in PartiQL
- PartiQL DELETE with missing sort key returns proper error
- PartiQL nested SET paths create correct nested structure (no longer creates literal dot-notation keys)
- PartiQL SELECT with nested map paths resolves correctly
- TTL expiry cleans up LSI entries (previously left orphans)
- GSI/LSI name collision detected and rejected at CreateTable time
- LSI pagination uses composite cursor to handle duplicate sort key values
- ExecuteTransaction breaks on first failure (previously continued executing then rolled back)
- Partition size calculation for ItemCollectionMetrics sums across base table and all LSI tables
- Error message fidelity improvements across empty string, deletion protection, scan segment, and query validation messages

## [0.9.4] - 2026-03-16

### Added

- **Local Secondary Indexes (LSI)** - full lifecycle: creation, query/scan routing, projection types (ALL, KEYS_ONLY, INCLUDE), sparse index behaviour, write path maintenance across all operations including TTL expiry
- **ExecuteTransaction** - PartiQL transactional execution with all-or-nothing semantics, condition checks, per-statement cancellation reasons, ConsumedCapacity support
- **Parallel Scan** - SQLite-level segment filtering via registered FNV-1a scalar function; validated segment/total parameters
- **CreateTable extensions** - `SSESpecification`, `TableClass` (validated), `Tags` (inline), `DeletionProtectionEnabled` with enforcement on DeleteTable and toggle via UpdateTable
- **PartiQL WHERE clause extensions** - `BETWEEN`, `IN`, `CONTAINS`, `IS MISSING`, `IS NOT MISSING`, `OR`, `NOT`, parenthesised grouping
- **PartiQL nested path projections** - `SELECT address.city, tags[0] FROM ...` with correct nested structure preservation
- **PartiQL REMOVE clause** - `UPDATE ... REMOVE attribute`
- **PartiQL SET expressions** - arithmetic (`count + 1`), `list_append`, `if_not_exists` in SET clauses
- **PartiQL IF NOT EXISTS** - `INSERT ... VALUE {...} IF NOT EXISTS`
- **PartiQL set literals** - `<< 'a', 'b', 'c' >>` syntax for SS/NS/BS
- **PartiQL COUNT(*)** and **LIMIT** support
- **Item validation** - empty string/set rejection, number precision validation (38 significant digits, ±9.99E+125 range), set deduplication (NS by numeric equivalence)
- **Unused expression attribute rejection** - unreferenced `ExpressionAttributeNames`/`ExpressionAttributeValues` entries return `ValidationException`
- **ReturnItemCollectionMetrics** - partition collection size across base table and all LSI tables
- **Per-GSI ConsumedCapacity** - `INDEXES` mode returns per-GSI breakdown in `GlobalSecondaryIndexes` map

### Changed

- **TrackedExpressionAttributes** - unified expression resolution with usage tracking; removed duplicate untracked code paths (~400 LOC reduction)
- **ScanParams / QueryParams structs** replace parameter sprawl in storage layer
- **CreateTableMetadata** consolidates previously triple-duplicated row mapping
- **GSI/LSI secondary indexes** on `(base_pk, base_sk)` / `(table_pk, table_sk)` columns - eliminates full table scans during index maintenance
- **Schema v5 migration** with automatic secondary index creation on existing tables

## [0.9.3] - 2026-03-12

### Added

- **MCP Server** - 33 tools exposing DynamoDB operations for coding agents (Claude Code, Cursor, etc.)
  - stdio and Streamable HTTP transports
  - `--read-only`, `--max-items`, `--max-size-bytes` safety flags
  - `bulk_put_items` tool for batch loading
  - OneTable `--data-model` integration with entity-aware agent context and `--data-model-summary-limit`
  - `--mcp` flag on `dynoxide serve` to run MCP alongside HTTP server
  - Snapshots: `create_snapshot`, `restore_snapshot`, `list_snapshots`, `delete_snapshot` with auto-snapshot before `delete_table`
  - `get_database_info` tool with data model context
- **Import CLI** - `dynoxide import` for DynamoDB Export data (JSON Lines format)
  - Anonymisation rules: fake, mask, hash, redact, null actions
  - Cross-table consistency for specified fields
  - zstd compression (`--compress`)
  - `--continue-on-error`, `--tables` filtering, atomic `--force` overwrite
  - Stream-aware import (reproduces source table's StreamSpecification)
- **CLI restructuring** - `dynoxide serve`, `dynoxide mcp`, `dynoxide import` subcommands
- Database introspection and port conflict detection on startup
- `RUST_LOG` debug tracing throughout HTTP and MCP servers

## [0.9.2] - 2026-03-04

### Added

- **SQLCipher encryption** - `encryption` feature (vendored OpenSSL via SQLCipher) and `encryption-cc` feature (Apple CommonCrypto backend) for encryption at rest
- Secure key handling via `--encryption-key-file` or `DYNOXIDE_ENCRYPTION_KEY` environment variable
- **UpdateTable** - `StreamSpecification` support, GSI create/delete with backfill
- **Tag operations** - `TagResource`, `UntagResource`, `ListTagsOfResource`
- **ReturnValuesOnConditionCheckFailure** for TransactWriteItems
- **GitHub Action** - `nubo-db/dynoxide@v1` with optional `snapshot-url` preloading
- **Homebrew formula** - `brew install nubo-db/tap/dynoxide`
- Release CI workflow with cross-platform binary builds (Linux x86_64/aarch64/musl, macOS Intel/Apple Silicon, Windows)
- Private-to-public repo publishing pipeline
- DynamoDBStreams target prefix - server accepts `DynamoDB_20120810.ListStreams` and Streams-prefixed actions
- `From`/`TryFrom` conversions for request/response types
- `item!` macro for ergonomic item construction in tests
- Table metadata cache for reduced SQLite round-trips
- Stripped release binaries

### Changed

- `nubo-app` → `nubo-db` GitHub organisation rename

## [0.9.1] - 2026-02-16

### Added

- `Server` and `X-Dynoxide-Version` headers on all HTTP responses
- `TableArn`, `LatestStreamArn`, and related ARN fields in API responses
- Comprehensive benchmarking suite comparing Dynoxide against DynamoDB Local and LocalStack
  - Criterion, iai-callgrind, and custom benchmark binaries
  - CI workflows for regression detection and historical tracking
  - Standard 13-step workload with JVM warmup protocol

### Changed

- `http-server` feature is now enabled by default
- Package renamed to `dynoxide-rs` for crates.io publishing

### Fixed

- Rustdoc warnings
- README version reference

## [0.9.0] - 2026-02-15

### Added

- Core DynamoDB emulator backed by SQLite via `rusqlite`
- In-memory and persistent database modes
- Table operations: CreateTable, DeleteTable, DescribeTable, ListTables
- Item operations: PutItem, GetItem, DeleteItem, UpdateItem
- Query and Scan with full expression support and pagination
- Batch operations: BatchGetItem, BatchWriteItem
- Transactions: TransactWriteItems, TransactGetItems
- Global Secondary Indexes (GSI)
- DynamoDB Streams (all four view types)
- TTL with background sweep
- Full expression language: KeyCondition, Filter, Condition, Projection, Update
- PartiQL: ExecuteStatement, BatchExecuteStatement
- ReturnConsumedCapacity (TOTAL and INDEXES modes)
- HTTP server (axum-based, DynamoDB JSON wire protocol)
- 300+ tests

[Unreleased]: https://github.com/nubo-db/dynoxide/compare/v1.9.1...HEAD
[1.9.1]: https://github.com/nubo-db/dynoxide/compare/v1.9.0...v1.9.1
[1.9.0]: https://github.com/nubo-db/dynoxide/compare/v1.8.2...v1.9.0
[1.8.2]: https://github.com/nubo-db/dynoxide/compare/v1.8.1...v1.8.2
[1.8.1]: https://github.com/nubo-db/dynoxide/compare/v1.8.0...v1.8.1
[1.8.0]: https://github.com/nubo-db/dynoxide/compare/v1.7.0...v1.8.0
[1.7.0]: https://github.com/nubo-db/dynoxide/compare/v1.6.0...v1.7.0
[1.6.0]: https://github.com/nubo-db/dynoxide/compare/v1.5.0...v1.6.0
[1.5.0]: https://github.com/nubo-db/dynoxide/compare/v1.4.0...v1.5.0
[1.4.0]: https://github.com/nubo-db/dynoxide/compare/v1.3.0...v1.4.0
[1.3.0]: https://github.com/nubo-db/dynoxide/compare/v1.2.1...v1.3.0
[1.2.1]: https://github.com/nubo-db/dynoxide/compare/v1.2.0...v1.2.1
[1.2.0]: https://github.com/nubo-db/dynoxide/compare/v1.1.0...v1.2.0
[1.1.0]: https://github.com/nubo-db/dynoxide/compare/v1.0.0...v1.1.0
[1.0.0]: https://github.com/nubo-db/dynoxide/compare/v0.13.0...v1.0.0
[0.13.0]: https://github.com/nubo-db/dynoxide/compare/v0.12.0...v0.13.0
[0.12.0]: https://github.com/nubo-db/dynoxide/compare/v0.11.4...v0.12.0
[0.11.4]: https://github.com/nubo-db/dynoxide/compare/v0.11.3...v0.11.4
[0.11.3]: https://github.com/nubo-db/dynoxide/compare/v0.11.2...v0.11.3
[0.11.2]: https://github.com/nubo-db/dynoxide/compare/v0.11.1...v0.11.2
[0.11.1]: https://github.com/nubo-db/dynoxide/compare/v0.11.0...v0.11.1
[0.11.0]: https://github.com/nubo-db/dynoxide/compare/v0.10.0...v0.11.0
[0.10.0]: https://github.com/nubo-db/dynoxide/compare/v0.9.13...v0.10.0
[0.9.13]: https://github.com/nubo-db/dynoxide/compare/v0.9.12...v0.9.13
[0.9.12]: https://github.com/nubo-db/dynoxide/compare/v0.9.11...v0.9.12
[0.9.11]: https://github.com/nubo-db/dynoxide/compare/v0.9.10...v0.9.11
[0.9.10]: https://github.com/nubo-db/dynoxide/compare/v0.9.9...v0.9.10
[0.9.9]: https://github.com/nubo-db/dynoxide/compare/v0.9.8...v0.9.9
[0.9.8]: https://github.com/nubo-db/dynoxide/compare/v0.9.7...v0.9.8
[0.9.7]: https://github.com/nubo-db/dynoxide/compare/v0.9.6...v0.9.7
[0.9.6]: https://github.com/nubo-db/dynoxide/compare/v0.9.5...v0.9.6
[0.9.5]: https://github.com/nubo-db/dynoxide/releases/tag/v0.9.5
