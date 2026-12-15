# Dynoxide DynamoDB Compatibility

Dynoxide is an embeddable DynamoDB emulator backed by SQLite. It is designed for local development, testing, and CI pipelines - not as a production DynamoDB replacement.

**What "not applicable" means:** Dynoxide does not emulate capacity management, throttling, global replication, table import and export, or Kinesis integration. These features are meaningless for a local emulator and are marked as "not applicable" rather than "not implemented."

**Consistency model:** SQLite provides strong consistency, so every read is strongly consistent and `ConsistentRead` doesn't change what a read returns. It does change the consumed capacity, which doubles, and a query or scan on a global secondary index refuses it, as DynamoDB does.

> Behaviour validated by the [conformance suite](https://github.com/paritysuite/dynamodb-conformance). Pass rates move as the suite grows, so this page links to the [live results](https://paritysuite.org) rather than pinning a snapshot.

---

## Behaviour changes by version

Conformance fixes ship as patch releases (minor releases up to 1.8.0), so behaviour moves within a major line, and within a minor. This is the cumulative record: if something answers differently after an upgrade, look here first. `docs/versioning.md` explains the rule and how to pin if you would rather behaviour held still.

### Unreleased

- **The MCP `query` and `scan` tools check `consistent_read`**, as the HTTP
  operations do. `consistent_read: true` on a global secondary index is
  refused with `Consistent reads are not supported on global secondary
  indexes`, and a value that isn't a boolean with `SerializationException`.
  Both used to be ignored and the read succeeded.
- **The MCP `put_item`, `update_item` and `delete_item` tools check
  `return_item_collection_metrics`.** A value other than `SIZE` or `NONE` is
  refused with DynamoDB's validation error, where it used to be ignored.

### 1.9.0

- **Requests that used to be refused are now accepted**, matching DynamoDB
  (captured against eu-west-2 on 29 November 2026):
  - CreateTable of a table whose name differs only in case from an existing
    table's, such as `users` beside `Users`. Each keeps its own items.
  - CreateTable and UpdateTable with a second GSI or LSI whose name differs
    only in case from another of the same kind, such as `BYG` beside `byG`.
    Each holds its own entries, and a Query naming `byg` is refused because no
    index has exactly that name. Vector indexes follow the same rule.
- **Some table names are no longer refused.** A name matching one of
  Dynoxide's own tables (`_tables`, `_config`, `_stream_records`) in any case,
  or starting `sqlite_`, is a valid DynamoDB table name, and CreateTable now
  makes the table like any other.
- **Database files move to schema version 18**, which 1.3.0 to 1.8.x refuse.
  [installation.md](installation.md#upgrading-to-190) has the steps.
- **A Scan returns rows in DynamoDB's order** (captured in eu-west-2 and
  us-east-1 on 6 November 2026). A Scan of a table, a GSI or an LSI, and a
  PartiQL SELECT that reads a whole table or index, used to return rows in
  key order. They now come back ordered by `MD5("Outliers" + key bytes)` of
  the partition key they're read by, then by sort key, so the first page of
  a `Limit`ed Scan holds different rows. A parallel Scan's segments hold the
  rows DynamoDB's did, and a parallel Scan refuses an `ExclusiveStartKey`
  from another segment, on tables and indexes alike. Rows sharing an index
  key come back in the order recorded from DynamoDB too.
- **Streams keep their history**, matching DynamoDB (captured against
  eu-west-2 on 26 and 29 November 2026):
  - a disabled stream is still described, as `DISABLED` with a closed shard,
    listed and read, where it used to be answered as missing, and the read
    ends with no `NextShardIterator`;
  - a stream enabled again starts empty and the earlier one keeps its own
    records, where a stream enabled again, and an earlier stream's ARN,
    returned every record the table had produced;
  - deleting a table keeps its streams, listed and described as `DISABLED`,
    where it used to delete them;
  - ListStreams lists a table's streams newest first.

  Not captured, and following from the above:
  - a deleted table's streams can still be read (DynamoDB's reads of them
    were inconsistent);
  - the page with no `NextShardIterator` is the one that reaches the shard's
    last record;
  - the `ShardId` forms from releases before 1.8.1 name no stream, and read
    the records of whichever of the table's streams the ARN names.

- **Requests that used to be accepted are now rejected**, matching DynamoDB:
  - UpdateTable with more than one index create or delete in a call
    (`LimitExceededException`; it used to take six);
  - UpdateTable adding an index to a provisioned table without
    `ProvisionedThroughput` for the index, or to an on-demand table with it;
  - UpdateTable adding an index with an `INCLUDE` projection and no
    `NonKeyAttributes`, a 21st global secondary index, or an index that takes
    the table past 100 projected attributes across its indexes;
  - UpdateTable naming the same attribute twice in `AttributeDefinitions`;
  - CreateTable with neither `BillingMode` nor `ProvisionedThroughput`
    (captured against eu-west-2 and us-west-2 on 30 November 2026). Set
    `BillingMode` to `PAY_PER_REQUEST` for an on-demand table. The MCP
    `create_table` tool, which used to make such a table provisioned with no
    throughput, now makes it on demand, and so does a schema file for
    `dynoxide --schema` or `dynoxide import --schema`;
  - CreateTable with more than 100 projected attributes across its indexes,
    with a key attribute name longer than 255 characters, with a
    `StreamViewType` or an `SSEType` outside its enum, with an enabled
    stream and no `StreamViewType`, with `SSEType`
    `AES256` or with an `SSEType` and `Enabled` false, or with `Tags`
    TagResource would refuse;
  - TagResource with a key that starts `aws:` in any case, or with a key sent
    twice;
  - UpdateTimeToLive with an attribute name longer than 255 characters;
  - UpdateTimeToLive that would change nothing (`TimeToLive is already
    enabled` or `TimeToLive is already disabled`), or that disables time to
    live naming another attribute than the one it is on.
- **Error codes and messages change.** UpdateTable deleting or updating a
  global secondary index the table doesn't have answers
  `ResourceNotFoundException` naming the index and the table. The Update used
  to answer `ValidationException`. Five `ValidationException` messages are
  reworded: CreateTable's and UpdateTable's for a table class DynamoDB
  doesn't have, CreateTable's for a request with no billing mode, no
  throughput and no attribute definitions, which now reports the missing
  throughput,
  UpdateTimeToLive's for a second attribute, and the one TagResource and
  CreateTable give for more than 50 tags, on a request or on the table.
  TagResource checks a request's tags before it looks the table up, and its
  `ResourceNotFoundException` says `ResourceArn` where it said `ResourcArn`.
  UpdateTable's table class is checked before the table is looked up.
  UpdateTimeToLive names a member left out of `TimeToLiveSpecification`, and
  reports an over-long attribute name ahead of a missing table or a second
  attribute. CreateTable reports a disabled stream's `StreamViewType` outside
  its enum as such.
- **Answers change shape.** DeleteTable's `TableDescription` has no
  `AttributeDefinitions`, `KeySchema`, `CreationDateTime`,
  `GlobalSecondaryIndexes`, `LocalSecondaryIndexes` or `VectorIndexes` member.
  An on-demand table's `BillingModeSummary` and `TableThroughputModeSummary`
  carry `LastUpdateToPayPerRequestDateTime`, equal to `CreationDateTime` until
  UpdateTable switches the table to on demand, and a table switched to
  `PROVISIONED` keeps a `BillingModeSummary`. Code that compares a whole
  summary to `{"BillingMode": "PAY_PER_REQUEST"}` needs to compare the mode
  instead.
- **New: strict timing, off by default.** With `--strict-timing`,
  `DYNOXIDE_STRICT_TIMING=1` or `Database::with_strict_timing(true)`, tables
  and indexes pass through DynamoDB's `CREATING`, `UPDATING` and `DELETING`
  states and refuse what DynamoDB refuses meanwhile. With it off, a new table
  or index is ready at once, as in 1.8.1, and none of those answers change.
  With it on, a table's class can also change only twice in 30 days, and
  time to live only once an hour. [Strict timing](#strict-timing) has the
  detail.
- **Items with an index key of the wrong type are treated as DynamoDB treats
  them.** A new index's backfill leaves them out, where it used to index them.
  UpdateItem on such an item is refused with `The update expression attempted
  to update the secondary index key to unsupported type` until the update sets
  the key to the declared type or removes it.
- **ARNs name the request's region.** Over HTTP, `TableArn`, `IndexArn`,
  `LatestStreamArn`, ListStreams' `StreamArn`, a generated `KMSMasterKeyArn`
  and each stream record's `awsRegion` carry the region the request was signed
  for, where they held the fixed region `dynoxide`. Code comparing an ARN with
  `arn:aws:dynamodb:dynoxide:...` needs updating. The Rust API, the MCP tools
  and the wasm engine's `execute` keep `dynoxide`; its `dispatchHttp` uses the
  signed region, as the server does.
- **`mcp --read-only --db-path` opens the file read-only**, so it never
  upgrades it. A file that needs the 1.9.0 upgrade is refused until it has
  been opened writable once.

The CHANGELOG's 1.9.0 Behaviour changes section lists every other answer that
moved, among them the 1 MB page cut, updates that only REMOVE or DELETE no
longer creating an item, the TransactGetItems projection and 4 MB refusal, the
new condition and index projection refusals, and the Scan and PartiQL charges.

### 1.8.2

A security fix
([GHSA-9hqg-j4p2-jj98](https://github.com/nubo-db/dynoxide/security/advisories/GHSA-9hqg-j4p2-jj98)),
so these two changes move Dynoxide away from DynamoDB, which answers every
origin. They apply to the HTTP server only, and only to requests that carry
an `Origin` header, which browsers send and SDKs and the AWS CLI don't.

- **Requests that used to be accepted are now rejected.** A request whose
  `Origin` is not a loopback one (`http` or `https` on `localhost`,
  `127.0.0.1` or `[::1]`, any port) gets `403` with a plain-text body before
  any operation runs, on every method and path. That includes
  `Origin: null`, which a page opened from a file sends.
  `--cors-allow-origin <origin>` allows another origin, and
  `--cors-allow-origin '*'` restores the old behaviour.
  [http-server.md](http-server.md#calling-dynoxide-from-a-browser-page) has
  the detail.
- **Answers change shape.** A response to an allowed origin carries
  `Access-Control-Allow-Origin` with that origin and `Vary: Origin`, where it
  used to carry `Access-Control-Allow-Origin: *`. With
  `--cors-allow-origin '*'` it carries `*` as before.

### 1.8.1

- **Answers change shape.** DescribeStream returns a `ShardId` of 37
  characters in DynamoDB's shape, such as
  `shardId-00000001795697354493-ebb9c0b7`, in place of `shardId-00000001-`
  followed by the table name. A new stream on the same table gets a new ID.
  GetShardIterator still accepts the old form.
- **Requests that used to be accepted are now rejected**, matching DynamoDB:
  - GetShardIterator with a `ShardId` the stream doesn't have, including an
    earlier stream's, which used to read nothing;
  - UpdateTable enabling a stream that is already enabled, which used to start
    a new stream.
- **Some names are refused before anything is written**, where DynamoDB
  accepts them. CreateTable now refuses a table name that differs only in case
  from an existing table's, matches one of Dynoxide's own tables (`_tables`,
  `_config`, `_stream_records`) in any case, or starts `sqlite_`, with
  `ResourceInUseException`. It used to fail with `InternalServerError` after
  listing the table. A second index of the same kind whose name differs only in
  case is refused with `ValidationException`; adding a vector index that way
  through UpdateTable used to succeed and delete the first index's data.
  1.9.0 accepts these names instead.

### 1.6.0

- **Results change without an error.**
  - A PartiQL `SELECT` whose OR branches all name the same partition key, or
    whose sort key is matched with `IN`, reads only those keys. Its charge and
    its `Limit` pages change, and each requested key is charged a read whether
    or not it exists.
  - A PartiQL read under `Limit` that ends on the last of a set of sort keys,
    or on a range's closed bound, returns no `NextToken`.
  - `UpdateItem` with `ReturnValues: ALL_OLD` returns no `Attributes` when it
    creates the item.
  - ExecuteStatement reads a `Limit` with a fraction by truncating it, so
    `1.5` reads one row.
- **Requests that used to be accepted are now rejected**, matching DynamoDB:
  - an attribute name starting with `_` in any expression without an
    `ExpressionAttributeNames` alias, including an import rule's `match`;
  - a PartiQL `NOT` over a key attribute inside an OR whose other branch names
    no key attribute;
  - a PartiQL filter on an attribute an index doesn't project, when OR
    branches share the index partition key;
  - a string partition key given a number such as `1` in a large PartiQL OR;
  - a table name under three characters counted as characters, such as `😀😀`.
- **Requests that used to be refused are now accepted**: `attribute_exists`,
  `attribute_not_exists` or `IS MISSING` on a key beside a non-key OR branch,
  `ORDER BY` on the sort key across OR branches on one partition, PartiQL OR
  filters too large to expand, any JSON number as ExecuteStatement's `Limit`,
  and a number past the range of a double as a `Limit`, `Segment` or
  `TotalSegments`.
- **Messages move.** Deep `PutItem`, `UpdateItem` and `DeleteItem` requests
  report every invalid member together in DynamoDB's order. A number where a
  string or boolean member belongs is named as written, `NUMBER_VALUE` for a
  whole number and `DECIMAL_VALUE` for one with a point or exponent.

### 1.4.0

- **Results change without an error.**
  - Every clause of an update reads the item as it was, in `UpdateItem` and
    PartiQL alike: `REMOVE l[0], l[1]` takes out both original elements, a
    PartiQL `SET s = n + 1` beside `SET n = 7` reads the old `n`, and an
    `ADD`, `DELETE` or `REMOVE` at an index a list did not reach leaves an
    element another clause appended alone.
  - PartiQL `SET zz.y = 1` no longer creates the missing `zz`.
  - A DELETE that empties a set held in a list element takes the element out at
    its original index, and appends past the end of a list land in index order.
  - A parallel `Scan` with `TotalSegments` above 4096 returns each item once,
    and one that deletes each page as it goes sees its whole segment.
- **Requests that used to be accepted are now rejected**, matching DynamoDB:
  - an update through a missing or wrong-typed parent;
  - PartiQL `REMOVE a, b` (one path per `REMOVE`) and overlapping PartiQL
    paths;
  - `Select` of `COUNT`, `ALL_ATTRIBUTES` or `ALL_PROJECTED_ATTRIBUTES` beside
    `AttributesToGet`, on `Query` and `Scan`;
  - a `Scan` `Segment` above 999999;
  - a `Limit` of 0 on `Database::scan`, `Database::query` and the MCP tools.
- **Requests that used to be refused are now accepted**: a `Limit`, `Segment` or
  `TotalSegments` past what a 32-bit integer holds, or with a fraction, is read
  as DynamoDB reads it, saturated and truncated.
- **Messages move.** `Scan` answers its member checks, attribute values and
  empty names as DynamoDB's newer validation layer does, which most regions run
  as of October 2026 (`us-east-1` still runs the older one). `Query` puts its
  `Select` and projection messages in the `1 validation error detected:`
  envelope. `SET` arithmetic and `list_append` give DynamoDB's operand errors.

### 1.1.0

- **`BatchGetItem` with an empty `RequestItems` map answers the standard validation envelope** (`Value at 'RequestItems' failed to satisfy constraint: Member must have length greater than or equal to 1`) in place of a bespoke parameter-required sentence, following AWS. `BatchWriteItem` has not moved and still answers the bespoke sentence, so the two siblings differ.

### 1.0.0

A large correction pass. Full detail in `CHANGELOG.md`; the shapes that matter:

- **A PartiQL write can now modify data it previously did not.** Predicates on set, list, map, binary and null attributes compare by value instead of never matching; a negated comparison keeps rows its attribute is missing from; parenthesised grouping and bare `NOT` now parse. `UPDATE` and `DELETE` share their `WHERE` matcher with `SELECT`, so all three reach the write paths.
- **Requests that used to be accepted are now rejected**, matching DynamoDB: item-size ceilings on `UpdateItem` and the PartiQL write surfaces, `ReturnConsumedCapacity` validation, two `BatchExecuteStatement` and `ExecuteTransaction` request shapes, index-qualified PartiQL `SELECT` in several forms, and ordering comparisons against unorderable operands.
- **Consumed capacity figures move** across index writes, transactional surfaces, PartiQL reads and LSI base-table reads.
- **Results change without an error**: a PartiQL `SELECT` is served from the index its `FROM` names, and an LSI serves a projection naming an attribute it does not carry.

---

## Conformance

Dynoxide's DynamoDB compatibility is independently verified by **Parity Suite**, the
[DynamoDB conformance suite](https://github.com/paritysuite/dynamodb-conformance) that
runs one test matrix against real DynamoDB and every major emulator across
three tiers:

- **Tier 1 (Core)** - CRUD, queries, scans, batch operations, GSIs, and UpdateTable
- **Tier 2 (Complete)** - transactions, PartiQL, LSIs, streams, TTL, and tags
- **Tier 3 (Strict)** - validation ordering, error-message fidelity, reserved
  words, legacy-API handling, and edge cases

Disclosure: Dynoxide and Parity Suite are maintained by the same person. The suite scores Dynoxide on the same public matrix it runs against every other engine, and the results and test code are open.

Pass rates move as the suite grows and each engine changes, so rather than pin a
snapshot that goes stale, the current standings are published live:

- **[Live standings](https://paritysuite.org)** - pass rates for every engine, broken down by tier
- **[Live capability matrix](https://paritysuite.org/capabilities)** - the feature-by-feature support matrix
- **[paritysuite/dynamodb-conformance](https://github.com/paritysuite/dynamodb-conformance#results)** - the suite, the raw results, and how each target is run

A high conformance score means Dynoxide matches real DynamoDB behaviour for the
tests in the suite. It does not mean "100% DynamoDB compatible" - there are
aspects of DynamoDB the suite does not yet cover, and the limitations below are
the ones worth knowing.

---

## Operation Coverage

### Core Operations - Fully Supported

| Category | Operations | Dynoxide | DDB Local |
|----------|-----------|----------|-----------|
| **Item CRUD** | PutItem, GetItem, UpdateItem, DeleteItem | Full | Partial - ItemCollectionMetrics returns null |
| **Query & Scan** | Query, Scan | Full | Full |
| **Batch** | BatchGetItem, BatchWriteItem | Full | Partial - ItemCollectionMetrics returns null |
| **Transactions** | TransactWriteItems, TransactGetItems | Full | Full |
| **Table Management** | CreateTable, DeleteTable, DescribeTable, UpdateTable, ListTables | Full | Full |
| **TTL** | UpdateTimeToLive, DescribeTimeToLive | Full | Full |
| **Tags** | TagResource, UntagResource, ListTagsOfResource | Full | Not supported |
| **Streams** | ListStreams, DescribeStream, GetShardIterator, GetRecords | Full | Full (single-shard) |
| **PartiQL** | ExecuteStatement, BatchExecuteStatement, ExecuteTransaction | Full | Partial - wrong error code for duplicate INSERT |
| **Vector search** | SearchVectors | Full (native and wasm) | Not supported |
| **Contributor insights** | DescribeContributorInsights, UpdateContributorInsights, ListContributorInsights | The switch only: an ENABLE answers `ENABLING` and applies at once, a list names only what is on, and nothing is published to CloudWatch | Not compared |
| **Resource policies** | PutResourcePolicy, GetResourcePolicy, DeleteResourcePolicy | Kept with their revisions on tables and their streams, and enforced nowhere; an index takes none | Not compared |
| **On-demand backups** | CreateBackup, DescribeBackup, ListBackups, DeleteBackup, RestoreTableFromBackup | Backups are kept in the database file and outlive their table. A restore copies the schema, indexes and items, holds the write lock until it has written them, and applies the restore overrides, a global index's new key schema included | Not compared |
| **Point-in-time recovery** | DescribeContinuousBackups, UpdateContinuousBackups, RestoreTableToPointInTime | Every write to a table with it on is journalled in the database file, and a restore makes a table holding the items as they were at any time in the window. Rows older than the period are removed when the setting is updated | Not compared |
| **Bulk put** | StartBulkPutItems, DescribeBulkOperation, ListBulkOperations, CancelBulkOperation | Reads its input from a local folder that stands in for S3, writes each record through PutItem in the background, and writes DynamoDB's reports and manifest to the folder. See [bulk put](bulk-put.md) for what differs | Not supported |
| **Account** | DescribeLimits, DescribeEndpoints | DynamoDB's default quotas, which nothing is held to; the address the request was sent to | Not compared |

### Not Implemented

| Category | Operations | Impact |
|----------|-----------|--------|
| **Global Tables** | CreateGlobalTable, DescribeGlobalTable, etc. (6 ops) | Not applicable |
| **Kinesis** | Enable/Disable/Describe/UpdateKinesisStreamingDestination (4 ops) | Not applicable |
| **Import/Export** | ImportTable, ExportTableToPointInTime, etc. (6 ops) | Not applicable |
| **Other** | TableReplicas (2 ops) | Not applicable |

**48 DynamoDB operations are implemented**, including `SearchVectors` and the vector index surface on `CreateTable`, `UpdateTable` and `DescribeTable`, and the four bulk put operations. The 48 include the four DynamoDB Streams operations. The remaining 18 DynamoDB operations are cloud-infrastructure features with no meaningful local equivalent.

---

## Expression Support

| Expression Type | Status | Notes |
|-----------------|--------|-------|
| **ConditionExpression** | Full | All comparisons, functions, logical operators, BETWEEN, IN |
| **FilterExpression** | Full | Same grammar as ConditionExpression |
| **KeyConditionExpression** | Full | PK equality + SK comparisons/BETWEEN/begins_with |
| **ProjectionExpression** | Full | Top-level, nested paths, list indexing |
| **UpdateExpression** | Full | SET (with if_not_exists, list_append, arbitrary-precision arithmetic), REMOVE, ADD, DELETE |
| **ExpressionAttributeNames** | Full | `#name` substitution; unused entries rejected |
| **ExpressionAttributeValues** | Full | `:value` substitution; unused entries rejected |

### Condition/Filter Functions

`attribute_exists` · `attribute_not_exists` · `attribute_type` · `begins_with` · `contains` · `size` - all supported.

---

## Index Support

| Feature | Status |
|---------|--------|
| GSI on CreateTable | Supported |
| GSI add/remove via UpdateTable | Supported (with backfill) |
| GSI projection ALL / KEYS_ONLY / INCLUDE | Supported |
| Sparse GSI (items without GSI keys excluded) | Supported |
| Multi-attribute GSI keys (up to four HASH and four RANGE attributes) | Supported |
| Per-GSI ConsumedCapacity (INDEXES mode) | Supported |
| **LSI on CreateTable** | Supported |
| **LSI projection ALL / KEYS_ONLY / INCLUDE** | Supported |
| **LSI Query routing** | Supported |
| **LSI Scan routing** | Supported |
| **Per-LSI ConsumedCapacity (INDEXES mode)** | Supported on writes, `Query`, `Scan` and PartiQL reads. A `Scan` that reads the index alone reports the `Table` arm at 0 |
| **Vector index on CreateTable** | Supported |
| **Vector index add/remove via UpdateTable** | Supported (with backfill) |
| **Vector index projection ALL / KEYS_ONLY / INCLUDE** | Supported |
| **SearchSchema HASH scoping and INLINE_FILTER** | Supported |
| **`SearchVectors` (COSINE, EUCLIDEAN, DOT_PRODUCT)** | Supported |
| **Per-vector-index ConsumedCapacity (INDEXES mode)** | Supported |

### SearchVectors conditions

A `SearchConditionExpression` follows the rules DynamoDB gave in eu-west-2 and
us-west-2 on 30 November and 2 December 2026:

- The SearchSchema's HASH attribute takes exactly one `=`, never inside OR,
  NOT, IN or BETWEEN. Any other operator on it, or a second `=`, is refused,
  and the second `=` answer tells you to make one SearchVectors call for each
  value.
- An INLINE_FILTER attribute takes `=`, `<>`, IN, `attribute_exists` and
  `attribute_not_exists`, with OR and NOT around them. Ranges and BETWEEN are
  accepted on a Number attribute only, and a range on any other type is
  refused, naming the operator, the attribute and its type.
- INLINE_FILTER numbers compare as doubles, so `price = :v` with 20 matches a
  stored 20.000000000000001. The HASH attribute's `=` compares exactly, as
  Query and Scan do.
- A value of a type other than the attribute's declared one is refused.
- `begins_with`, `contains`, `attribute_type` and `size` are refused, naming
  the function.
- An item without the attribute fails `=`, a range, BETWEEN, IN and
  `attribute_exists`, and passes `<>` and `attribute_not_exists`.

The CHANGELOG's 1.9.0 entry gives every refusal's wording.

### Four things about vector search that will never match AWS

Everything else on this page is either the same as DynamoDB or a bug waiting to
be fixed. These four are neither. They come from how the two systems are built,
so no amount of work here will close them, and a conformance test for them would
have nothing to assert. The fourth is only partly like that: most of its figure
now follows AWS exactly, and the rest is a number AWS itself doesn't repeat.

Each one can make a test pass locally and fail against AWS.

**1. Dynoxide finds the nearest vectors. AWS finds roughly the nearest ones.**

Dynoxide compares your query against every vector in the index and returns the
closest. AWS builds an approximate index that skips most of those comparisons so
it stays fast on very large tables, and skipping comparisons means it can miss a
close match that was really there.

For the same data and the same query, AWS can return a slightly different set of
results from Dynoxide. Dynoxide will not miss anything. AWS occasionally will.

*What to do:* do not write a test that pins the exact list of results and expect
it to pass against AWS. Assert the thing you actually care about, such as "the
item I put in comes back" or "I got five results". Because Dynoxide checks
every vector, a search also costs time in proportion to how many there are, so
a local table with millions of vectors will be slow in a way AWS would not be.

**2. When two results score identically, Dynoxide always orders them the same
way. AWS does not.**

Dynoxide breaks a tie by primary key, so the same query over the same data gives
the same order every time. AWS makes no such promise. Three identical calls
against real DynamoDB returned three different orderings.

*What to do:* never depend on the order of results that tie. If you need a
stable order, sort them yourself after the search. A test that asserts "these
two came back in this order" will pass here and is not reliable against AWS.

**3. The index creation lifecycle has the same shape here, and nothing like the
same length.**

The phases, the statuses and the refusals all match. The clock does not.
Dynoxide runs the whole thing in about half a minute. AWS takes minutes, and how
many depends on how much data it has to index: a 25-item table took roughly
seventeen minutes. There is no single duration to copy, because AWS does not
have one.

*What to do:* never write `sleep(30)` and assume the index is ready. Poll for
readiness by retrying the search and treating the refusal as "not yet". That
works against both.

**4. Part of `VectorSearchRequestBytes` is Dynoxide's own number, not AWS's.**

Captures in eu-west-2 and us-west-2 on 30 November 2026 fit one formula: the
larger of 1,024 and a fixed part plus a cost for each result returned. Each
result costs 66 bytes, plus each attribute its stored index entry holds at the
value's size plus 2 (plus 3 for a value of 200 bytes or more), plus `4 x
Dimensions + 1` when the result carries its vector, which it does whenever a
`ProjectionExpression` names it. `BOOL` costs 2 and `NULL` 1, and a set, list
or map what its members do with a byte or two beside each. The attribute's
name costs nothing, a `ProjectionExpression` that leaves stored attributes
out doesn't lower it, and `TopK` beyond the results returned, the number of
items in the index and the entries a filter rejects add nothing. Dynoxide
follows all of that. Only one set, list and map was captured, so how a
deeper or longer one costs is Dynoxide's reading of those.

The fixed part is what AWS doesn't repeat. It grows with the index's
dimensions, at between 18 and 32 bytes per dimension, and it changed between
the two regions, between rounds twenty minutes apart on an index nothing had
written to, between the partitions of an index with a HASH element, and at
times between identical searches. Dynoxide fixes it at 28
bytes per dimension.

*What to do:* a search that comes to less than 1,024 bytes reports exactly
1,024 on both. Above the floor, compare two searches of the same index rather
than an absolute figure: the difference matches AWS, the figure itself won't.
The write-side figure, `VectorWriteRequestBytes`, is captured from real
DynamoDB and does match.

A vector index added to a live table goes through the creation lifecycle from
difference 3. One created as part of `CreateTable` reports `ACTIVE` at once,
which is what AWS does too.

An index added through `UpdateTable` passes through four phases:

| Phase | `TableStatus` | `IndexStatus` | `Backfilling` | `SearchVectors` | `Delete` of the index |
|---|---|---|---|---|---|
| Allocating | `UPDATING` | `CREATING` | `false` | `Cannot search backfilling vector index: <name>` | refused |
| Backfilling | `ACTIVE` | `CREATING` | `true` | the same refusal | accepted |
| Active, not searchable | `ACTIVE` | `ACTIVE` | absent | the same refusal | accepted |
| Searchable | `ACTIVE` | `ACTIVE` | absent | served | accepted |

The base table is `ACTIVE` for all but the first phase, and that phase is the
short one, so a table waiter looks like the right gate for a search long before
it is one.

Cancelling a create is not available immediately. While the index is
allocating, an `UpdateTable` that deletes it answers `ResourceInUseException`
with `Attempt to change a resource which is still in use: Index creation is in
resource allocation phase. Retry deletion during backfilling phase or when the
index is active.` The answer names the phase to wait for.

The table cannot be dropped while the index is creating, meaning for both of
those first two phases. `DeleteTable` answers `ResourceInUseException` with
`Attempt to change a resource which is still in use: Cannot delete table while
indexes are being created, updated, or deleted.`

The limit of one online index operation applies per table rather than per
call. A second index can't start creating while the first still is, whether
the two arrive in one `UpdateTable` or in separate ones: both answer
`Subscriber limit exceeded: Only 1 online index can be created or deleted
simultaneously per table`. The one action that does get through is a delete of
the creating index itself, which is how you cancel one.

When the index reaches `ACTIVE`, the `Backfilling` field isn't set to `false`:
it disappears. A wait condition of "`IndexStatus` is `ACTIVE` and `Backfilling`
is `false`" therefore never comes true, here or on AWS.

The bigger trap is the third row: `ACTIVE` arrives before the index will
answer. On AWS it arrives early by minutes. An index added to a 25-item table
took roughly a quarter of an hour after `ACTIVE` before it stopped refusing
searches. Dynoxide reproduces the gap, so a readiness check that polls for
`ACTIVE` and searches immediately fails here the way it fails against the real
thing. Search in a retry loop and treat the refusal as "not yet" rather than
trusting the status.

**The durations are not AWS's.** Dynoxide's windows are tens of seconds, chosen
to be observable rather than to match anything; AWS's are minutes, and vary with
the table. The shape and the ordering are what carry over, never the magnitude.
The backfill itself is synchronous here, so the data behind the index is
complete before the window opens; the wait reproduces the lifecycle, not the
work.

The behaviour above, and where AWS's own documentation contradicts it, is
written up in [what the DynamoDB vector search docs get
wrong](https://martinhicks.dev/articles/dynamodb-vector-search-docs-get-wrong).

A global secondary index added through `UpdateTable` is ready as soon as the
request returns, unless [strict timing](#strict-timing) is on. Its window is
then measured in requests about the table, where the vector index's is measured
in seconds in both modes.

Vector search is exact brute-force KNN rather than an approximate index, which
is difference 1 above. At emulator and embedded scale that reaches a correct
answer faster than building an ANN structure would, and it removes the recall
question entirely: the top-k is the true top-k. It also means a search costs
time linear in the number of indexed entries, so a local table holding millions
of vectors is outside what this is built for.

Two scoring details worth knowing. Vectors are stored and compared at `f32`,
so a value written at full `f64` precision reads back through the index rounded,
while the base table keeps exactly what was written. And where several entries
tie on score, Dynoxide breaks the tie deterministically, which is difference 2
above.

`SearchVectors` reports `VectorSearchRequestBytes` by AWS's formula, with a
fixed part of Dynoxide's choosing, as difference 4 above describes. Each
result's cost is worked out from the index entry the search already reads to
build the result, so asking a search for capacity costs little extra.

The write side is the captured one. A write's `VectorWriteRequestBytes` is
`4 * dimensions` plus the vector attribute's name plus the item size of the
rest of the projected entry, held to a 1KB floor. It matches eu-west-2 byte for
byte across fixtures from 3 to 512 dimensions.

The base table charges the vector the same way. On a table with a vector index,
an attribute an index reads costs its name plus `4 * dimensions`, whatever
numbers it holds. That applies in a write's units, in a read's units on every
read path, and in `TableSizeBytes`. The 400 KB item limit, though, sizes it as
the list of numbers it is. Both rules are DynamoDB's, captured in eu-west-2 and
us-east-1 at 1, 3, 6, 8, 256 and 1,024 dimensions; reads moved to the billed
size between 9 and 22 October 2026.

A GSI's or LSI's share of the write, and a read served from one, is sized by
the number rule even when the index projects the vector, so their
`IndexSizeBytes` is too. A vector index's `ItemCount` and `IndexSizeBytes`
count its entries and total their write figure without the floor.

A vector index is not reachable through PartiQL, matching AWS: naming one in a
`"table"."index"` qualifier answers `Scan operation not supported on this index
type`. PartiQL reads of the base table return the vector attribute like any
other attribute.

Index write capacity is charged against the change to what an index stores, as
DynamoDB does, rather than against the item the write leaves behind. A write that
leaves an index's stored view untouched reports no arm for that index at all,
moving an index key costs two writes, and removing one costs a single delete.
Sizing is on the projected index entry, so an attribute the index does not
project costs it nothing.

Every write surface reports the breakdown: `PutItem`, `UpdateItem`, `DeleteItem`,
`BatchWriteItem`, `TransactWriteItems`, `ExecuteStatement`, `ExecuteTransaction`
and `BatchExecuteStatement`.

The transactional 2x factor applies to the base table arm alone. An index arm
inside a `TransactWriteItems` or `ExecuteTransaction` costs what the same write
costs outside a transaction, so a GSI key move charges the index the same either
way while the table arm doubles.

A transactional table arm is sized on the larger of the item's before and after
images, which covers a `ConditionCheck` too: it writes nothing and is still
charged on the image it read. A same-token replay is charged against those same
images at 4KB read granularity.

A PartiQL `SELECT` served from an index is charged against that index's arm with
the table arm at zero, matching `Query` and `Scan` of either kind of index. A
`Scan` of an LSI that fetches from the table, because it names an attribute the
index does not carry or asks for `Select: ALL_ATTRIBUTES`, charges each item to
the table arm rounded up to 4 KB by itself, and its filter reads the fetched
item. A `Scan` of an LSI from the start that reaches the end is charged as a
read of every partition of the index: each partition's entries rounded up by
itself and a unit for each that holds none, and, when it fetches, a unit on the
table arm for each of those empty partitions too (captured eu-west-2 and
us-west-2, 30 November 2026; the table's unit for an empty partition is
inferred). A page a `Limit` cuts is charged its entries rounded once. An unkeyed
PartiQL read of an LSI is charged the same way, which is inferred, and still
filters on the entry.

Two PartiQL `SELECT` shapes pin the partition key and are still answered by
DynamoDB with a scan of the whole table: a sort-key range written as two
comparisons (`pk = 'k' AND sk >= 'a' AND sk <= 'b'`, or an OR of such ranges),
and ANDed pairs that each OR a sort-key equality with a condition on another
attribute. Each is charged as that scan, whatever it returns and whether or not
the partition key value can be the key: every partition DynamoDB keeps the table
in is rounded up to 4 KB by itself, and an empty one costs one unit. An on-demand
table is taken to be in four partitions and a provisioned one in
`ceil(RCU / 3000 + WCU / 1000)`, so a small on-demand table costs 2 units and 4
with `ConsistentRead`, and 100 rows of 1 KB cost 13.5 and 27 (captured eu-west-2
and us-east-1, 5, 6 and 13 November 2026). The rows returned and their order are
those of the keyed read; the order DynamoDB returns them in is not captured. A
table that has grown past the partitions it was created with is not modelled.

A PartiQL `SELECT` of a table with no WHERE clause is charged the same way.
Under a `Limit` the first page costs what it read from each partition, rounded
by itself, and a unit for each partition it read nothing from, and each later
page what it read: three small rows under Limit 1 cost 4, 1, 1 and 1 with
`ConsistentRead` (captured eu-west-2 and us-west-2, 30 November 2026). That the
first page is charged by the partitions it read is inferred. A partition key
value that can't be the key beside a range pages the same way, every page empty;
on an index that is inferred, and a list or map value is still read in one page,
since nothing captured shows how DynamoDB pages one. The pairs beside a partition key
that has rows page the same way too; a range beside one is read by key, and a
page of it that leaves a `NextToken` is charged on the rows it read.

PartiQL OR branches that name different partitions, such as `(pk = 'z' AND sk =
'row-1') OR (pk = '0' AND sk = 'row-1')` or `pk IN ['z', '0'] AND sk = 'row-1'`,
are read a partition at a time, in the byte order of the partition keys and then
by sort key. Each key costs half a unit, or one with `ConsistentRead`, found or
not, and `Limit` counts the rows found (captured eu-west-2 and us-west-2, 30
November 2026). A table with no sort key is still scanned for such a clause. On
a global index, a branch filtered on an attribute the index doesn't project is
refused only after the other branches have been read and a page has handed back
a `NextToken`; with no other branch, it is refused at once.

A `Scan` of a table from the start that reaches the end, and a PartiQL `SELECT`
of a table whose clause names no partition, are charged the same way, a filter
or not: a small on-demand table costs 2, or 4 with `ConsistentRead`, and 100
rows of 1 KB cost 13.5 and 27 (captured eu-west-2 and us-east-1, 13 November
2026).

Some read-side gaps remain. A page of a `Scan` that a `Limit` or 1 MB cuts, a
parallel `Scan`, one resumed from an `ExclusiveStartKey`, a `Scan` of a global
index, and a PartiQL read of a global index with no key condition, are charged
on the rows they read alone, rounded once and without the unit for an empty
partition. Each segment of the four-segment Scans captured on 6 November 2026
cost DynamoDB what that gives, on tables and indexes. A whole Scan of an
on-demand global index didn't: DynamoDB charged it as four partitions, 2.0 for
60 small rows and 38.5 for 300, where Dynoxide charges 0.5 and 37.5. Nothing
captured shows what DynamoDB charges for the rest. Other clauses
DynamoDB scans beside a partition key, such as `contains(sk, ...)` and
`size(sk) = 5`, are read and charged by key here.

---

## Strict timing

DynamoDB answers `CreateTable`, `DeleteTable` and some `UpdateTable` requests
before the work is done. Until it is, the table or index reports a transient
state (`CREATING`, `UPDATING`, `DELETING`) and some requests are refused.
Dynoxide does the work inside the request, and by default it stops there: a
table is `ACTIVE` and usable as soon as `CreateTable` returns, an index added
by `UpdateTable` is `ACTIVE` and readable as soon as `UpdateTable` returns, a
deleted table is gone at once, and nothing is refused because something is
still being built.

That default differs from DynamoDB on purpose. Local test code creates a table
and uses it in the next line, and a suite that had to wait for every table
would be slower for no gain. DynamoDB Local makes the same choice: its tables
and indexes are ready at once unless it is started with
`-delayTransientStatuses`.

What the default won't catch is code that uses a table or an index before
DynamoDB would have finished making it: a `PutItem` straight after
`CreateTable` with no waiter, a `Query` of an index straight after the
`UpdateTable` that added it, a second index added before the first is active,
a `DeleteTable` in teardown while an index is still building. All of those
pass here by default and fail against DynamoDB.

**Strict timing** is the setting for that. It is off by default. Switch it on
with `--strict-timing` on any command that serves (`dynoxide`, `dynoxide
serve`, `dynoxide mcp`, `dynoxide import` with `--serve` or `--mcp`), with
`DYNOXIDE_STRICT_TIMING=1` in the server's environment, with
`Database::with_strict_timing(true)` in Rust, or with `strictTiming: true` and
`strict_timing=True` in the npm and Python packages' `start()`, or with
`strictTiming: true` in the wasm engine's `EngineClient`. Everything in the
rest of this section needs the setting on.

**A state ends after a set number of requests about its table, never after a
delay.** Whichever of these comes first ends it:

| State | `DescribeTable` calls | Other requests about the table |
|---|---|---|
| A table being created | 2. A `DescribeStream` of the table's stream counts as one | 8 |
| A table being deleted | 2 | 8 `DeleteTable` calls; any other request ends it at once |
| An index being created | 2 | 8 |
| A throughput change being applied | 1 | 8 |

The request that uses up a count is answered as though the state were over, and
so is everything after it. The first `DescribeTable` of a new table reports it
`CREATING` and the second `ACTIVE`; seven `PutItem` calls sent to it straight
after `CreateTable` are refused and the eighth is written. The other requests
counted are the item operations, `UpdateTable`, `DeleteTable`, `DescribeStream`,
a `ListStreams` that names the table, and the tag, time to live and stream read
operations. Each counts once, however
many of its items name the table, and the request that starts a state doesn't
count against it. `ListTables`, `CreateTable` and requests about other tables
don't count. A restart or a restore ends every state.

**Answers never go backwards.** Two kinds of request end a state at once,
because they have already answered as though it were over:

- A request served as it would be on an active table ends the table's
  `CREATING` state: `TagResource`, `UntagResource`, `ListTagsOfResource`,
  `UpdateTimeToLive`, `DescribeTimeToLive`, `GetShardIterator` and
  `GetRecords`.
- A request answered as though a deleted table isn't there ends its `DELETING`
  state: every request about it except `DescribeTable` and `DeleteTable`, and
  any `ListTables`, which leaves it out.

On AWS the work finishes by itself, so a loop that retries a refused request
gets through in the end. Here it gets through after at most seven refusals. The
SDKs retry `LimitExceededException` themselves before your code sees it, which
uses up the count sooner. The eight is Dynoxide's own: DynamoDB was seen
answering four requests about an index build straight after it started, and
eight leaves room over that.

**Each state costs a waiter one poll interval.** A waiter returns on its second
poll and sleeps between the two, 20 seconds by default in boto3 and the AWS SDK
for JavaScript. Give it a shorter delay in tests that run with strict timing
on. With the setting off a waiter returns on its first poll.

The states are held in memory by the engine that made the change. The HTTP
server, the MCP tools and an embedded `Database` with its clones all see them.
A second `Database` opened on the same file, in the same process or another,
sees every table and index as finished, and so does the same file after a
restart. A state also applies only to the table and index it began on. An
engine reads a table's definition again once another engine has written to
the same file since its last read. When another engine deletes the table and
makes a new one of the same name, or replaces the index with one keyed, typed
or projected differently, the first engine answers for the new one from its
next request and treats it as finished. A name the first engine holds as `DELETING` is let go when its
`DeleteTable` finds a table of that name, so a `DeleteTable` of the other
engine's table is accepted. Tables made at startup
by `--schema` or by `import` are ready when the server is.

### A table being created

`CreateTable` answers with the table `CREATING` in both modes. With strict
timing on, the first `DescribeTable` reports it `CREATING`, with its global
secondary indexes and vector indexes `CREATING` beside it, and the second
reports it `ACTIVE`. Until the state ends:

| Request | Answer | Source |
|---|---|---|
| `UpdateTable`, `DeleteTable` | `ResourceInUseException`, `Attempt to change a resource which is still in use: Table is being created: <table>` | eu-west-2, 29 November 2026 |
| `GetItem`, `PutItem`, `UpdateItem`, `DeleteItem`, `Query`, `Scan`, the batch and transaction operations, PartiQL statements, `SearchVectors` | whatever the operation answers for a table that isn't there. For a single-item call that is `ResourceNotFoundException`, `Requested resource not found` | the error is from AWS's API reference, which gives it for a table whose "status might not be `ACTIVE`"; the message wasn't captured |
| `DescribeStream` of a stream asked for in `CreateTable` | `StreamStatus` `ENABLING`, with its shard | AWS's API reference names `ENABLING` as the state of a stream being enabled; not captured |
| `CreateTable` of the same name | `ResourceInUseException`, `Table already exists: <table>` | not captured, as with the setting off |
| `ListTables` | lists the table | not captured |
| `TagResource`, `UntagResource`, `ListTagsOfResource`, `UpdateTimeToLive`, `DescribeTimeToLive`, `GetShardIterator`, `GetRecords` | as with the setting off, and the table is `ACTIVE` from then on | not captured |

A table with deletion protection answers a `DeleteTable` with the protection
refusal ahead of this one. AWS wasn't asked that either.

### A table being deleted

`DeleteTable` answers with the table `DELETING` in both modes, and the table's
data goes with the request. With strict timing on, the name and the state
linger: the first `DescribeTable` reports the table as `DeleteTable` answered
it, and the second gets `ResourceNotFoundException`. Until the state ends:

| Request | Answer | Source |
|---|---|---|
| `DeleteTable` again | `ResourceInUseException`, `Attempt to change a resource which is still in use: Table is being deleted: <table>` | eu-west-2, 29 November 2026, after a describe that reported `DELETING` |
| Item operations, `UpdateTable`, the stream, tag and time to live operations | as for a table that isn't there, and the state ends: a `DescribeTable` after it gets `ResourceNotFoundException` | not captured |
| `ListTables` | doesn't list the table, and the state ends | not captured |
| `CreateTable` of the same name | `ResourceInUseException`, `Table already exists: <table>`. No table is made, and the old one stays `DELETING`: the refused create doesn't count against it | eu-west-2 and us-west-2, 30 November 2026 |

AWS's API reference says a `DeleteTable` of a table in the `DELETING` state
returns no error, and that DynamoDB "might continue to accept data read and
write operations" on such a table. The first disagrees with what eu-west-2
did, and Dynoxide follows the capture. For the second there is nothing left
to read here, since the data is already gone.

### An index being created

`UpdateTable` builds a new global secondary index inside the request. With
strict timing on it answers with the table `UPDATING` and the index `CREATING`,
with `Backfilling` false and an `ItemCount` of 0. The first `DescribeTable`
shows the same, and the second reports both `ACTIVE`. Until the state ends:

| Request | Answer | Seen on DynamoDB |
|---|---|---|
| Query or Scan of the index | `ValidationException`, `The table does not have the specified index: <index>` | eu-west-2, 29 November 2026 |
| PartiQL `SELECT` from the index | `ValidationException`, `The table does not have the specified index` | no, follows Query and Scan |
| Create the same index again | `ResourceInUseException`, `Index is being created.` | eu-west-2, 29 November 2026 |
| Create another index | the one-at-a-time `LimitExceededException` | 29 November 2026, in a run that failed at a later step |
| Delete another index, or one the table doesn't have | the same `LimitExceededException` | no, follows the vector index |
| Delete the index being created | `ResourceInUseException`, `Index creation is in resource allocation phase. ...` | the refusal on 29 November 2026; the wording is the vector index's |
| `DeleteTable` | `ResourceInUseException`, `Cannot delete table while indexes are being created, updated, or deleted.` | us-west-2, 29 November 2026 |
| A write whose key for the index is of the wrong type | accepted, and left out of the index | eu-west-2, 29 November 2026 |

Code that doesn't use a waiter needs two `DescribeTable` calls, or eight other
requests about the table, before reading a new index, between one index change
and the next, and before deleting a table it has just added an index to. An
index created with its table has no window of its own: it is ready when the
table is.

What isn't reproduced: `Backfilling` never reads `true`, and the table reports
`UPDATING` until the index is `ACTIVE`. AWS accepts a delete of the index being
created once its build is past resource allocation, which cancels it; Dynoxide's
window has no later phase and refuses the delete throughout. Three more answers
during a build are Dynoxide's own and weren't checked against AWS: a Query or
Scan of the index with `ConsistentRead: true` gets the consistent-read refusal
ahead of the missing-index one, a write that gives the index's key an empty
string is refused where a wrong-typed one is accepted, and a vector index can be
created or deleted while a GSI is being built, and the reverse.

### A throughput change being applied

`UpdateTable` with `ProvisionedThroughput` answers with the table `UPDATING` in
both modes. With strict timing on, the table stays `UPDATING` until its next
`DescribeTable`, which reports it `ACTIVE`, or the eighth other request about
it. One describe is enough here. Until then:

| Request | Answer | Source |
|---|---|---|
| Another change of the table's throughput | `ResourceInUseException`, `Attempt to change a resource which is still in use: Table IOPS are currently being updated. Table: <table>` | eu-west-2, 29 November 2026 |
| A request for the throughput the table already has | told the throughput will not change, ahead of the refusal above | not captured |
| A throughput Update for one index, a switch to `PAY_PER_REQUEST`, an `UpdateTable` that changes no throughput | accepted | not captured |
| `DeleteTable` | `ResourceInUseException`, `Attempt to change a resource which is still in use: Table: <table> is in the process of being updated.` The table stays `UPDATING`, and a delete sent again counts towards the eighth request | eu-west-2 and us-west-2, 30 November 2026, for a 1/1 table changed to 2/2 |

### How often a setting can change

Two limits run on the database's clock rather than on a count of requests.
Each change's time is stored in the database whether or not strict timing is
on, so a restart doesn't clear them, deleting the table does, and switching
strict timing on applies them to changes already made. With strict timing off
neither refuses anything. A test that changes time to live twice on one table
can open it with `Database::memory_with_clock` and move a `ManualClock`
(`dynoxide::storage_backend::ManualClock`) forward an hour.

| Request | Answer | Source |
|---|---|---|
| `UpdateTable` changing a table's class for the third time in 30 days | `LimitExceededException`, `Subscriber limit exceeded: Updates to TableClass are limited to 2 times in 30 day(s).` | eu-west-2, 29 November 2026. The 30 days counted from each change are Dynoxide's reading of the message |
| `UpdateTimeToLive` turning time to live on or off within an hour of the last change to it | `ValidationException`, `Time to live has been modified multiple times within a fixed interval` | eu-west-2 and us-west-2, 30 November 2026, for a disable straight after the enable, and eu-west-2, 29 November 2026, for one after the enable had been described. The hour is from AWS's API reference |

### What strict timing doesn't do

- The states above have no delays in seconds. A state lasts for a number of
  requests about its table, and one nobody asks about lasts until a restart.
- A stream's `ENABLING` status is shown only while its table is being created.
  A stream switched on later by `UpdateTable` is `ENABLED` at once.
- Index reads don't lag behind writes. Once an index is `ACTIVE`, every read
  of it is consistent, as with the setting off.
- A vector index's lifecycle is timed, as it was before the setting existed,
  and runs the same with the setting on or off.

## PartiQL Support

Supports `SELECT`, `INSERT`, `UPDATE`, `DELETE` with full WHERE clause support:

- **Comparisons:** `=` and `<>` on every attribute type; `<`, `>`, `<=`, `>=` and `BETWEEN` on the three DynamoDB orders (`S`, `N`, `B`), rejecting any other operand with `Incorrect operand type for operator or function` before the table is resolved. Sets compare without regard to member order, lists in order, maps on their key set; the same comparison serves condition expressions, so the two surfaces cannot drift
- **Range/membership:** `BETWEEN`, `IN`
- **Functions:** `EXISTS`, `NOT EXISTS`, `BEGINS_WITH`, `CONTAINS`
- **Existence:** `IS MISSING`, `IS NOT MISSING`
- **Logical:** `AND`, `OR`, `NOT`, parenthesised grouping up to 64 levels deep. `AND` binds tighter than `OR`, and a `NOT` over a group is applied by De Morgan, so `NOT (a=1 OR b=2)` selects what `a<>1 AND b<>2` does. The clause is flattened to an OR of ANDs to plan its reads, and evaluated as a tree whenever flattening it would pass Dynoxide's planner budget, so a clause DynamoDB accepts is not refused for its size (40 pairs of `(a = 1 OR a = 2)` run, as they do on eu-west-2). The one known exception is a clause whose conditions on the key attributes alone flatten to more than 256 OR branches: it runs when one of the first 256 settles whether its sort-key conditions overlap, as nine pairs of `(sk = 's0' OR x = 0)` do, and is refused otherwise. A partition key equality beside such a clause still reads only that partition
- **Projections:** Nested dot-notation paths
- **Aggregates:** Not supported, matching DynamoDB: a `COUNT(...)` projection is rejected with DynamoDB's `Unexpected path component` message carrying the token's position (captured against eu-west-2)
- **Pagination:** the request's `Limit` and `NextToken` on `SELECT`; a `LIMIT` clause in the statement is refused, as DynamoDB refuses it. `Limit` bounds the rows evaluated, as it does on Query and Scan, so a filtered page can come back short or empty and still carry a token. The statement must stay identical character for character across pages, and so must the parameters, though `Limit` may change; a token replayed with any difference is rejected with DynamoDB's `NextToken does not match request` message, and one that cannot be decoded at all with `Invalid NextToken` (both captured against eu-west-2). A statement with a list or map parameter is never resumed, even with the same parameter sent again (captured against eu-west-2 and us-east-1)
- **Literals:** Set literals (`<< >>`), negative numbers, escaped quotes
- **Mutations:** `INSERT` (with IF NOT EXISTS, rejects duplicates), `UPDATE` (SET with expressions, REMOVE, supports `RETURNING`), `DELETE` (requires sort key, supports `RETURNING ALL OLD *`)
- **Transactions:** `ExecuteTransaction` with all-or-nothing semantics. An `EXISTS(SELECT ...)` statement naming one item by its whole key and a further condition is a condition check beside the writes: the transaction is cancelled with `ConditionalCheckFailed` when the item does not meet it, and that reason carries no item whatever `ReturnValuesOnConditionCheckFailure` asks for. One naming the key and nothing more is refused. The rest of what an EXISTS does here has not been captured: an item that isn't there fails the check, a partial key is refused as a key alone is, a read of an index is refused, and the check is charged as a `TransactWriteItems` ConditionCheck is. A cancelled transaction lists a reason for every statement that failed, not only the first. A key of the wrong type on any statement is reported alone, with `None` for every other statement. A `DELETE` with a condition, of an item that isn't there, does nothing when the transaction commits and is reported as a failed condition when it is cancelled. Captured against eu-west-2 and us-east-1
- **Index qualifier:** `SELECT * FROM "table"."index"` is served from the named GSI or LSI. The read follows the index, so items the index does not hold are absent and a `KEYS_ONLY` or `INCLUDE` projection returns only what it projects. An unknown index name, a path of more than two components, an empty path component and a strongly consistent read of a GSI are each rejected with DynamoDB's own wording. A GSI rejects a projection naming an attribute it does not carry; either kind rejects a filter on one when the index partition key sits beside it, joined to the rest of the clause by AND, and matches nothing when the key isn't named. On a local index, a clause that names the key only inside each OR branch runs, and a branch filtering on the missing attribute matches nothing there (one such statement captured against eu-west-2; a global index still refuses it). `INSERT` rejects a qualifier at parse, `UPDATE` and `DELETE` reject it in execution. Captured against eu-west-2

  An index-qualified `SELECT` inside `ExecuteTransaction` is rejected, as it is on DynamoDB. An LSI serves a projection naming an unprojected attribute from the base table, as a Query or a Scan of one does

Parameter placeholders (`?`) supported in all positions including nested list/map values.

**`RETURNING`:** honoured on `ExecuteStatement` (`DELETE ALL OLD *`, and `UPDATE` in all four `ALL`/`MODIFIED` × `OLD`/`NEW` variants, with `MODIFIED` excluding the key) and on `BatchExecuteStatement`; rejected inside `ExecuteTransaction` with a `ValidationException`. `DELETE` accepts only `RETURNING ALL OLD *` and rejects the other variants, matching DynamoDB.

**Batch and transaction shape:** `BatchExecuteStatement` and `ExecuteTransaction` reject a request that mixes reads with writes, and one that names the same item twice, reads included. Both raise a top-level `ValidationException` before any statement runs, each with its own message. A member that does not parse is reported against itself and does not stop the rest of a batch. Captured against eu-west-2.

**`ReturnConsumedCapacity`:** accepted on all three PartiQL surfaces. `BatchExecuteStatement` aggregates per table across the batch and charges a failed statement the write it attempted, sized on the row already stored.

**Batch member options:** `BatchStatementRequest` carries `ConsistentRead` and `ReturnValuesOnConditionCheckFailure`. `ConsistentRead` is per member and sets the rate that member's read is charged at, so a batch mixing the two sums both rates; it does not change which rows come back. When a member's `UPDATE` or `DELETE` fails its condition, `ReturnValuesOnConditionCheckFailure` set to `ALL_OLD` puts the item on that member's `Error`, as it does on an `ExecuteTransaction` statement's cancellation reason and on `ExecuteStatement`'s `ConditionalCheckFailedException`. `NONE`, a missing item and a duplicate `INSERT` carry no item. Captured against eu-west-2 and us-east-1. A batch `SELECT` must name the table's primary key and may not name an index; either shape is rejected against that member while the rest of the batch runs.

---

## Data Validation

| Validation | Status |
|------------|--------|
| Empty string rejection | Enforced on all write paths |
| Empty set rejection | Enforced on all write paths |
| Number precision (38 digits, ±1E+126 range) | Enforced on all write paths |
| Set deduplication (SS/NS/BS) | Enforced on all write paths |
| 400KB item size limit | Enforced: the finished item, key included, is at most 409,600 bytes, with nothing added for the statement. An `UpdateItem` expression is also held to a statement of at most 409,600 bytes: the attribute names in each SET and ADD target plus each value operand as given, with REMOVE, DELETE and path operands counting nothing. Both were measured in eu-west-2 and us-west-2 on 30 November 2026. A `TransactWriteItems` update is held to the same statement limit, refused with a top-level `ValidationException`, and so is `AttributeUpdates`, where each PUT and ADD costs the attribute name and the value given (eu-west-2 and us-west-2, 30 November and 1 December 2026). PartiQL `UPDATE` is measured by the finished item alone. Every route that writes an item counts its local secondary index entries towards the limit. DynamoDB was captured doing so on `PutItem`, `BatchWriteItem` and `UpdateItem`; transactions, PartiQL writes and imports follow by inference. An import refuses an item over the limit, which no DynamoDB capture covers |
| Attribute name length (65,535 bytes) | Enforced on `PutItem` for top-level attribute names, after the request's other checks |
| `ExpressionAttributeValues` total size (2 MB) | Enforced on `UpdateItem`, after the request's other checks |
| Key value size (2,048 bytes for a partition key, 1,024 for a sort key) | Enforced for table keys. Also enforced for a key attribute of a global or local secondary index that is not one of the table's own key attributes, on every route that writes an item: captured for a global index's partition key on `BatchWriteItem` and `UpdateItem`, inferred for the other routes and for the sort key's 1,024. A table key attribute that an index reuses keeps the table's limit. An update is held to it for the attributes its statement names |
| Unused ExpressionAttributeNames/Values | Rejected with ValidationException |
| ReturnValues parameter validation | Enforced (PutItem, DeleteItem accept only NONE/ALL_OLD) |
| Key attribute protection | UpdateItem, a TransactWriteItems Update and PartiQL UPDATE reject SET, REMOVE, ADD and DELETE on key attributes |
| BatchWriteItem duplicate key detection | Enforced |

---

## Where Dynoxide Exceeds DynamoDB Local

### Conformance advantages

DynamoDB Local fails a share of the suite that real DynamoDB passes, clustered in table- and index-name validation messages, tag operations, and validation ordering and error codes. For the current per-engine counts, broken down by tier, see the [live results](https://paritysuite.org).

### Capability advantages

| Capability | Notes |
|---|---|
| MCP server (55 tools, stdio + HTTP) | Exposes all DynamoDB operations as tools for coding agents |
| Embedded mode (direct Rust API) | `Database::memory()` - no HTTP, no serialisation overhead |
| Snapshots + auto-snapshot before destructive ops | Point-in-time save/restore for safe experimentation |
| OneTable data model integration | `--data-model` loads entity schemas for agent context |
| Anonymised import with rule-based anonymisation | Import DynamoDB exports with fake/mask/hash/redact rules |
| SQLCipher encryption at rest | `encryption` feature flag for encrypted databases |
| iOS/native embedding | No runtime dependencies - runs on platforms where Docker can't |
| Sub-millisecond startup, ~5 MB download | vs 1 to 2 seconds and a ~240 MB image for DynamoDB Local |

---

## Known Remaining Limitations

- **Single-shard stream model** - DescribeStream returns a single shard; `ExclusiveStartShardId` and `Limit` accepted but ignored
- **Number arithmetic precision** - uses `rust_decimal` for arbitrary-precision arithmetic, which may have minor differences from DynamoDB's proprietary implementation at extreme edge cases
- **Transaction contention errors** - `TransactionConflictException` and `TransactionInProgressException` not emulated (concurrent transaction contention doesn't apply to single-process emulator)
- **Which of two PartiQL refusals is reported** - when one statement holds both an operand of the wrong type for its operator (such as `size(s) < true`) and something refused as the statement is read, Dynoxide reports the second and DynamoDB reports the operand's type
- **Map order in a refused request's echo** - when a request too long to accept is echoed back in its error (`BatchWriteItem` over 25 requests, a transaction over 100 actions), each map lists its entries in the order of the Java hash map DynamoDB reads it into, sized to the map. Two entries that land in the same bucket are listed in the order they were sent on DynamoDB, and in name order on Dynoxide, because Dynoxide no longer has the sending order once the request is read

### Where AWS answers the same request differently

These two come from inside AWS, so Dynoxide picks one answer and keeps to it.
Captured in eu-west-2 and us-east-1 on 2026-10-09.

**1. `LastEvaluatedKey` on a page that ends at the last matching item.** When a
Query or Scan fills its `Limit` with the last item there is, AWS sometimes
returns a `LastEvaluatedKey` and sometimes does not. The same request answered
one way in eu-west-2 and the other in us-east-1, and two requests that differed
only in direction or `Select` answered differently in one region. Over a
partition of four items, some reads answered the same way on every walk, and
Dynoxide follows them. For the rest it picks one answer (captured in eu-west-2
and us-east-1 on 2026-11-06, 2026-11-13 and 2026-11-14):

- **No token on the last item's page.** This covers an ascending Query, or a
  PartiQL `SELECT` read by partition key, with no filter and a sort key
  condition that is absent or closed above (`BETWEEN`, `<=`, `<`, `=`),
  including a bound beyond the last item.
  - It holds on a table, a GSI and an LSI. On a GSI or an LSI, an ascending
    `>=` ends the same way.
  - On a multi-attribute GSI the sort key needs a condition: an equality on its
    first attribute ends this way.
  - A Query of a table with no sort key ends on its item's page too.
  - A three-item partition varied between walks. Dynoxide gives the no-token
    answer there too, the one eu-west-2 gave most often.
- **A trailing empty page.** This covers a descending read, a filtered read, a
  `>` on a table or an index, a `>=` on a table, and every Scan (46 items take
  47 pages at `Limit: 1` on AWS too).
  - `begins_with`, and a Query of a multi-attribute index by its partition
    attributes alone, vary on DynamoDB, and Dynoxide keeps the trailing page
    for them.
  - An index with no sort key hasn't been captured and pages as it did before.
    So does a PartiQL read of a table with no sort key, where DynamoDB also
    hands back a token on the item's page.

  Dynoxide returns a `LastEvaluatedKey` or `NextToken` whenever one of these
  fills its `Limit`, so the next request comes back empty, which AWS also does.
- A PartiQL read with an OR, with two conditions on the sort key, or written
  with a `NOT` (`NOT NOT pk = 'k'` is a scan on DynamoDB), keeps the rule it
  had: no `NextToken` when the page ends on the last of a set of sort keys or
  on a range's closed bound, and an empty page after it otherwise.

A page that ends because the data read reached 1 MB ends on the item that took
it there, and carries a `LastEvaluatedKey` when an item is waiting behind it.
When the item that reached 1 MB is the last one there is (captured in eu-west-2
and us-west-2 on 2026-11-29):

- A Scan returns a `LastEvaluatedKey` anyway, on AWS and on Dynoxide, and the
  next Scan comes back empty.
- A Query returned one for some partitions of a table and none for others, in
  both regions. On strongly consistent reads eu-west-2 gave none for three
  partitions of four and us-west-2 gave one for three of four. Dynoxide returns
  none.

AWS doesn't cut at a fixed byte either. Measured in item size, a Query page
ended when the items read reached 1,048,576 bytes at the latest, and often
sooner: the same items under two partition keys of one table were cut about
7 KB apart, and a partition of 250 items was cut about 10 KB short. Dynoxide
always ends the page when the items read reach 1,048,576 bytes. Its running
total can go up to about 10 KB further than AWS's before the cut, so a Dynoxide
page can hold one whole item more than AWS's, or several when the items are
small, and it is charged for them.

*What to do:* page until `LastEvaluatedKey` is absent, and treat an empty page
as the end.

**2. How a refused key schema is printed.** A request-model error that quotes a
key schema, such as a table key with three attributes, usually lists each
element as `KeySchemaElement(attributeName=pk, keyType=HASH)`. Some AWS hosts
print `com.amazonaws.dynamodb.v20120810.KeySchemaElement@ad28e71d` instead; both
forms came back from eu-west-2 within the same hour. Dynoxide prints the first.

*What to do:* match the constraint text (`Member must have length less than or
equal to 2`), not the list.

### Legacy Pre-2015 API Parameters

The legacy parameters that came before the expression API are implemented:

| Parameter | Supported | Notes |
|-----------|-----------|-------|
| `AttributeUpdates` (UpdateItem) | Yes | `PUT`, `ADD` and `DELETE` actions |
| `Expected` (PutItem, UpdateItem, DeleteItem) | Yes | `Value` and `Exists`, or a `ComparisonOperator` with `AttributeValueList` |
| `QueryFilter` (Query) / `ScanFilter` (Scan) | Yes | Every comparison operator: `EQ`, `NE`, `LE`, `LT`, `GE`, `GT`, `NULL`, `NOT_NULL`, `CONTAINS`, `NOT_CONTAINS`, `BEGINS_WITH`, `IN`, `BETWEEN` |
| `KeyConditions` (Query) | Yes | `EQ` on the partition key; `EQ`, `LE`, `LT`, `GE`, `GT`, `BEGINS_WITH` or `BETWEEN` on the sort key |
| `AttributesToGet` (GetItem, BatchGetItem, Query, Scan) | Yes | Returns the named top-level attributes |
| `ConditionalOperator` | Yes | `AND` or `OR` across the conditions in `Expected`, `QueryFilter` or `ScanFilter` |

A request that mixes a legacy parameter with its expression counterpart, such as `Expected` with `ConditionExpression`, is refused, as DynamoDB refuses it. The expression API (`UpdateExpression`, `ConditionExpression`, `FilterExpression`, `KeyConditionExpression`, `ProjectionExpression`) covers more, such as nested paths and functions, and is the one to use for new code.

---

## Data Types

All 10 DynamoDB types fully supported: `S`, `N`, `B`, `BOOL`, `NULL`, `SS`, `NS`, `BS`, `L`, `M`.

---

## Error Codes

Dynoxide returns DynamoDB's error codes, with the `__type` prefix DynamoDB uses for each: `com.amazon.coral.validate#` for `ValidationException`, `com.amazon.coral.service#` for `SerializationException`, and `com.amazonaws.dynamodb.v20120810#` for the rest:

`ResourceNotFoundException` · `ResourceInUseException` · `ValidationException` · `ConditionalCheckFailedException` (with optional Item) · `TransactionCanceledException` · `ItemCollectionSizeLimitExceededException` · `ProvisionedThroughputExceededException` · `LimitExceededException` · `DuplicateItemException` · `TableInUseException` · `TableAlreadyExistsException` · `TableNotFoundException` · `BackupInUseException` · `BackupNotFoundException` · `PointInTimeRecoveryUnavailableException` · `InvalidRestoreTimeException` · `PolicyNotFoundException` · `IdempotentParameterMismatchException` · `AccessDeniedException` · `SerializationException` · `InternalServerError`
