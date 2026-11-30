# Differences from DynamoDB

Dynoxide aims to answer every request the way DynamoDB does, and the
[conformance suite](https://paritysuite.org) measures how close it gets. This
page lists the places it knowingly doesn't, so you can tell a known difference
from a bug. The [compatibility summary](compatibility-summary.md) has the
detail behind each one.

## Operations it doesn't have

Dynoxide serves every DynamoDB operation that makes sense on one machine. The
rest are cloud infrastructure: backups and point-in-time restore, global
tables, Kinesis streaming, table import and export, reserved capacity, resource
policies and a few more. Calling one returns `UnknownOperationException`. The
[full list](compatibility-summary.md#not-implemented) is in the compatibility
summary.

## Behaviour that differs because it's one process

- **Every read is strongly consistent.** `ConsistentRead` is accepted and
  changes nothing, because SQLite is consistent anyway. You can't reproduce a
  stale, eventually consistent read.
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
- **`VectorSearchRequestBytes`** is Dynoxide's own figure, not AWS's. The two
  agree that a search returning one small entry reports the 1,024-byte floor.
  AWS reported more for 25 results than for one, and Dynoxide does too once the
  entries returned pass 1,024 bytes in total. Above the floor the two figures
  differ. In the one search where it was checked, AWS also reported more when
  a `ProjectionExpression` returned the vector attribute than when it returned
  the key alone. Dynoxide reports the same for both.

[Four things about vector search that will never match AWS](compatibility-summary.md#four-things-about-vector-search-that-will-never-match-aws)
has the detail.

## Where AWS itself isn't consistent

Some answers vary between AWS regions, or between two hosts in the same
region. For these Dynoxide picks one answer and keeps to it, so a test
shouldn't depend on either:

- **Scan order across partitions.** Don't depend on which partition a `Scan`
  reaches first.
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
