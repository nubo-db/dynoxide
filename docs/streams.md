# DynamoDB Streams

Dynoxide supports DynamoDB Streams with all four view types: `NEW_IMAGE`, `OLD_IMAGE`, `NEW_AND_OLD_IMAGES`, and `KEYS_ONLY`.

## Enabling streams

Streams are enabled per table with `StreamSpecification` in `CreateTable` or `UpdateTable`, as on real DynamoDB:

```sh
# Via AWS CLI
aws dynamodb create-table \
  --endpoint-url http://localhost:8000 \
  --table-name Events \
  --key-schema AttributeName=pk,KeyType=HASH \
  --attribute-definitions AttributeName=pk,AttributeType=S \
  --billing-mode PAY_PER_REQUEST \
  --stream-specification StreamEnabled=true,StreamViewType=NEW_AND_OLD_IMAGES

# Enable on an existing table
aws dynamodb update-table \
  --endpoint-url http://localhost:8000 \
  --table-name Events \
  --stream-specification StreamEnabled=true,StreamViewType=NEW_AND_OLD_IMAGES
```

Via the MCP server, pass `stream_specification` to `create_table` or `update_table`.

## Reading stream records

```sh
# List streams
aws dynamodbstreams list-streams --endpoint-url http://localhost:8000

# Describe a stream to get shard IDs
aws dynamodbstreams describe-stream \
  --endpoint-url http://localhost:8000 \
  --stream-arn arn:aws:dynamodb:us-east-1:000000000000:table/Events/stream/...

# Get a shard iterator and read records
aws dynamodbstreams get-shard-iterator \
  --endpoint-url http://localhost:8000 \
  --stream-arn <stream-arn> \
  --shard-id <shard-id> \
  --shard-iterator-type TRIM_HORIZON
```

Over HTTP, a stream's ARN and each record's `awsRegion` carry the region the
request was signed for, as they do on DynamoDB: `us-east-1` above if that is
the region the CLI is configured with. The account is always `000000000000`.
Data isn't split by region, so a client signing for another region reads the
same stream and sees its own region in the ARN. A record stores no region, so
its `awsRegion` is the region of the request that reads it.

DescribeStream and GetShardIterator read the table name and the stream label
from a stream ARN, and not its region or account. One carrying a different
region still works, including the `arn:aws:dynamodb:dynoxide:...` ARNs that
releases before 1.9.0 returned to every caller. DescribeStream echoes the ARN as
it was sent. ListStreams matches `ExclusiveStartStreamArn` on its table and
stream label. The Rust API, the MCP tools and the wasm engine's `execute` sign
nothing, and still use the region `dynoxide`. The wasm engine's `dispatchHttp`
uses the region a request was signed for, as the server does.

Each stream has one shard. Its ID has DynamoDB's shape, such as
`shardId-00000001795697354493-ebb9c0b7`, and stays the same for the life of the
stream. Releases before 1.8.1 returned `shardId-00000001-` followed by the table
name, and GetShardIterator still accepts that form through the ARN of any of
the table's streams, reading that stream's records. Any other ID, an earlier
stream's shard asked for through a later stream's ARN included, is refused with
`ResourceNotFoundException`, as DynamoDB refuses it.

A shard has a `StartingSequenceNumber` from the moment its stream is enabled,
below the number of the first record written to it, and no
`EndingSequenceNumber` while the stream is enabled. `TRIM_HORIZON` starts there,
and `AT_SEQUENCE_NUMBER` and `AFTER_SEQUENCE_NUMBER` accept that number too.

### Reading from a time

`AT_TIMESTAMP` with a `Timestamp`, in seconds since the epoch, starts at the
first record written at or after that time:

```sh
aws dynamodbstreams get-shard-iterator \
  --endpoint-url http://localhost:8000 \
  --stream-arn <stream-arn> \
  --shard-id <shard-id> \
  --shard-iterator-type AT_TIMESTAMP \
  --timestamp 1796000000.25
```

DynamoDB compares the time with each record's write time to the millisecond,
not with the whole second its `ApproximateCreationDateTime` shows, so a record
written at 12:00:00.200 is returned for a time of 12:00:00.200 and not for
12:00:00.201. Dynoxide does the same. Records written by a release before
1.9.0 hold whole seconds only, and count as written at the last millisecond of
their second, so a time anywhere in that second still returns them.

- A time before the stream's first record, `1` included, starts where
  `TRIM_HORIZON` does.
- A time after the last record of an enabled stream returns no records and a
  `NextShardIterator` that reads the next record written. On a disabled
  stream it returns no records and no `NextShardIterator`.
- A missing `Timestamp`, `null`, `0` or a negative one is refused with `Valid
  timestamp must be provided when the iterator type is AT_TIMESTAMP`, and a
  time more than a second after the server's clock with `Timestamp parameter
  cannot be greater than the current timestamp`. A time in epoch milliseconds
  is in the far future, so it gets the second refusal.
- A `Timestamp` with any other iterator type, and a `SequenceNumber` with
  `AT_TIMESTAMP`, are refused, as DynamoDB refuses them. A `Timestamp` that
  isn't a JSON number is refused as the request is read, with a
  `SerializationException` such as `STRING_VALUE cannot be converted to
  Date`.

These answers were captured on DynamoDB in eu-west-2 and us-west-2 on 2
December 2026. DynamoDB accepted a time 1 second ahead of its clock and
refused one 2 seconds ahead; Dynoxide's allowance of exactly 1 second is an
inference from that.

## Disabling a stream and enabling another

To change a stream's view type, disable the stream and enable it again. Enabling
a stream that is already enabled fails with `ValidationException`, as it does on
DynamoDB.

A disabled stream stays, as it does on DynamoDB:

- DescribeStream reports it as `DISABLED`, with the view type and shard it had.
  The shard is closed: it has an `EndingSequenceNumber`, the number of its last
  record, or its `StartingSequenceNumber` if it took none.
- DescribeTable has no `StreamSpecification` and keeps the stream's ARN as
  `LatestStreamArn`.
- Its records can still be read. GetRecords returns no `NextShardIterator` on
  the page that reaches the end of the shard, so a reader that stops when it
  gets no `NextShardIterator` has read everything. An open shard always returns
  one, with an empty page too.
- Enabling a stream again makes a second stream, with its own ARN, shard and
  view type. It starts empty, and the first stream keeps the records written
  while it was enabled, each with that stream's view type. An iterator handed
  out on the first stream reads only its records, however long it is kept.
- ListStreams lists every stream a table has had, newest first.

Deleting a table keeps its streams, as on DynamoDB: they are still listed, and
the one it had enabled is described as `DISABLED` from then on. A table created
again under the name gets a new stream, which starts empty, and ListStreams
lists it first, before the deleted table's. Dynoxide also keeps a deleted
table's stream records readable through its streams' ARNs, where DynamoDB's
reads of them were inconsistent.

Dynoxide keeps every stream and its records. DynamoDB removes a stream's
records after 24 hours.

The first writable open by 1.9.0 of a database file from an earlier release
records each table's stream, enabled or disabled, and that stream holds the
records stored before, apart from a deleted table's (see below). Stop any older Dynoxide process using the file first, as
[the upgrade steps](installation.md#upgrading-to-190) say. A stream an earlier
release disabled was answered as missing, and is now listed as `DISABLED`.

Earlier releases kept no record of a deleted table, so a table deleted before
the upgrade gets no stream and isn't listed. Where an earlier release deleted a
table and created it again with a stream, that table has one stream holding the
records of both. Created again without a stream, it has none, and a stream
enabled on it later starts empty, so the deleted table's records aren't read
through any stream, as they weren't before the upgrade.

An iterator handed out by an earlier release reads the stream that holds its
position, or, from the start, the table's current stream. The shard IDs earlier
releases used, `shardId-00000001-<table>` and the form an import used before
1.5.0, name no stream: given with any of the table's stream ARNs, they read
that stream's records.

## Tags on a stream

TagResource, UntagResource and ListTagsOfResource take a stream's ARN, and work
on tags that belong to the stream. A stream's tags and its table's are separate,
as on DynamoDB, and a disabled stream keeps its own.

## Streams with import

If the `--schema` file (DescribeTable JSON) contains a `StreamSpecification`, the imported table gets streams enabled with the same settings as the source table. No extra flags are needed:

```json
{
  "Table": {
    "TableName": "Events",
    "StreamSpecification": {
      "StreamEnabled": true,
      "StreamViewType": "NEW_AND_OLD_IMAGES"
    }
  }
}
```

Imported items don't generate stream records by default, because bulk import skips stream recording for speed. Writes made after the import finishes are recorded as normal.

