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
stream label. The Rust API, the MCP tools and the wasm build sign nothing, and
still use the region `dynoxide`.

Each stream has one shard. Its ID has DynamoDB's shape, such as
`shardId-00000001795697354493-ebb9c0b7`, and stays the same for the life of the
stream. Releases before 1.8.1 returned `shardId-00000001-` followed by the table
name, and GetShardIterator still accepts that form. Any other ID is refused with
`ResourceNotFoundException`, as DynamoDB refuses it.

A shard has a `StartingSequenceNumber` from the moment its stream is enabled,
below the number of the first record written to it, and no
`EndingSequenceNumber` while the stream is enabled.

## Disabling a stream and enabling another

To change a stream's view type, disable the stream and enable it again. Enabling
a stream that is already enabled fails with `ValidationException`, as it does on
DynamoDB.

A disabled stream stays, as it does on DynamoDB:

- DescribeStream reports it as `DISABLED`, with the view type and shard it had.
  The shard is closed: it has an `EndingSequenceNumber`.
- DescribeTable has no `StreamSpecification` and keeps the stream's ARN as
  `LatestStreamArn`.
- Its records can still be read. GetRecords returns no `NextShardIterator` on
  the page that ends the shard, which is the first page with fewer records than
  its `Limit`. A reader that stops when it gets no `NextShardIterator` has read
  everything. An open shard always returns one, with an empty page too.
- Enabling a stream again makes a second stream, with its own ARN, shard and
  view type. It starts empty, and the first stream keeps the records written
  while it was enabled. ListStreams lists both, the older first.

Dynoxide keeps a disabled stream and its records for as long as the table
exists. Deleting the table deletes its streams, and a table created again under
the name starts with none.

Two cases still return an earlier table's records
([#363](https://github.com/nubo-db/dynoxide/issues/363)): an iterator handed out
before a table was deleted, used once a table of that name exists again, and a
stream in a database file where a release before 1.9.0 deleted a table and
created it again.

A database file from a release before 1.9.0 needs no migration. A stream that
release disabled was answered as missing, and is now listed as `DISABLED`.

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

