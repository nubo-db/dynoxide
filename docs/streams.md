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

DescribeStream and GetShardIterator read the table name from a stream ARN and
nothing else, so one carrying a different region still works, including the
`arn:aws:dynamodb:dynoxide:...` ARNs that releases before 1.9.0 returned to
every caller. DescribeStream echoes the ARN as it was sent. ListStreams matches
`ExclusiveStartStreamArn` on its table and stream label. The Rust API, the MCP
tools and the wasm build sign nothing, and still use the region `dynoxide`.

Each stream has one shard. Its ID has DynamoDB's shape, such as
`shardId-00000001795697354493-ebb9c0b7`, and stays the same for the life of the
stream. Releases before 1.8.1 returned `shardId-00000001-` followed by the table
name, and GetShardIterator still accepts that form. Any other ID is refused with
`ResourceNotFoundException`, as DynamoDB refuses it.

To change a stream's view type, disable the stream and enable it again. Enabling
a stream that is already enabled fails with `ValidationException`, as it does on
DynamoDB, and the new stream has a new ARN and shard ID. Unlike on DynamoDB, the
new stream also returns the records the earlier one held, and so does a stream
on a table recreated with the same name
([#363](https://github.com/nubo-db/dynoxide/issues/363)).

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

