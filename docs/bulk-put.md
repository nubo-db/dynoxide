# Bulk put

DynamoDB's StartBulkPutItems loads files from S3 into a table in the
background, writing each record as PutItem would. Dynoxide serves it, with
DescribeBulkOperation, ListBulkOperations and CancelBulkOperation, and reads
the files from a local folder that stands in for S3.

## Setting the folder

Start Dynoxide with `--s3-root <folder>`, or set `DYNOXIDE_S3_ROOT`:

```sh
dynoxide serve --db-path data.db --s3-root ./s3
dynoxide mcp --s3-root ./s3
DYNOXIDE_S3_ROOT=./s3 dynoxide --port 8000
```

The flag works on the top-level command, `serve`, `mcp`, and `import` with
`--serve` or `--mcp`. A library sets it with `Database::with_s3_root` (see
[the library guide](library.md#bulk-put)). A path that isn't an existing
folder stops Dynoxide from starting, naming the path, and so does the
setting itself on a build without the `bulk-put` feature. No request can
change the folder.

Anyone who can send requests to the server can load any file under the
folder into a table, and can make Dynoxide write report files below it.
Point it at a folder that holds only data meant for loading. Without the
setting, Dynoxide touches nothing on disk for a bulk put: the start is
accepted and the operation ends `FAILED` with `S3AccessDenied`, and a message
saying how to set the folder.

## Buckets and keys

Bucket `landing` is the folder `landing` directly inside the root, and an
object's key is its path below that folder, with `/` between the parts. So
with `--s3-root ./s3`, the object `s3://landing/exports/2026-12/part-1.json`
is the file `./s3/landing/exports/2026-12/part-1.json`.

`S3KeyPrefix` is a string prefix on keys, as on S3, not a folder:
`exports/2026` reads `exports/2026-12/part-1.json` and `exports/2026.json`.
With no prefix, every object in the bucket is read. Objects are read in byte
order of their keys, as S3 lists them.

Only regular files are objects. Dynoxide skips:

- symbolic links, which it never follows;
- anything with a path part starting with `.`, file or folder, so `.git/`,
  `.DS_Store` and Dynoxide's own temporary files are never input;
- names that aren't valid UTF-8, which can't be S3 keys.

A bucket folder that is a symbolic link, or missing, ends the operation
`FAILED` with `S3AccessDenied`. Reports are written to folders Dynoxide makes
one part at a time below the output bucket's folder, and a symbolic link
anywhere on the way fails the operation before any folder is made. On Unix
each input file opened must be the file the listing found (same device and
inode), and it is opened without waiting, so a named pipe put in its place is
refused at once rather than holding the operation until something writes to
it. Windows has no stable file id in the standard library, so there the
path is checked again after the open, which is weaker.

Dynoxide also checks that a path hasn't been swapped for a link between the
check and its use:

- Each folder the listing reads must still be the folder it found once it
  has been read, or the listing fails with `S3AccessDenied`.
- Report and manifest files are always new files. A file or link already at
  the name is refused, so nothing is written through it.
- Once a file has been made, every folder on the way to it must still be the
  one checked, or the operation fails before anything is written to the file.

The standard library opens by path, so these checks don't close the gap
entirely. A folder swapped for a link and back again between a check and an
open goes unnoticed. A swap caught after a file is made can still leave that
file, empty, wherever the link pointed. Either needs someone with write
access inside the root while the operation runs, so treat write access to the
root as write access to whatever the Dynoxide process can write.

## Formats

Each object is one record per line. Blank lines are skipped and take no item
index. In DynamoDB JSON a record looks like this:

```json
{"Item": {"pk": {"S": "user#1"}, "n": {"N": "1"}}}
{"Item": {"pk": {"S": "user#2"}}, "ConditionExpression": "attribute_not_exists(pk)"}
```

`Item` is required; `ConditionExpression`, `ExpressionAttributeNames` and
`ExpressionAttributeValues` are optional. In Amazon Ion text, each line holds
one struct with the same fields, with `$dynamodb_SS`, `$dynamodb_NS` and
`$dynamodb_BS` annotations on lists for sets:

```
$ion_1_0 {Item:{pk:"user#3",n:1.5,tags:$dynamodb_SS::["a","b"]}}
```

`InputCompressionType` `GZIP` and `ZSTD` apply to the whole object. A line
can be up to 4 MiB and an object can decompress to 50 GB.

The default build reads both formats. Two Cargo features carry them:

- `bulk-put` reads DynamoDB JSON, plain or compressed, using the `flate2` and
  `zstd` crates the import already uses;
- `bulk-put-ion` adds Ion, and the `ion-rs` dependency.

Without `bulk-put`, the four operations still answer, so Describe and List
work on operations another build ran, but StartBulkPutItems is refused with
`ValidationException`: `This Dynoxide build was compiled without the
bulk-put feature, which StartBulkPutItems needs`. With `bulk-put` and not
`bulk-put-ion`, a start with `InputFormat: ION` is refused the same way. Bulk
put isn't in the WebAssembly build.

## Starting and following an operation

StartBulkPutItems checks the request, records the operation and starts a
thread for it, then answers with the operation `IN_PROGRESS`. Any SDK whose
version has the operation can send it; over HTTP the target is
`DynamoDB_20120810.StartBulkPutItems`, with a body like:

```json
{
  "ClientToken": "load-2026-12-03",
  "TableName": "Things",
  "InputS3Configuration": {
    "S3Bucket": "landing",
    "S3KeyPrefix": "exports/2026-12/",
    "InputFormat": "DYNAMODB_JSON",
    "InputCompressionType": "NONE"
  },
  "OutputS3Configuration": {
    "S3Bucket": "reports",
    "S3KeyPrefix": "runs",
    "OutputType": ["ERROR", "CONDITION_CHECK_FAILURE"]
  }
}
```

The MCP server has the same four as tools: see [the MCP guide](mcp.md#bulk-put).

DescribeBulkOperation shows the counts as they go. The status moves from
`IN_PROGRESS` to one of:

- `COMPLETED`: every object read, no failed items;
- `COMPLETED_WITH_ERRORS`: every object read, some records refused or some
  objects stopped part way;
- `CANCELLED`: CancelBulkOperation asked it to stop (it reads `CANCELLING`
  until the worker sees the request at its next page);
- `FAILED`: it couldn't carry on, with a `FailureCode` and `FailureMessage`.

Items written before an operation ended stay in the table, whatever the
status. `ProcessedItemCount` counts every record read, including condition
failures and refused records; `FailedItemCount` counts the refused ones and
each stopped object, and not condition failures.

The worker writes up to 100 records, or 1 MiB of them counting each
record's condition, names and values as well as its item, while it holds the
database's write lock, then lets other requests in, so a request waits at
most one page for it. Each record goes through PutItem, so it writes stream
records, index entries and, with point-in-time recovery on, the restore
journal, as a PutItem call would. `MaxWriteRequestUnits` and
`PerformanceTier` are checked, stored and echoed, and change nothing:
Dynoxide doesn't throttle.

One live operation is allowed per table, and five per performance tier
across the database file.

## How fast it writes

On an Apple M4 laptop, 100,000 records of 200-byte items in one DynamoDB
JSON object (241 bytes a line), into a file-backed table with a
`NEW_AND_OLD_IMAGES` stream, took 11.0 and 11.1 seconds from start to
`COMPLETED` over the HTTP server, about 9,000 items a second. The same
object into a table without a stream took 7.7 and 8.4 seconds.

## Reports

Reports go under the output bucket and prefix, in DynamoDB's layout:

```
runs/AWSDynamoDB/BulkOperation/000000000000:<id>/manifest-files.json
runs/AWSDynamoDB/BulkOperation/000000000000:<id>-0/output/errors/output-00000.json.gz
runs/AWSDynamoDB/BulkOperation/000000000000:<id>-0/output/condition-check-failures/output-00000.json.gz
```

With no output prefix, `AWSDynamoDB/` sits at the top of the bucket. A
report file is written only when a record belongs in it, and only for the
types `OutputType` asks for. Each report is gzip JSON Lines, one line per
record with its `itemLocation` (`inputSourceArn` and `itemIndex`), its
`errorMessages`, and `newImage` and `oldImage` where DynamoDB gives them. A
new file starts after 200 MiB of uncompressed output.

The manifest has one line per input object with its `fileProcessingStatus`
(`FULLY_PROCESSED`, `PARTIALLY_PROCESSED` or `NOT_PROCESSED`), the item
indexes it processed and its `etag`, the MD5 of the file's bytes. It is
written once the outcome is known, under a temporary name then renamed, and
before the final status is stored.

Each page of a report is appended as its own gzip member and synced before
the page's counts are stored, so a report never misses an item the counts
include, unless the report couldn't be written at all (see below). If the
process dies, the reports keep every member synced so far
(the last one may be torn), and there may be no manifest.

## What a crash or shutdown leaves

An operation belongs to the process that started it, which renews a 60-second
lease on it while it runs. If that process dies, the operation reads `FAILED`,
`InternalServerError`, `The Dynoxide process running this bulk operation
stopped before it finished. Items it wrote stay in the table.` once the
lease runs out, so after a crash a new operation on the same table can start
within 60 seconds. A restarted Dynoxide counts as another process. The
worker renews the lease every 10 seconds. It reads an object 16 MiB at a
time, counting both the bytes as stored and the bytes once decompressed, and
between reads checks for a shutdown and renews the lease when it's due, which
is also when it sees a cancel. So a long run of blank lines, one very long
line, or compressed data that decompresses to nothing, such as empty gzip
members, can't hold it up for more than about 10 seconds.

The lease runs by the wall clock, and the worker paces its renewals by a
clock that stops while the machine sleeps. If the machine sleeps, or its
clock is set forward, the lease can pass while the worker still runs. The
worker then renews it and carries on, unless another process has ended the
operation in the meantime, as a start on the same table does. Until then,
another process reading the same file reads the operation as `FAILED`, and
reads it as running again once it is renewed.

The `dynoxide` binary stops its operations when its server shuts down, on
Ctrl-C or SIGTERM: each reads `FAILED`, `InternalServerError`, `Dynoxide shut
down before this bulk operation finished. Items it wrote stay in the table.`,
and a restart can start a new one on the table straight away. A library
calls `Database::stop_bulk_operations` for the same. That last write is tried
again for up to 2 seconds if the database file can't be written. If it still
can't be, the operation is left as it was: it reads `FAILED` with the message
for a process that stopped once its lease runs out, and the table can take a
new operation from then on.

Nothing resumes. PutItem commits each item, so after a crash the counts can
miss up to one page of items that are in the table.

A database file whose operation is running can be snapshotted and restored.
A restore through the same `Database` (MCP `restore_snapshot` or
`Database::restore_from`) after the worker has written since the snapshot
stops the operation, which then reads `FAILED` as if its process had stopped.
One gap is left: if another process takes a snapshot in the middle of a page
and restores it before that page's counts are stored, the counts include
items the restore removed.

If the worker can't take the write lock for 60 seconds because something in
its own process holds it, such as a snapshot or `VACUUM` of a large file,
another process sharing the file can count the operation as stopped and
start a new one on the table. The first worker notices at its next write and
stops, after at most the page it holds.

## Differences from DynamoDB

These differences are known. Most come from the folder standing in for S3,
or are Dynoxide's own choices where DynamoDB's answer hasn't been captured.

- **Files, not S3.** Bucket and key mapping as above: symbolic links, `.`
  paths and non-UTF-8 names are skipped. On a case-insensitive file system,
  buckets whose names differ only in case share a folder. Empty parts of an
  output prefix are skipped, so `a//b` writes to the same folder as `a/b`.
- **`S3BucketOwner`** is checked against its pattern and echoed, and not
  compared with anything. **`S3SseAlgorithm` and `S3SseKmsKeyId`** are checked
  by DynamoDB's rules and echoed, and reports are written unencrypted.
- **Windows output folders** write the `:` in `000000000000:<id>` as `%3A`,
  which Windows file names need.
- **No throttling and no time limit.** `MaxWriteRequestUnits` and
  `PerformanceTier` change nothing, and `Timeout` is never the failure code.
- **The limits checked after the start** (more than 50,000 objects, an object
  over 5 GB, more than 100 GB for Standard or 1 TB for Accelerated) end the
  operation `FAILED` with `S3ObjectsCountLimitExceeded`, `InputObjectTooLarge`
  or `SizeLimitExceeded` and messages of Dynoxide's own. The listing stops
  as soon as it finds the 50,001st object, and every 1,000 folder entries it
  checks for a shutdown and renews the lease when it's due, as reading does.
- **An unreachable bucket or object, or a report that can't be written,**
  ends the operation `FAILED` with `S3AccessDenied` and a message naming the
  bucket and key, starting `Manifest is not available.` when the manifest is
  the file that couldn't be written. An object that changes size or
  modification time while the operation runs ends it with
  `ObjectModifiedInS3DuringImport`; records written from it stay, and nothing
  past its size at the listing is read.
- **An index added during a run ends the run,** however late, with
  `ResourceInUseException`. DynamoDB was captured doing so for a GSI added
  before any item was written; Dynoxide applies it at any point. An index
  dropped and made again under its name with a different key schema or
  projection counts as added, which DynamoDB hasn't been captured doing. One
  made again with the same definition doesn't, because nothing in the
  table's record tells the two apart.
- **A storage fault** (another process holding the file locked) is retried
  for up to 35 seconds, then ends the operation `FAILED` with
  `InternalServerError`. An internal error in the worker ends it the same
  way.
- **A cancel that arrives after every object has been read** leaves the
  completed status, since nothing is left to stop.
- **The second start on a table** gets `ResourceInUseException`, and the sixth
  live start in a tier `LimitExceededException`, with messages of Dynoxide's
  own.
- **ListBulkOperations' `NextToken`** is Dynoxide's own: 160 hex characters,
  as DynamoDB's are. A token of the right form that Dynoxide didn't issue is
  refused with `ValidationException`. Operations older than 90 days are left
  out of the list and kept, and Describe still answers for them.
- **An operation's ARN** must match in full: the same id under another region
  or account is a different operation, and not found.
- **Usage.** `BulkOperationUsage` counts each written item with a 1,024-byte
  minimum, on the table and each GSI and LSI it reaches, and vector index
  bytes as `BulkPutVectorBytes`. A condition failure counts the existing
  item's size, or 1,024 bytes when there is none, on the table and no index.
- **Messages Dynoxide writes itself,** where DynamoDB's haven't been
  captured: invalid Ion text, two Ion values on a line, a `$ion_1_1`
  marker, and an Ion number of more than 1,000 digits, which the Ion
  reader can misread (`Invalid Ion text.`), a decompression error (`Unable to decompress
  the object.`), each followed by `Remainder of the file will not be
  processed.`, and a line over 4 MiB, which takes PutItem's `Item size has
  exceeded the maximum allowed size`.

Where DynamoDB's answer hasn't been captured, Dynoxide makes these choices:

- **Starting.** A start on a table still being created, or with an LSI being
  created (both under strict timing), or with a vector index in its creation
  window, gets the captured answer for a GSI being created:
  `ResourceInUseException`, `Table has ongoing index operations, please wait
  and try again`. `ClientToken` has no length limit (tokens of 1,000
  characters were accepted). Two starts with one token are the same start
  when their table name, input, output (report types as a set), write units
  and tier match, with `InputCompressionType` `NONE` and `PerformanceTier`
  `STANDARD` standing in for absent ones. Parameter faults not captured use
  the model's `1 validation error detected` form, with enum values listed in
  the order the captured ones are, and a request with several faults is
  answered for the first in the model's member order.
- **ARNs.** `arn:aws:dynamodb:<region>:<12 digits>:bulk-operation/<14
  digits>-<8 hex>` is a well-formed ARN, answered `ResourceNotFoundException`
  when unknown. Anything else is `Invalid Bulk operation ARN`.
- **Cancelling.** A second cancel of a running operation answers
  `CANCELLING` again. A cancel of an operation that ended with another status
  is refused as for `COMPLETED`, naming that status. Cancelling an operation
  whose process stopped stores its `FAILED` status and is refused the same
  way.
- **Byte counts.** `TotalInputBytes` and `ProcessedInputBytes` appear once an
  operation has ended, if its input was listed, and are left out for
  `CANCELLED` and for an index added during the run.
- **The manifest.** The object an operation ended in is
  `PARTIALLY_PROCESSED` with the range of the records written or refused
  before the end, however it ended, or `NOT_PROCESSED` with `[]` when none
  was; objects never reached are `NOT_PROCESSED` with `[]`. Only an object
  read to its end has an `etag`, so after a failure, a cancel or a shutdown
  the objects not read to their end have none.
  After an internal error in the worker there is no manifest, and none is
  written once a shutdown has ended the operation without its worker.
- **A report that can't be written** ends the operation, and the page whose
  report failed is still counted, since its items are in the table. Its
  report lines are lost.
- **Ion.** A line holding only `$ion_1_0` is skipped like a blank line. Typed
  nulls follow the captured message's list: `null.list` and `null.struct`
  are NULL, and `null.bool`, `null.decimal`, `null.blob` and the rest stop
  the object as `null.string` does. A duplicate attribute inside a nested
  struct is refused like a top-level one, naming its path.
- **Record faults not captured,** a mistyped AttributeValue and a line over
  4 MiB, carry no images. Invalid UTF-8 in a DynamoDB JSON object takes
  `Unexpected token.` Every condition expression message drops PutItem's
  `Invalid ConditionExpression: ` prefix, as the two captured ones do.
- **Strict timing.** A bulk put's writes aren't requests about the table, so
  they don't move a strict-timing state on.
- **Lists.** Operations that started in the same millisecond are listed by
  id, highest first.
- **Reports.** The job folder is always `<id>-0`, report files are numbered
  from `output-00000` up, and the 200 MiB at which a new one starts is
  measured before compression.
- **Streams.** Records a bulk put writes carry their write time to the
  millisecond for `AT_TIMESTAMP`, as PutItem's do, and show it in whole
  seconds as `ApproximateCreationDateTime`.
