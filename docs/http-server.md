# HTTP Server

Start the server:

```sh
dynoxide --port 8000
```

With a persistent database:

```sh
dynoxide --db-path data.db --port 8000
```

With encryption (requires the `encrypted-server` build):

```sh
# Generate a key
openssl rand -hex 32 > key.hex
chmod 600 key.hex

# Start with key file
dynoxide --db-path data.db --encryption-key-file key.hex

# Or via environment variable
DYNOXIDE_ENCRYPTION_KEY=$(cat key.hex) dynoxide --db-path data.db
```

With tables pre-created from a schema:

```sh
# Generate schema
aws dynamodb describe-table --table-name Users > schema.json

# Start with schema
dynoxide --schema schema.json --port 8000
```

With a folder that stands in for S3, for StartBulkPutItems (see
[bulk put](bulk-put.md)):

```sh
dynoxide --db-path data.db --s3-root ./s3

# Or via environment variable
DYNOXIDE_S3_ROOT=./s3 dynoxide --db-path data.db
```

Then use the AWS CLI or any DynamoDB SDK pointed at localhost:

```sh
aws dynamodb list-tables --endpoint-url http://localhost:8000

aws dynamodb put-item \
  --endpoint-url http://localhost:8000 \
  --table-name Users \
  --item '{"pk": {"S": "user#1"}, "name": {"S": "Alice"}}'

aws dynamodb get-item \
  --endpoint-url http://localhost:8000 \
  --table-name Users \
  --key '{"pk": {"S": "user#1"}}'
```

Works with any language or SDK that supports custom endpoints: Python (boto3), Node.js (AWS SDK v3), Go, Java, etc.

## Calling Dynoxide from a browser page

A page served from your own machine can use the browser build of an AWS SDK
against Dynoxide with no extra setup:

```js
import { DynamoDBClient, ListTablesCommand } from "@aws-sdk/client-dynamodb";

const client = new DynamoDBClient({
  endpoint: "http://localhost:8000",
  region: "us-east-1",
  credentials: { accessKeyId: "local", secretAccessKey: "local" },
});

const { TableNames } = await client.send(new ListTablesCommand({}));
```

A browser names the page a request came from in the `Origin` header. From
1.8.2, Dynoxide answers a request that carries one only when it is a loopback
origin: `http` or `https`, with the host `localhost`, `127.0.0.1` or `[::1]`,
on any port. A dev server on `http://localhost:5173` is one. Any other origin
gets a `403` before any operation runs, on every method and path, the CORS
preflight included. A request with no `Origin` header, which is what SDKs
outside a browser and the AWS CLI send, is served as before.

Dynoxide doesn't verify request signatures, so the origin is all it has to
tell your own page from any other page open in the browser. Releases before
1.8.2 answered every origin
([GHSA-9hqg-j4p2-jj98](https://github.com/nubo-db/dynoxide/security/advisories/GHSA-9hqg-j4p2-jj98)).

### Allowing another origin

Some pages you own are not on a loopback origin: a dev server reached by a
LAN address or at `http://0.0.0.0:3000`, a name such as
`http://app.localhost:3000`, or a hosted tool pointed at your local
database. Name each one with `--cors-allow-origin`, which can be repeated:

```sh
dynoxide --cors-allow-origin http://dev.example:3000 \
         --cors-allow-origin https://tools.example
```

Each value is an origin as the browser sends it: a scheme, a host and an
optional port, with no path. The scheme and host must match exactly. With a
port, that port must match; without one, only the scheme's default port does,
so `https://tools.example` also matches `https://tools.example:443` and not
`https://tools.example:8443`. The loopback origins stay allowed. A value that
isn't an origin stops the server from starting, with a message that names it.

The flag is accepted by `dynoxide`, `dynoxide serve` and
`dynoxide import --serve`. In a container, pass it after the image name with
the rest of the command:

```sh
docker run --rm -p 8000:8000 ghcr.io/nubo-db/dynoxide \
  serve --host 0.0.0.0 --port 8000 --cors-allow-origin http://dev.example:3000
```

The npm, PyPI and PHP launchers pass no origin flag in 1.8.2. To call
Dynoxide from a page on a non-loopback origin, run the `dynoxide` binary
yourself with `--cors-allow-origin` and point the page at it.

A response to an allowed origin names that origin in
`Access-Control-Allow-Origin` and carries `Vary: Origin`. When a request is
refused, the `403` body says why and names the flag. A browser may not show
the body of a refused preflight, so look at the server's log: the first
refusal of each origin writes an error line to the server's log, for up to 16 origins in one run. After the
sixteenth, one more line says that later refusals are logged at debug level
only, so set `RUST_LOG=debug` to see them.

### Pages opened from a file

A page opened from a `file://` URL, or running in a sandboxed iframe, sends
`Origin: null`. `null` can't be allowed by name, and
`--cors-allow-origin null` is refused at startup. Serve the page from a
loopback port instead, for example with
`python3 -m http.server 8080 --bind 127.0.0.1`, and open it as
`http://localhost:8080`. That origin is one Dynoxide allows.

### Answering every origin

```sh
dynoxide --cors-allow-origin '*'
```

The quotes stop a POSIX shell or PowerShell expanding the `*`. In Windows
`cmd.exe`, write `"*"`: it passes single quotes through as part of the value,
and Dynoxide then refuses it.

`*` restores the behaviour of releases before 1.8.2: every origin is
answered, `null` included, with `Access-Control-Allow-Origin: *`. It wins
over any other value given with it. It also removes the protection, so while
the server runs, any page open in a browser on the machine can read and
change the database. [SECURITY.md](../SECURITY.md#the-dynamodb-http-listener)
sets out what the default does and doesn't defend against.

Rust programs that serve with `dynoxide::server` set the same thing through
`ServerOptions::with_allowed_origins`: see
[Using Dynoxide as a Rust library](library.md#browser-origins).

## Strict timing

By default a table or an index is ready as soon as the request that makes it
returns, so test code can create a table and use it in the next line. To have
tables and indexes pass through DynamoDB's `CREATING`, `UPDATING` and
`DELETING` states instead, with the refusals DynamoDB gives meanwhile:

```sh
dynoxide --strict-timing

# Or via environment variable
DYNOXIDE_STRICT_TIMING=1 dynoxide
```

Any value of `DYNOXIDE_STRICT_TIMING` turns it on except an empty one, `0`,
`f`, `false`, `n`, `no` and `off`.

A state ends when its table is described, which an SDK table waiter does, or
after a few other requests about the table, and never after a delay. Tables from `--schema` are ready at startup either way.
[Strict timing](compatibility-summary.md#strict-timing) in the compatibility
summary says what the setting covers and what each request answers.

## Logging

Without `--log`, Dynoxide prints its informational startup and shutdown
messages to stderr. Quiet mode suppresses them:

```sh
dynoxide --log quiet --port 8000
```

With `--mcp`, quiet mode also covers the MCP listening line and the
`Loaded data model` line. Two MCP lines still print, because they are about
access rather than progress: the warning that `--mcp-no-auth` has turned
authentication off, and the message showing a newly generated token. Errors
always print.

Quiet mode removes the `Dynoxide listening on ...` line, so a script that waits
for Dynoxide to come up should wait on the port or on `GET /` rather than on
that line.

With `--port 0` the OS assigns a free port, and the startup line reports the
port it assigned. A test harness that runs several servers at once can start
each on port 0 and read its port from that line, rather than choosing a free
port itself and racing other processes to bind it. That needs the default
logging mode, since quiet mode removes the line.

A fixed `--port` that is already taken exits with status `4` rather than `1`,
so a script can tell that apart from other startup failures.
[Troubleshooting](troubleshooting.md#port-8000-is-already-in-use-detected-listener-on-1270018000)
covers what counts as taken.

`RUST_LOG` continues to control tracing independently.
