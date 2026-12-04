# Dynoxide

A DynamoDB emulator backed by SQLite, verified against real AWS by a public conformance suite. A single static binary that starts in milliseconds, with no runtime or database to install.

## Install

```sh
npm install --save-dev dynoxide
```

Or run directly without installing:

```sh
npx dynoxide --port 8000
```

## Usage

Start an HTTP server:

```sh
dynoxide --port 8000
```

With a persistent database:

```sh
dynoxide --db-path data.db --port 8000
```

Then point any DynamoDB SDK at `http://localhost:8000`:

```sh
aws dynamodb list-tables --endpoint-url http://localhost:8000
```

## Starting a server from your tests

`start()` runs Dynoxide, on a free port by default, and returns its endpoint, region and credentials. The server stops when you call `stop()`, and also when the Node process exits, however it exits.

```js
import { start } from "dynoxide";
import { DynamoDBClient, ListTablesCommand } from "@aws-sdk/client-dynamodb";

const server = await start();
const client = new DynamoDBClient({
  endpoint: server.endpoint,
  region: server.region,
  credentials: server.credentials,
});

const { TableNames } = await client.send(new ListTablesCommand({}));
console.log(TableNames);

await server.stop();
```

The options are all optional:

| Option | |
|---|---|
| `dbPath` | A database file that survives a restart. Give each server its own file. Without it, the database lives in memory. |
| `schema` | A schema file whose tables exist before the server is ready. |
| `strictTiming` | `true` makes tables and indexes pass through DynamoDB's `CREATING`, `UPDATING` and `DELETING` states, so code that uses a table before it's ready fails as it would against DynamoDB. A state ends when the table has been described, which an SDK waiter such as `waitUntilTableExists` does. Off by default: a new table is ready at once. Tables from `schema` are ready either way. Needs Dynoxide 1.9.0 or later. See [Strict timing](https://github.com/nubo-db/dynoxide/blob/main/docs/differences-from-dynamodb.md#strict-timing). |
| `binary` | A Dynoxide binary to use instead of the one npm installed, 1.7.0 or later. `DYNOXIDE_BINARY` does the same. |
| `port` | The port to listen on. Defaults to 0, which has the operating system pick a free one. A fixed port suits a dev setup where something needs the endpoint in advance, such as a second app or an `.env` file. Keep tests on the default, so parallel runs never collide. |
| `readyTimeoutMs` | How long to wait for the server to be ready. Defaults to 10000. Raise it if another process may hold a `dbPath` file, since the open waits up to 30 seconds for it. The first open of a file an older Dynoxide wrote upgrades it, which can take longer than this on a large file: a server that says on stderr that it is upgrading its database is waited for without the limit. A binary from Dynoxide 1.8.2 or earlier doesn't say so, so raise the timeout for one of those on a large file. |

`stop()` closes the server's stdin, which shuts it down cleanly, and kills it if it's still running after 5 seconds (on Linux and macOS it gets a SIGTERM and another 5 seconds first). Calling it again returns the same promise. Where the runtime has `Symbol.asyncDispose`, `await using server = await start()` stops the server at the end of the block.

If the server can't start, `start()` rejects with an error whose `code` says why. Errors from after the server was spawned also carry the last lines of its stderr, in the message and as `err.stderr`.

| `code` | |
|---|---|
| `DYNOXIDE_BINARY_MISSING` | The `binary` option or `DYNOXIDE_BINARY` names a file that doesn't exist. |
| `DYNOXIDE_UNSUPPORTED_PLATFORM` | There's no prebuilt binary for this platform. |
| `DYNOXIDE_PACKAGE_MISSING` | The platform package wasn't installed, usually because optional dependencies were skipped. |
| `DYNOXIDE_TOO_OLD` | The supplied binary is older than 1.7.0. |
| `DYNOXIDE_VERSION_CHECK_FAILED` | The supplied binary couldn't be run with `--version`, or didn't report a version. |
| `DYNOXIDE_SPAWN_FAILED` | The binary couldn't be started. |
| `DYNOXIDE_EXITED` | The server exited before it was ready. |
| `DYNOXIDE_PORT_IN_USE` | Something else already holds the `port` you asked for, which is also in `err.port`. Dynoxide 1.8.0 or later reports this; an older `binary` gives `DYNOXIDE_EXITED`, with the port named in its stderr. On Windows, a port held by a socket that isn't listening can give `DYNOXIDE_EXITED` too. |
| `DYNOXIDE_BAD_READY_LINE` | The server's first line of output wasn't a ready line. |
| `DYNOXIDE_PORT_ZERO` | The ready line reported port 0. |
| `DYNOXIDE_TIMEOUT` | The server wasn't ready within `readyTimeoutMs`. |

An option of the wrong type or out of range, such as a `port` of `"8000"` or `70000`, makes `start()` reject with a plain `TypeError` or `RangeError` instead, with no `code`, before anything is started.

`start()` is tested on Node 18 and later.

### With Vitest

Start one server for the whole run in a `globalSetup` file (Vitest 3 or later), and pass its endpoint to the tests:

```js
// vitest.global-setup.js
import { start } from "dynoxide";

export default async function setup(project) {
  const server = await start();
  project.provide("dynamoEndpoint", server.endpoint);
  return () => server.stop();
}
```

```js
// vitest.config.js
import { defineConfig } from "vitest/config";

export default defineConfig({
  test: { globalSetup: "./vitest.global-setup.js" },
});
```

```js
// in a test file
import { inject } from "vitest";
import { DynamoDBClient } from "@aws-sdk/client-dynamodb";

const client = new DynamoDBClient({
  endpoint: inject("dynamoEndpoint"),
  region: "us-east-1",
  credentials: { accessKeyId: "dynoxide", secretAccessKey: "dynoxide" },
});
```

Every test file shares that one server, so give each file its own tables. In TypeScript, declare the value so `inject` knows its type:

```ts
declare module "vitest" {
  export interface ProvidedContext {
    dynamoEndpoint: string;
  }
}
```

## MCP Server

Dynoxide includes an [MCP](https://modelcontextprotocol.io) server for coding agents (Claude Code, Cursor, etc.):

```sh
dynoxide mcp
dynoxide mcp --db-path data.db
```

## Import

Load data from a [DynamoDB table export](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/S3DataExport.HowItWorks.html) into a local Dynoxide instance:

```sh
dynoxide import --source ./export-data/ --schema schema.json --output data.db
```

## Supported Platforms

| Platform | Architecture |
|---|---|
| macOS | x64, arm64 (Apple Silicon) |
| Linux | x64, arm64 |
| Windows | x64 |

## How It Works

This package installs a prebuilt binary for your platform through npm's `optionalDependencies`, so there's nothing to compile, and no Docker or JVM to run.

The binary is the same one available via [Homebrew](https://github.com/nubo-db/homebrew-tap), [GitHub Releases](https://github.com/nubo-db/dynoxide/releases), and [crates.io](https://crates.io/crates/dynoxide-rs).

## Links

- [Full documentation and benchmarks](https://github.com/nubo-db/dynoxide)
- [Changelog](https://github.com/nubo-db/dynoxide/blob/main/CHANGELOG.md)
- [DynamoDB conformance results](https://github.com/paritysuite/dynamodb-conformance#results)

## Licence

MIT or Apache-2.0, at your option.
