# Testcontainers

For Java there's a Testcontainers module,
[`dev.dynoxide:dynoxide-testcontainers`](https://github.com/nubo-db/dynoxide-testcontainers),
which sets the image, port and wait strategy for you. In every other language
the image runs as a plain container. Wait on `GET /` returning `200`, as every
recipe below does, and don't point an existing DynamoDB module at the image,
because none of them can drive it.

If you arrived here from an error or a warning, skip to
[Troubleshooting](#troubleshooting).

## The contract

| | |
|---|---|
| Image | `ghcr.io/nubo-db/dynoxide:1.9` |
| Port | `8000` |
| Wait on | `GET /` returning `200` |
| Command | the image default, `serve --host 0.0.0.0 --port 8000` |
| Region | `us-east-1` |
| Credentials | any non-empty pair. The header shape is checked, the signature is not |

`GET /` answering `200` is the readiness signal, and it means the engine will
serve, not just that the socket is open. `docs/versioning.md` names it as part
of the CLI and wire contract, so it will not move inside 1.x, and
`tests/container_contract.rs` holds it.

Pin an exact tag such as `:1.9.1` for a test fixture. `:1.9` and `:1` both
float and pick up conformance fixes, which change behaviour on purpose and ship
as patches. See [installation](installation.md) for the full tag semantics.

## Recipes

### Java

Add the module:

```xml
<dependency>
    <groupId>dev.dynoxide</groupId>
    <artifactId>dynoxide-testcontainers</artifactId>
    <version>1.0.1</version>
    <scope>test</scope>
</dependency>
```

```java
try (DynoxideContainer dynoxide = new DynoxideContainer()) {
    dynoxide.start();
    String endpoint = dynoxide.getEndpoint();
}
```

It also hands back the region and a credential pair for your SDK, and can
create tables at startup from a schema file. Its
[README](https://github.com/nubo-db/dynoxide-testcontainers#java) has the
options. It runs on Java 8 and later.

Without the module, use a plain container:

```java
GenericContainer<?> dynoxide = new GenericContainer<>(
        DockerImageName.parse("ghcr.io/nubo-db/dynoxide:1.9"))
    .withExposedPorts(8000)
    .waitingFor(Wait.forHttp("/").forPort(8000).forStatusCode(200));

dynoxide.start();
String endpoint = "http://" + dynoxide.getHost() + ":" + dynoxide.getMappedPort(8000);
```

Without `waitingFor` the container still starts, because the default strategy
waits for the port to open, but it logs a warning about a missing shell. See
[Troubleshooting](#an-exception-while-executing-the-internal-check). The HTTP
wait avoids the warning, and a `200` from `GET /` means the engine will serve,
not just that the socket is open.

### Node

```ts
const dynoxide = await new GenericContainer("ghcr.io/nubo-db/dynoxide:1.9")
  .withExposedPorts(8000)
  .withWaitStrategy(Wait.forHttp("/", 8000).forStatusCode(200))
  .start();

const endpoint = `http://${dynoxide.getHost()}:${dynoxide.getMappedPort(8000)}`;
```

### Go

```go
ctr, err := testcontainers.Run(ctx, "ghcr.io/nubo-db/dynoxide:1.9",
    testcontainers.WithExposedPorts("8000/tcp"),
    testcontainers.WithWaitStrategy(
        wait.ForHTTP("/").
            WithPort("8000/tcp").
            WithStatusCodeMatcher(func(status int) bool { return status == 200 }),
    ),
)
```

Go's default port strategy already works on a shell-free image. The HTTP wait
is still worth setting, because a listening socket isn't the same as a ready
engine.

### .NET

```csharp
var dynoxide = new ContainerBuilder()
    .WithImage("ghcr.io/nubo-db/dynoxide:1.9")
    .WithPortBinding(8000, true)
    .WithWaitStrategy(Wait.ForUnixContainer()
        .UntilHttpRequestIsSucceeded(r => r
            .ForPath("/").ForPort(8000).ForStatusCode(HttpStatusCode.OK)))
    .Build();

await dynoxide.StartAsync();
```

Note `HttpStatusCode.OK`, not `BadRequest`. See
[the module note](#an-existing-dynamodb-module-does-not-work-with-the-image-swapped).

### Other languages

Every Testcontainers implementation has an HTTP wait strategy. Point it at `/`
on port 8000 and expect `200`.

The container also carries a `HEALTHCHECK`, so a healthcheck-based wait
(`Wait.forHealthcheck()` in Java, `Wait.forHealthCheck()` in Node) works too and
needs no path or port. The container probes itself every 250ms until it first
reports healthy, then every 30 seconds, so a wait on it resolves in well under
a second. Needs Docker Engine 25.0 or newer.

## Troubleshooting

### `An exception while executing the internal check`

Java, using the default wait strategy. The warning comes from
`InternalCommandPortListeningCheck` and carries
`Container.ExecResult(exitCode=127, stdout=OCI runtime exec failed ... exec: "/bin/sh": stat /bin/sh: no such file or directory`.

The container still starts. The image is built `FROM scratch`, so it contains
the binary and nothing else: no shell, no busybox, no libc. Java's default
`HostPortWaitStrategy` runs two checks side by side: one execs `/bin/sh` inside
the container to read `/proc/net/tcp`, and one connects to the mapped port from
outside. The first fails with exit code 127 and logs this warning, the second
passes, and the wait goes ahead on that.

To stop the warning, set the HTTP wait strategy, as in the
[Java recipe](#java).

### `Timed out waiting for container port to open`

Java, using the default wait strategy, when the container runtime refuses the
`/bin/sh` exec outright rather than reporting exit code 127. Testcontainers
wraps that failure in an `IllegalStateException`, the wait gives up, and what
surfaces is a timeout that says nothing about the missing shell. Docker reports
the exit code, as in the section above, so this is the less likely of the two.
The fix is the same: set the HTTP wait strategy, as in the
[Java recipe](#java).

### `Port 8000/tcp not bound`

Node, using the port wait strategy. The full message is
`Port 8000/tcp not bound after <timeout>ms`, once the startup timeout runs out.
That's the default up to testcontainers 11, and from 12 it's what you get with
`Wait.forListeningPorts()` set or the container's health check disabled. With
`DEBUG=testcontainers*` set, it's preceded by `The HostPortWaitStrategy will
not work on a distroless image, use an alternate wait strategy`.

Node's port wait checks from inside the container as well as from outside, and
the inside check needs a shell. It works out from exit codes 126 and 127 that
there isn't one and returns false, which the caller retries until it gives up.
Unlike Java, Node needs both checks to pass.

From testcontainers 12, a container with no wait strategy set uses the image's
`HEALTHCHECK` instead, which works, but on a Docker Engine older than 25.0 the
first probe waits for the 30-second interval (see
[Other languages](#other-languages)). On any version, use the HTTP wait from
the [Node recipe](#node).

### An existing DynamoDB module does not work with the image swapped

Pointing a DynamoDB module at `ghcr.io/nubo-db/dynoxide` fails, for a different
reason in each language:

- **Go** hardcodes the entrypoint `java -Djava.library.path=./DynamoDBLocal_lib`
  and the command `-jar DynamoDBLocal.jar`. Dynoxide has no JVM.
- **.NET** waits for `GET /` to return `400`, which is what DynamoDB Local
  answers. Dynoxide answers `200`, which is what real AWS answers, so it fails
  that module's health check for being closer to DynamoDB.
- **Rust** waits for the log line `Initializing DynamoDB Local with the
  following configuration`, which Dynoxide never prints.

Use a plain container with the wait strategy above instead.

### A client with no credentials gets `MissingAuthenticationTokenException`

Dynoxide checks that an `Authorization` header is present and well formed. It
never verifies the signature, but a request without the header is refused with
`400 MissingAuthenticationTokenException`.

An SDK client with no credentials configured sends no header and gets this. The
error names authentication, which sends people looking for a credentials
problem that is not there. Hand the client any non-empty pair:

```java
AwsBasicCredentials.create("dynoxide", "dynoxide")
```

### There is no `sharedDb`

DynamoDB Local partitions its data by access key and region, and its module
exposes a `sharedDb` flag to turn that off. Dynoxide does not partition, so
there is nothing to share and no flag to set. A table created under one set of
credentials is visible under any other.
