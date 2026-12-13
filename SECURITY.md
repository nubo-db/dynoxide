# Security Policy

## Reporting a vulnerability

If you believe you've found a security issue in dynoxide, please report it privately rather than opening a public issue.

Use GitHub's private vulnerability reporting: https://github.com/nubo-db/dynoxide/security/advisories/new

I aim to acknowledge reports within 5 business days. How quickly a fix follows depends on severity:

- Critical issues affecting the loopback-only boundary: within 30 days.
- Other confirmed issues: best effort, typically within 90 days.

## Supported versions

Security fixes go to the latest minor release line. When 1.9 is current, a fix
ships as a 1.9 patch, and on crates.io as the matching `dynoxide-rs` release.
Older lines don't get back-ports, so to pick up a fix, move to the latest
release. A project on an older line that is pinned by a lockfile, as test
tooling in CI usually is, only gets a fix when the lockfile changes, so check
your lockfile when an advisory is published.

The 0.9, 0.12 and 0.13 lines received the fix for GHSA-9hqg-j4p2-jj98 before
this policy was written. They get nothing further.

## Threat model

dynoxide's MCP HTTP transport is meant for local, single-user development. Exposing it more widely takes an explicit opt-in.

The HTTP transport is itself opt-in. The default `dynoxide mcp` uses stdio and has no network exposure. Only `dynoxide mcp --http` (or `dynoxide serve --mcp`) opens an HTTP listener.

The HTTP transport defends against two threats: direct-from-tooling callers (anyone who can reach the port) and browser-based cross-origin attacks (DNS rebinding, cross-origin CSRF).

dynoxide:

- **Requires a bearer token on every request.** Each `/mcp` request must carry `Authorization: Bearer <token>`. A missing token and a wrong token both return the same `401`, so a caller can't tell the two apart. On a loopback bind with no token supplied, dynoxide generates one on first run, saves it to a per-user config file and prints guidance for configuring your client. On Unix that file has mode `0600`; on Windows it lives under your per-user `%APPDATA%`, which other standard accounts cannot read. To supply your own token, use `--token` / `--mcp-token` or `DYNOXIDE_MCP_AUTH_TOKEN`. There is no rotation mechanism: to rotate, delete the saved file (or change the env var) and restart.
- **Defaults to a loopback bind.** `--host` / `--mcp-host` can widen it, but a non-loopback bind will not start without an explicit token. Tokens are only generated automatically on loopback.
- **Validates the `Host` header** against a loopback allowlist (`localhost`, `127.0.0.1`, `::1`); anything else returns `403`. `--allowed-host` / `--mcp-allowed-host` adds names for non-loopback by-name access. The auth check runs first, and a valid token holder who then spoofs `Host` still gets `403`. The allowlist is defence in depth; the token is the primary control.
- **Validates the `Origin` header** when present, against `http://localhost`, `http://127.0.0.1`, and any added hosts; anything else returns `403`. Native MCP clients (Claude Code, Cursor, the dynoxide CLI) don't send an Origin header and pass through unaffected.

With authentication in place, dynoxide is suitable for:

- Local development on a personal machine
- CI environments
- Dockerised and network-exposed deployments, **provided a token is set** and treated as a secret (passed via `DYNOXIDE_MCP_AUTH_TOKEN`, not a flag, to keep it out of process listings and shell history)

A loopback-only escape hatch, `--no-auth` / `--mcp-no-auth`, disables authentication entirely; it refuses to start on a non-loopback bind. Use it only on a trusted single-user machine where no other local process is a concern.

None of the above applies to the stdio transport. It is scoped to the process and has no network surface.

## The DynamoDB HTTP listener

`dynoxide`, `dynoxide serve` and `dynoxide import --serve` open the DynamoDB listener, on `127.0.0.1:8000` by default. It has no authentication. A request has to carry SigV4 auth material, in an `Authorization` header or the query string, but dynoxide never verifies the signature, so anything that can reach the port can read and write every table.

A web page open in a browser on the same machine can reach a loopback port. From 1.8.2 the listener decides whether to answer a page from the `Origin` header. The browser sets it, and a page cannot make it name another site's origin:

- **A request with no `Origin` header is served as before.** SDKs, the AWS CLI and other non-browser clients send none.
- **A loopback origin is served.** That is scheme `http` or `https`, host `localhost`, `127.0.0.1` or `[::1]`, on any port. The response names that origin in `Access-Control-Allow-Origin` and carries `Vary: Origin`.
- **Any other origin gets `403` before any operation runs**, on every method and path, CORS preflights included. That covers `null`, a value that isn't an origin, and a host that only starts with a loopback name, such as `http://localhost.evil.example`.
- **`--cors-allow-origin <origin>` allows one more origin** and can be repeated. `--cors-allow-origin '*'` answers every origin, as releases before 1.8.2 did.

Releases from 0.9.5 to 1.8.1, apart from the back-ported 0.9.14, 0.12.1 and 0.13.1, answered every origin with `Access-Control-Allow-Origin: *`, so any page open in the browser could read and change the database while the server was running ([GHSA-9hqg-j4p2-jj98](https://github.com/nubo-db/dynoxide/security/advisories/GHSA-9hqg-j4p2-jj98)).

What this does not cover:

- **A DNS-rebinding page can still read the `GET /` health line.** The browser treats a rebound page's requests as same-origin, and a same-origin GET carries no `Origin`. The line holds no data.
- **Any page served from a loopback port is trusted**, whichever program on the machine serves it.
- **`--cors-allow-origin '*'` removes the protection.** Any page open in a browser on the machine can then reach the database.
- **A process that is not a browser is not stopped.** It can send any `Origin` it likes, or none.

The `Host` header is not checked. A loopback-only `Host` rule would refuse requests that work today: a Docker port mapping reached by service name, a CI service container, `host.docker.internal`. It would add little for browsers, because every dynoxide operation is a POST and browsers send `Origin` on every POST. A rebound page's POST carries the page's own origin, or `null`, and is refused.

A page opened from a `file://` URL or running in a sandboxed iframe sends `Origin: null`. `null` cannot be allowed by name, because every such page sends the same value. Serve the page from a loopback port instead, with a local dev server for example. `--cors-allow-origin '*'` does admit `null`, along with every other origin.

The DynamoDB listener allows `http` and `https` origins on `localhost`, `127.0.0.1` and `[::1]` by default. The MCP transport is narrower: `http` on `localhost` and `127.0.0.1` only.

## Known advisories

See the [Security Advisories](https://github.com/nubo-db/dynoxide/security/advisories) tab.
