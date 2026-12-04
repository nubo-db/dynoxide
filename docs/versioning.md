# Versioning

Dynoxide has two version streams.

The **product version** covers everything you install: the `dynoxide` CLI and
its platform binaries, the npm packages, the PyPI package, the browser engine, the container
images, the MCPB bundle, the MCP registry entry, the GitHub Action and the
Homebrew formula. It lives in the `VERSION` file at the repository root, and
the release tag carries it. `dynoxide --version`, the `x-dynoxide-version` and
`Server` headers and the MCP server info all report it.

The **crate version** covers `dynoxide-rs` on crates.io, and nothing else. It
lives in `Cargo.toml`.

They were one number until 1.1.0. The split happened because a change to a
public Rust type forced a major on every artefact whose users never touch the
Rust API. Stranding everyone on `^1.x` and `dynoxide:1` to report a change
they cannot observe is a poor trade. The current mapping is product **1.9.0**,
crate **5.0.0**.

This page says what each number promises. It is not a claim that conformance is
finished.

## Four contracts, two streams

| Contract | Surface | Stream |
|---|---|---|
| Rust API | Public types, traits, signatures, feature flags, MSRV | Crate |
| CLI and wire | `dynoxide` argv and exit codes, HTTP responses, error strings, the `x-dynoxide-version` and `Server` headers, container entrypoint and port, the `GET /` health response, the startup line, the `--ready-json` ready line, `--exit-with-parent` and the `--version` output | Product |
| Browser JS API | The Worker client API and message protocol | Product |
| Engine behaviour | How the engine answers, across every surface above | Both |

Engine behaviour sits in both because both ship the same engine. A behaviour
change moves whichever streams publish it, which is usually both.

The MCP surface is deliberately absent. The data model is context for an agent,
not something the engine enforces, so it carries no version promise. Its
`serverInfo.version` reports the product version because that is what the user
installed.

MSRV is the odd one out in the Rust row. It's listed there because the crate
number describes it, not because every move in it breaks a consumer. Raising
it ships as a minor. If the two tables seem to disagree, the one below wins.

## What forces what

Note the word "breaking" in the first row. Adding a public type or function is
additive and ships as a minor; changing or removing one is not.

| Change | Stream | Version |
|---|---|---|
| Rust public type or signature change, breaking | Crate | major |
| Rust public type or function added | Crate | minor |
| CLI flag removed or renamed | Product | major |
| HTTP response shape or error string change | Product | major |
| Worker message protocol or client API change | Product | major |
| Worker message field or client option added, optional | Product | minor |
| Container entrypoint or exposed port change | Product | major |
| `GET /` health status or body change | Product | major |
| Startup line text, or the stream it goes to | Product | major |
| Ready line field removed, renamed or changed in meaning | Product | major |
| Ready line field added | Product | minor |
| Engine behaviour change | Both | major, unless it is a capture-backed conformance fix |
| Conformance fix, capture-backed | Both | patch |
| Security fix that changes behaviour | Both | may be a patch; the release notes name what changed |
| New DynamoDB operation | Both | minor |
| Database file upgrade that earlier releases then refuse | Both | minor; the release notes say so first |
| New feature flag | Crate | minor |
| Feature flag turns on less, with no public item lost | Crate | minor |
| MSRV raise | Crate | minor |
| Dependency bump with no surface change | Both | patch |

A release may move one stream and not the other. A Rust-only break publishes a
new crate against an unchanged product; a CLI-only change publishes a new
product against an unchanged crate.

A security fix may change behaviour in a patch release, including an HTTP
response or how the engine answers. Any other change like that waits for a
major, but a fix that needs a major upgrade to install doesn't reach many
people. As a patch, an ordinary update picks it up. The release notes name
each thing that changed. 1.8.2 is one: the
HTTP server began refusing browser requests from origins that aren't loopback
ones. The other rows still apply to whatever the fix adds. That release added
a public function to the Rust API, so the crate took a minor, 4.2.0.

## What a container waits on

Two behaviours are promises rather than descriptions, because tooling outside
this repository waits on them to decide Dynoxide is up.

`GET /` answers `200` with the body `healthy: dynamodb.us-east-1.amazonaws.com `,
trailing space included. The region in it comes from a constant rather than the
address the server bound to, so it does not move with `--host` or `--port`.
Every other path answers `404`, so a probe aimed at the wrong one fails instead
of passing by accident.

The startup line reads `Dynoxide listening on http://<host>:<port>` and goes to
**stderr**. Tracing output goes to stdout, so a log-based wait pointed at the
wrong stream waits forever. `--log quiet` suppresses the startup line; a wait
on `GET /` works with either logging mode.

`tests/container_contract.rs` holds both. If you change either, note that the
container's own `HEALTHCHECK` reads the status line and never the body, so
without those tests nothing would notice the body change.

## What a launcher reads

A wrapper that starts Dynoxide from another language passes `--ready-json` and
reads one line instead of parsing the startup line. Once the listener is
bound, the server prints a single JSON object to **stdout**:

```json
{"event":"ready","schema":1,"version":"1.9.0","endpoint":"http://127.0.0.1:54321","host":"127.0.0.1","port":54321,"pid":4242}
```

With the flag, stdout carries this line and nothing else: tracing goes to
stderr instead, whatever `RUST_LOG` asks for. The line prints even with
`--log quiet`.

`host` is the address bound. `endpoint` is the URL to give an SDK, so after a
wildcard bind (`0.0.0.0` or `[::]`) it holds the loopback address of the same
family. `version` is the product version.

`schema` versions the line's shape. A new field can arrive in any minor
release, so read the fields you need and ignore the rest. Removing or renaming
a field, or changing what one means, bumps `schema` and is a product major.
Without the flag nothing changes: no line, and tracing stays on stdout.

`--exit-with-parent` makes the server treat stdin closing as a request to
stop: it shuts down the way it does on SIGTERM and exits `0`. A launcher keeps
stdin on a pipe it holds, so the server stops when the launcher closes the
pipe or dies, on Windows as well as Unix. With stdin closed or at `/dev/null`
the server stops as soon as it starts, so only pass the flag with a pipe
attached. Without the flag, stdin is ignored, as before.

A launcher handed a binary of unknown version reads `dynoxide --version`, which
prints `dynoxide <product version>` on one line. That format is part of this
contract too.

From 1.8.0, `serve` exits `4` when the `--port` it was given is already taken,
whether a listener answers on it or the bind fails because it is in use. On
Windows a port held without a listener can still exit `1`, as the exit table in
`docs/launcher.md` explains. Arguments the parser refuses, such as
`--port 70000`, exit `2`. Every other startup failure exits `1`, including a
taken `--mcp-port` and, from 1.8.0, an `--mcp-port` that's the same as a fixed
`--port`.
Launchers rely on `4` to report a taken port without matching stderr text, so
the status is part of this contract too.

`tests/launcher_contract.rs` holds all of these, and `docs/launcher.md` describes
the rest of what a launcher does.

## The storage backend seam

`storage_backend::StorageBackend` is public, because `Database<S>` is generic
over it and the wasm dispatch functions take it as a bound. It is also sealed:
only Dynoxide's own backends implement it.

That is deliberate. The trait is the seam between the engine and its SQLite
backends, and its method set tracks what the engine can do rather than a
stable interface. Vector index support added seven methods to it in one
release. Were it open, each of those would have been a break, and an engine
growing its own storage layer would reach a new major every few months.

So adding a method to it is not a break, and the trait keeps pace with the
engine inside a crate major. You can name it and use it as a bound, but you
can't implement it. If third-party backends ever earn their place, unsealing is
a minor.

## The MCP server type

`mcp::McpServer` is public and implements rmcp's `ServerHandler`. That impl is
not a supported surface. It exists because the transport needs it, not so a
third party can host `McpServer` inside their own rmcp server. The type's own
methods take Dynoxide types only.

So an rmcp major ships under the dependency row above, as a patch, and doesn't
bump the crate major. Otherwise every rmcp major would force a new crate major,
for a surface this page already declines to version.

## Conformance fixes are the exception

Dynoxide exists to behave like DynamoDB. Where it does not, that is a bug, and
fixing it changes how the engine answers. Under the rule above every such fix
would be a major, and a project correcting its own divergences would reach
8.0.0 inside a year, stranding a cohort of users at each one.

So conformance fixes ship as **patches**, on one condition: there must be a
recorded observation of the AWS behaviour being matched, such as a capture
naming region, date and request, a conformance suite result, or an equivalent
artefact. With no recorded observation there's no exception, and the change
takes a major.

A conformance fix is a bug fix, so it takes the bug-fix number. This applies
from 1.8.1. Up to 1.8.0 conformance fixes shipped as minors, so release notes
from then say a minor pin held behaviour still; from 1.8.1 it doesn't.

The condition matters. Without it, "this matches AWS more closely" is just a
claim Dynoxide makes about its own change, and any behaviour change at all could
be filed under it.

A capture usually covers one request, and the fix changes every request that
goes through the same rule. When a release note says which case was captured
and which follow from it by inference, such as a refusal captured on `Scan` and
inferred for `Query`, the inferred cases ride on that capture. A change with no
capture behind it at all, however likely it is to match, takes a major.

Occasionally a conformance fix is disruptive enough that shipping it as a patch
is indefensible, and it takes a minor or a major instead. When that happens the
release note names the consumer behaviour that could not be carried across,
and why listing it as a behaviour change was not enough.

## What `^1.0.0` gives you, and what it does not

`^1.0.0` accepts every 1.x release. It does not freeze behaviour.

Behaviour moves inside 1.x, even between patches, because conformance fixes
ship as patches and a security fix may. A test passing against 1.9.0 can fail against 1.9.1 if 1.9.1
corrected a divergence that test had come to depend on. That is the deliberate
trade of this policy:
for an emulator, an answer closer to DynamoDB is usually the one you wanted, and
the alternative is a new major every few weeks.

If you would rather behaviour held still:

- **npm:** an exact version, `1.9.0`, which
  `npm install dynoxide@1.9.0 --save-exact` writes.
- **pip:** `dynoxide==1.9.0.*` accepts that release and its post-releases, which
  change only the Python package, never the engine.
- **Containers:** `dynoxide:1.9.0` is exact. `dynoxide:1.9` floats across
  patches and `dynoxide:1` across the whole major line, and both receive
  conformance fixes.
- **Cargo:** `=5.0.0`, or rely on your lockfile. That pins the crate, which is
  a different number from the product version the binary reports.

`npm install dynoxide` writes a caret range for you. If you want an exact
version, ask for it with `--save-exact`.

## Reading the two numbers

The number in `dynoxide --version` is the product version. So is the image tag,
the npm version and the Action tag. If you are reporting a bug, that is the
number to give.

PyPI writes it the PEP 440 way: `1.3.0-rc.1` is `1.3.0rc1` there. A fix to the
Python package alone ships as a post-release, such as `1.2.0.post1`, with the
same binaries as `1.2.0`.

`cargo install dynoxide-rs --version X` selects the **crate** version, and the
binary it produces still reports the product version. They are different
numbers on purpose, and `cargo install dynoxide-rs --version 1.2.0` will not
find the product release. The crates.io badge in the README shows the crate.

A product release does not always mean a new crate, and a crate release does
not always mean new binaries.

## Prereleases

A version with a prerelease part, such as `1.3.0-rc.1`, ships through the same
pipeline as any other, but it only reaches people who ask for it by name or by
channel.

| Surface | What a prerelease does |
|---|---|
| GitHub Release | Published, and flagged as a prerelease, so it never becomes the Latest release |
| GitHub Action | `version: latest` keeps downloading the Latest release; ask for `version: v1.3.0-rc.1` to get the rc |
| npm | Published to the `next` dist-tag: `npm install dynoxide@next`, or the exact version |
| PyPI | Published as a pre-release (`1.3.0rc1`), which pip installs only with `--pre` or the exact version. An alpha, beta or rc is the only prerelease shape PyPI can express; any other skips PyPI |
| Containers | Tagged with the exact version only; `latest`, `1` and `1.3` stay on the last stable release |
| crates.io | Published only when the crate version is a prerelease too; a stable crate version waits for the stable release |
| Homebrew | Not published. The tap holds one formula, so an rc there would reach everyone on their next `brew upgrade` |
| MCP registry | Not published. The registry treats the highest semver as latest, and `1.3.0-rc.1` sorts above `1.2.1` |
| dynoxide.dev | Not rebuilt. The site reads its version from npm's `latest` |

The MCPB bundle is packed and published by hand (see `docs/mcp-registries.md`),
so a prerelease tag never reaches it.

## The browser engine

`@dynoxide/wasm-engine` is versioned with the other installable artefacts and
covered by the same rules.

It is a scored target in the conformance suite. Its current results are
published alongside every other target and aren't quoted here, because a figure
written into this page is stale by the next release. Two exclusions are
structural, and worth knowing before you rely on it:

- **Unimplemented operations.** The bulk put operations aren't served, because
  they read from a local folder. The suite skips them rather than failing them,
  so they do not appear in the pass figure.
- **Persistence.** The suite's browser shim opens the engine ephemerally, so the
  OPFS-backed storage path the package actually ships with is not exercised by
  conformance runs.

`manifest.json` carries a `contractVersion` alongside the engine version. It
stamps the message-envelope shape rather than the engine, and moves on its own
schedule. The client validates it on boot.

## The platform packages

`@dynoxide/darwin-arm64` and its siblings carry no contract. The `dynoxide`
wrapper pins them to exact versions and resolves them internally. Depend on
`dynoxide`, never on a platform package directly.

## Where behaviour changes are recorded

`docs/compatibility-summary.md` carries a cumulative list of behaviour changes
by version. That is the file to read when something answers differently after an
upgrade, and it is the one this page commits to keeping current.

Release notes also carry a Behaviour Changes section covering what moved in that
release. That is how releases are written, rather than a promise about every
future one.
