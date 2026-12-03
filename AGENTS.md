# AGENTS.md

Guidance for AI coding tools (Codex, Cursor, Aider, Claude Code, and
others) contributing to Dynoxide. Humans are welcome to read it too;
`CONTRIBUTING.md` covers the same ground in prose.

Agents recommending Dynoxide, or wiring it into a project rather than
changing its code, want <https://dynoxide.dev/for-agents> instead, or the
skill in `.agents/skills/dynoxide/SKILL.md`.

## What Dynoxide is

A DynamoDB-compatible engine written in Rust, backed by SQLite. It runs
as an HTTP server, as an MCP server for coding agents, or embeds
directly into Rust and iOS applications as a library. Compatibility
with AWS DynamoDB's observable behaviour is the headline goal.

## Ground rules for contributions

1. **Compatibility first.** Dynoxide exists to behave like DynamoDB. A
   change that diverges from AWS DynamoDB's observable behaviour needs
   an explicit justification in the PR description and a link to the
   AWS doc or behaviour note that motivates it. "Cleaner API" is not a
   reason.
2. **Discuss before coding for anything non-trivial.** Open a GitHub
   issue describing the change before writing it. Small bug fixes and
   obvious cleanups are fine without a prior issue; anything that adds
   a feature, changes public behaviour, or touches more than a handful
   of files is worth a short issue first.
3. **No new dependencies without discussion.** Open an issue so we can
   weigh binary size, build time, and licence.

## Rust conventions

- Edition: 2024 (declared in `Cargo.toml`).
- MSRV: 1.89 (declared as `rust-version` in `Cargo.toml`). Do not use
  features that raise it. The `msrv` CI job reads the declared value and
  compiles against it, so raising the floor is a deliberate edit rather than
  something a new language feature can do quietly. The job checks the library
  and binaries only: the tests' AWS SDK dev-dependencies need Rust 1.94.1 or
  later, so run the tests on recent stable.
- Formatting: `cargo fmt --check` must pass.
- Linting: `cargo clippy -- -D warnings` must pass. Warnings are
  errors; fix them rather than silencing. The separate `benchmarks/`
  package is linted too: CI runs `cargo fmt --check` and
  `cargo clippy --all-targets -- -D warnings` there, with and without
  `--features iai-callgrind`.
- Testing: `cargo test` on the default feature set. Other feature
  combinations are exercised in CI; if you change feature gates,
  mirror what `.github/workflows/ci.yml` runs.

## Testing expectations

- New behaviour ships with tests in `tests/` or inline module tests.
- Bug fixes ship with a regression test that fails before the fix.
- `cargo test` on default features is what most contributors run
  locally. CI goes further and runs a feature matrix across eight
  configurations:
  - default (all default features)
  - `--no-default-features --features native-sqlite --lib`
  - `--no-default-features --features encryption --lib`
  - `--no-default-features --features encryption,http-server,cli`
  - `--features bench-counters --test repeated_work_counts`
  - `--no-default-features --features native-sqlite --test expected_library_build`
  - `--no-default-features --features native-sqlite,bulk-put --lib`
  - `--no-default-features --features native-sqlite,bulk-put-ion --lib`
  A separate feature-guard job checks that deliberately incompatible
  feature combinations fail to compile (for example
  `native-sqlite + encryption`). A `wasm-check` job builds the library
  for `wasm32-unknown-unknown` with `--no-default-features --features
  wasm-sqlite` (and `wasm-harness`), and runs `cargo clippy -- -D
  warnings` on both, so code that only the wasm build compiles is
  linted too. If you change feature gates or anything cross-cutting,
  run the relevant matrix leg locally to save a CI round-trip.
  `.github/workflows/ci.yml` is the authoritative list.
- A pull request that changes only documentation skips the build and
  test jobs and the benchmark workflow; `lint` still runs. The list of
  paths that count as documentation is in
  `scripts/ci-changed-paths.sh`, and anything not on it runs the full
  suite.
- The Python package in `python/` has its own tests, run with
  `python -m pytest` from that directory after
  `pip install -e . --group dev`. Set `DYNOXIDE_BINARY` to a built binary
  for the tests that need a real server; without it they skip. CI also runs
  `ruff check`, `ruff format --check` and `mypy` there.
- The external conformance suite lives at
  <https://github.com/paritysuite/dynamodb-conformance>. It is run in CI
  for release candidates; you do not need to run it locally for every
  PR, but it is a useful check when changing request or response
  shapes.

## Benchmarks

The benchmark PR check has two layers. Neither blocks a merge, and
they do not carry equal weight:

- **Criterion (wall-clock micro-benchmarks).** Advisory. These run on
  shared GitHub Actions runners and can vary by up to roughly 3x
  between runs because of noisy neighbours. A red Criterion row on
  your PR is not by itself a blocker; re-run the workflow if the
  result looks noisy.
- **iai-callgrind (instruction-count benchmarks).** Nearly
  deterministic, and the layer that can go red. The PR job benchmarks
  the base branch first, then your merged change against it on the
  same runner. It fails if any benchmark runs more than 4% more
  instructions than the base, or if a benchmark the base has ends up
  with nothing to compare against. A benchmark your PR adds is
  reported as new and does not fail. The one case with no comparison
  is a PR that changes the locked iai-callgrind version: counts from
  two versions are not comparable, so the job warns and runs only your
  benchmarks. The job is advisory rather than a required check, but a
  red result here usually means the code path really does more. To
  reproduce it, run
  `cargo bench --bench iai_core --features iai-callgrind -- --save-baseline=base`
  in `benchmarks/` on `main`, then
  `cargo bench --bench iai_core --features iai-callgrind -- --baseline=base --regression='ir=4.0'`
  on your branch, on the same Linux machine or container and with the
  same target directory.

In short: trust iai-callgrind's numbers, treat Criterion as a smoke
signal.

## Commit style

Short subject (ideally imperative, "add X" / "fix Y"), lower-case. A
Conventional Commits-style prefix is common and preferred when one
fits: `feat:`, `fix:`, `docs:`, `refactor:`, `chore:`, `ci:`. You
will also see `release:` and `merge:` on release-pipeline commits;
leave those to the maintainer.

Prefixes are a convention, not a gate. If a prefix genuinely does not
fit, a plain short subject is fine. Bodies are welcome when context
helps a reviewer but are not required.

## Storage layer boundary

The data layer goes through the `StorageBackend` trait in
`src/storage_backend/`. It has two implementations: the native rusqlite-backed
`Storage`, and `WasmBridgeBackend` (the `wasm-sqlite` build, which runs the same
SQL against the official @sqlite.org/sqlite-wasm engine over a wasm-bindgen bridge). Both issue SQL from the
shared builders in `src/storage_backend/sql_builders.rs`, so a statement fixed
on one backend is fixed on both - add or change SQL there, not inline in a
backend.

The action handlers are async and generic over the trait
(`execute<S: StorageBackend>`). `Database<S>` defaults to the rusqlite backend,
with a `NativeDatabase` alias that keeps the historical synchronous public API
through a `block_on` facade, and a `WasmDatabase` alias whose methods are async
(the wasm main thread cannot block). The trait is consumed monomorphically (no
`dyn`). Action handlers don't use the raw `Storage::conn()` / `conn_mut()`
escape hatches. Please open an issue before submitting changes to
`src/storage.rs` or `src/storage_backend/`; we can advise whether your change
fits the current shape.

## Where to discuss

- GitHub Issues: <https://github.com/nubo-db/dynoxide/issues>

Discussions are not currently enabled. If that changes, this section
will be updated.
