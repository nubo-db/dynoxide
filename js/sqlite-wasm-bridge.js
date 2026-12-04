/**
 * Bridge between dynoxide's wasm-bindgen backend and the official
 * @sqlite.org/sqlite-wasm engine.
 *
 * Exposes four async functions - `open`, `exec`, `query`, `close` - consumed by
 * `src/storage_backend/wasm_backend.rs` through a `#[wasm_bindgen]` extern
 * block. The Rust side builds every SQL statement (shared with the native
 * backend via `sql_builders`) and hands it here with a positional parameter
 * array; this module only opens the database and runs statements through the
 * `sqlite3.oo1` object API.
 *
 * Runs inside the dynoxide Web Worker (see js/dynoxide-worker.js). Persistence
 * uses the official OPFS SAHPool VFS (`installOpfsSAHPoolVfs`), backed by sync
 * access handles, which browsers expose only in a Worker. The SAHPool VFS is
 * the one official OPFS option that needs no cross-origin isolation: unlike the
 * default OPFS VFS it does not rely on SharedArrayBuffer, so no COOP/COEP
 * headers are required. That property is the whole reason the bridge picks it.
 *
 * Where OPFS sync access handles are unavailable - Firefox private windows,
 * older Safari - or an embedder asks for it, `open` falls back to an in-memory
 * `:memory:` database: the session works but does not survive a reload. The
 * active mode comes back on the open handle as `persistenceMode` so the engine
 * can warn the user.
 *
 * One case is surfaced rather than hidden: a *busy* database (another tab
 * holding its sync access handles) throws an `OpfsUnavailableError`, since
 * silently forking to a separate in-memory store would lose data on reload.
 * Crucially the failure is recoverable, not sticky-until-reload: the installer
 * caches a failed init per VFS name, so every later open passes
 * `forceReinitIfPreviouslyFailed: true` to retry instead of replaying the
 * cached rejection once the other tab releases the lock. Other OPFS failures
 * still fall back to memory.
 *
 * Each database opens against its own named SAHPool VFS over a per-name OPFS
 * directory, so two engine instances (two Workers) never contend on a shared
 * pool. Releasing a database on its last reference uses `pauseVfs()`, which
 * relinquishes the sync access handles so another tab can acquire them while
 * leaving the files intact. It deliberately does NOT use `removeVfs()`, which
 * would delete the directory and destroy the data.
 *
 * Imports use bare specifiers, so this module is bundler-friendly. The official
 * package is its own bundler-friendly entry: it locates `sqlite3.wasm` at
 * runtime via `new URL("sqlite3.wasm", import.meta.url)`, which esbuild
 * preserves so the .wasm resolves as a sibling of the worker bundle rather than
 * being inlined. (Under Node, the package's own entry resolves the .wasm from
 * node_modules, which is how the bridge unit test runs off-browser.) Not
 * exercised by the conformance suite (see the WASM note in the README).
 */

import sqlite3InitModule from "@sqlite.org/sqlite-wasm";

/** Persistent OPFS-backed session: survives reload. */
const PERSISTENT = "opfs";
/** Ephemeral in-memory session: lost on reload. */
const EPHEMERAL = "memory";

// The single database file inside each per-name SAHPool. The pool's directory
// already isolates one database name from another, so a fixed absolute path is
// unambiguous. The SAHPool VFS requires absolute paths (relative paths are not
// recognised), hence the leading slash.
const MAIN_DB_PATH = "/dynoxide.db";

// Pool capacity is the number of *files* the VFS pre-opens and holds, not the
// number of tables: dynoxide keeps all its tables and indexes inside one
// database file, so a session needs the main file, its rollback journal, and a
// little headroom for SQLite temp files. The upstream default of 6 covers this;
// 8 leaves room for temp files during large scans/sorts. Growth on demand is
// available via `reserveMinimumCapacity` should a workload ever need more.
const INITIAL_CAPACITY = 8;

// Lazily initialised sqlite3 module handle, shared across opens within this
// Worker. We memoise the in-flight promise rather than the resolved value, so
// two concurrent first callers share one initialisation. On failure we clear it
// so a later call can retry rather than caching the error.
let sqlite3Promise = null;

function moduleHandle() {
  if (!sqlite3Promise) {
    // No locateFile override: the official package resolves sqlite3.wasm itself
    // (next to the worker bundle in the browser via import.meta.url, from
    // node_modules under Node). Overriding it would point at this source file's
    // directory, where no .wasm sits.
    sqlite3Promise = sqlite3InitModule().catch((err) => {
      sqlite3Promise = null;
      throw err;
    });
  }
  return sqlite3Promise;
}

// Per-name pool registry for this Worker, keyed by database name. Each value is
// the in-flight promise resolving to { poolUtil, refs }; `refs` counts live
// connections on the pool. A failed install is dropped so a later open can
// retry; a resolved pool stays cached (possibly paused) so a re-open in this
// Worker re-acquires it rather than installing a second time.
const pools = new Map();

/**
 * OPFS is present but its pool could not be acquired. Distinct from the
 * unavailable case (no sync access handles at all), which falls back to memory:
 * this is a real failure - usually another tab or Worker holding the lock - and
 * is surfaced rather than silently swapped for an in-memory store.
 */
export class OpfsUnavailableError extends Error {
  constructor(message, options) {
    super(message);
    this.name = "OpfsUnavailableError";
    if (options && "cause" in options) this.cause = options.cause;
  }
}

// A sync access handle already held elsewhere surfaces as one of these. Used to
// phrase a "busy" message apart from a generic OPFS open failure. The SAHPool
// installer re-throws the raw DOMException from createSyncAccessHandle(), so the
// name check is on the original error.
function isBusyLock(err) {
  const name = err && err.name;
  return name === "NoModificationAllowedError" || name === "InvalidStateError";
}

// FNV-1a (32-bit) over the raw name so two names that sanitise alike (e.g. "a.b"
// and "a_b") still get distinct pools. It hashes UTF-16 code units and returns
// base-36 for a filesystem-safe slug. Do not change it: the output feeds every
// OPFS pool path, so changing the hash would relocate persisted databases and
// lose their data.
function nameHash(name) {
  let hash = 0x811c9dc5;
  for (let i = 0; i < name.length; i += 1) {
    hash ^= name.charCodeAt(i);
    hash = Math.imul(hash, 0x01000193) >>> 0;
  }
  return hash.toString(36);
}

// A filesystem-safe, collision-free slug for a database name, used to derive a
// per-instance OPFS directory and VFS name so two engine instances never share
// a pool. The hash suffix keeps distinct raw names distinct even when their
// sanitised characters collide.
function slug(name) {
  const raw = name || "default";
  return `${raw.replace(/[^a-zA-Z0-9_-]/g, "_")}-${nameHash(raw)}`;
}

// The SQLite VFS registry name for a database. Must be URI-safe and unique per
// database so distinct instances register distinct VFSes; the slug guarantees
// both.
function vfsName(name) {
  return `dynoxide-${slug(name)}`;
}

// The per-name OPFS directory the SAHPool stores its files under. Absolute and
// multi-level (created automatically); one directory per database name so no
// two pools collide.
function poolDir(name) {
  return `/dynoxide/${slug(name)}`;
}

// Whether this context can back the synchronous OPFS VFS. The definitive test
// is installing the pool (done in getPool); this is the cheap pre-check that
// lets an obviously-unsupported context (e.g. a Node test run) skip straight to
// the in-memory fallback.
function opfsSyncAvailable() {
  try {
    return (
      typeof navigator !== "undefined" &&
      !!navigator.storage &&
      typeof navigator.storage.getDirectory === "function" &&
      typeof FileSystemFileHandle !== "undefined" &&
      "createSyncAccessHandle" in FileSystemFileHandle.prototype
    );
  } catch {
    return false;
  }
}

// Open an ephemeral in-memory database. Used for the explicit ephemeral path
// and as the degraded fallback when OPFS is advertised but unusable.
function openMemory(sqlite3) {
  const db = new sqlite3.oo1.DB(":memory:");
  return { db, persistenceMode: EPHEMERAL, name: null };
}

// Get (installing once per name) the SAHPool for `name`, returning the entry
// carrying its poolUtil and live-connection refcount. Relies on the installer's
// per-name memoisation so a same-name re-open returns the cached pool; passes
// `forceReinitIfPreviouslyFailed` so a previously busy name retries rather than
// replaying its cached rejection. If a prior close paused the pool (releasing
// its handles for another tab), unpause it to re-acquire the handles before
// use. A busy lock - on the initial install or on unpause - propagates so the
// caller can map it to OpfsUnavailableError.
async function getPool(sqlite3, name) {
  let pending = pools.get(name);
  if (!pending) {
    pending = (async () => {
      const poolUtil = await sqlite3.installOpfsSAHPoolVfs({
        name: vfsName(name),
        directory: poolDir(name),
        initialCapacity: INITIAL_CAPACITY,
        forceReinitIfPreviouslyFailed: true,
      });
      if (poolUtil.getCapacity() < INITIAL_CAPACITY) {
        await poolUtil.reserveMinimumCapacity(INITIAL_CAPACITY);
      }
      return { poolUtil, refs: 0 };
    })();
    pools.set(name, pending);
    // Drop a failed install so a later open re-attempts rather than awaiting the
    // same rejected promise; a resolved pool stays cached.
    pending.catch(() => {
      if (pools.get(name) === pending) pools.delete(name);
    });
  }
  const entry = await pending;
  // A pool paused by a prior close has released its sync access handles and is
  // unregistered from SQLite; re-acquire them before opening a database on it.
  if (entry.poolUtil.isPaused()) {
    await entry.poolUtil.unpauseVfs();
  }
  return entry;
}

// The SQL function the restore journal's triggers stamp each row's time with.
// The engine supplies `journalMs`, which reads its own clock and keeps one time
// for each write transaction. Innocuous, because a trigger may call only an
// innocuous function on a connection with trusted_schema off; not
// deterministic, because the time moves.
const JOURNAL_FUNCTION = "dynoxide_journal_ms";

// Register the journal function on a connection this module has just opened.
// A connection without it fails every write to a table with point-in-time
// recovery on, so a registration that fails closes the connection and fails
// the open, rather than leaving writes to fail later.
async function registerJournalFunction(handle, journalMs, release) {
  try {
    if (typeof journalMs !== "function") {
      throw new TypeError("the engine passed no journal time function");
    }
    handle.db.createFunction({
      name: JOURNAL_FUNCTION,
      arity: 0,
      innocuous: true,
      deterministic: false,
      xFunc: () => journalMs(),
    });
  } catch (err) {
    await release(handle);
    throw new Error(
      `could not register ${JOURNAL_FUNCTION}() on the database, so writes to a ` +
        `table with point-in-time recovery on would fail: ${err?.message ?? err}`,
      { cause: err },
    );
  }
  return handle;
}

/**
 * Open (or create) a database under `name`. When `ephemeral` is true, or OPFS
 * sync access handles are unavailable, the session is in-memory and does not
 * persist. Returns an opaque handle (passed back to `exec`/`query`) carrying
 * the active `persistenceMode`.
 *
 * `journalMs` is the engine's journal time function, registered on the
 * connection as `dynoxide_journal_ms()`. Every open registers it, a re-open
 * included, and an open that can't register it fails.
 */
export async function open(name, ephemeral = false, journalMs = undefined) {
  const sqlite3 = await moduleHandle();
  if (
    ephemeral ||
    !opfsSyncAvailable() ||
    typeof sqlite3.installOpfsSAHPoolVfs !== "function"
  ) {
    return registerJournalFunction(openMemory(sqlite3), journalMs, (h) => h.db.close());
  }

  let entry;
  try {
    entry = await getPool(sqlite3, name);
  } catch (err) {
    // A busy lock is the one failure worth surfacing: OPFS works here, another
    // tab just holds this database. Throw so the caller can prompt to close it
    // rather than silently forking to a separate in-memory store. The cached
    // rejection is cleared on the next attempt by forceReinitIfPreviouslyFailed,
    // so this is recoverable once the holder releases.
    if (isBusyLock(err)) {
      throw new OpfsUnavailableError(
        `OPFS is busy for "${name}": another tab or client holds its lock. ` +
          `Close the other session, or open with ephemeral: true for an in-memory session.`,
        { cause: err },
      );
    }
    // Any other failure means OPFS is advertised but not usable here (private
    // window, quota or security error, transient DOMException). Degrade to
    // memory rather than failing the open.
    return registerJournalFunction(openMemory(sqlite3), journalMs, (h) => h.db.close());
  }

  const db = new entry.poolUtil.OpfsSAHPoolDb(MAIN_DB_PATH);
  entry.refs += 1; // count a live connection on this pool; close releases it
  // A failed registration releases the pool's handles too, through close.
  return registerJournalFunction({ db, persistenceMode: PERSISTENT, name }, journalMs, close);
}

/**
 * Execute a statement that returns no rows (DDL, INSERT, DELETE, BEGIN/COMMIT).
 * `params` is a positional array binding `?`, `?2`, ... in order. Multi-statement
 * batches (schema and index DDL) pass no params; every parameterised builder
 * emits a single statement, so the bind applies to that one statement.
 */
export async function exec(handle, sql, params) {
  handle.db.exec({ sql, bind: params && params.length ? params : undefined });
}

/**
 * Run a query and return its rows.
 * Each row is an array of column values in SELECT order (`rowMode: "array"`),
 * which is the shape the Rust col_* readers consume.
 */
export async function query(handle, sql, params) {
  return handle.db.exec({
    sql,
    bind: params && params.length ? params : undefined,
    rowMode: "array",
    returnValue: "resultRows",
  });
}

/**
 * Run one statement once per parameter row, collapsing what would be N bridge
 * crossings into a single call. The statement is prepared once and reused: per
 * row it binds, steps to completion, then resets and clears the bindings (via
 * `reset(true)`, the official build's native `clearBindings`), so no row
 * inherits a previous row's values. It owns no transaction - it runs inside
 * whatever the caller has open - so a mid-batch failure is rolled back by the
 * caller's transaction, not here.
 *
 * Each row must carry exactly as many parameters as the statement has
 * placeholders. A row of the wrong arity is rejected with its index rather than
 * silently NULL-padded: for an internal primitive a mismatched row is a caller
 * bug, not a shorthand. Any failure throws an Error naming the row index, so a
 * mid-batch failure is diagnosable. An empty batch makes no work.
 */
export async function exec_batch(handle, sql, paramRows) {
  if (!paramRows || !paramRows.length) return;
  const stmt = handle.db.prepare(sql);
  try {
    const arity = stmt.parameterCount;
    for (let i = 0; i < paramRows.length; i += 1) {
      const row = paramRows[i] || [];
      if (row.length !== arity) {
        throw new Error(
          `exec_batch row ${i}: expected ${arity} parameters, got ${row.length}`,
        );
      }
      try {
        if (arity) stmt.bind(row);
        while (stmt.step()) {
          // a row-less write; drain any result rows without collecting them
        }
        stmt.reset(true); // reset + clearBindings: no row inherits the prior binds
      } catch (e) {
        throw new Error(`exec_batch row ${i}: ${e.message}`);
      }
    }
  } finally {
    stmt.finalize();
  }
}

/**
 * Run several distinct statements in order in a single bridge crossing. Unlike
 * `exec_batch` (one statement reused over many parameter rows), each entry
 * carries its own `sql` and positional `params`, so a statement is prepared,
 * stepped to completion, and finalised before the next runs. This is the shape
 * the per-write and per-delete index fan-out needs: a delete and an insert per
 * GSI/LSI - several different statements, one binding each - collapsed from one
 * crossing per operation into one crossing for the whole list.
 *
 * It owns no transaction - it runs inside whatever the caller has open - so a
 * mid-script failure is rolled back by the caller's transaction, not here. Any
 * failure (prepare, bind, or step) throws an Error naming the failing statement
 * index, so a mid-script failure is diagnosable. An empty list makes no work.
 *
 * Each statement's `params` bind its placeholders in order. The builders that
 * produce these pairs always match arity, so there is no per-statement arity
 * guard like `exec_batch`'s: a too-long array throws at `bind` (the only
 * mismatch the builders cannot produce), and that throw is reported with its
 * statement index like any other.
 */
export async function exec_script(handle, statements) {
  if (!statements || !statements.length) return;
  for (let i = 0; i < statements.length; i += 1) {
    const { sql, params } = statements[i];
    let stmt;
    try {
      stmt = handle.db.prepare(sql);
      if (params && params.length) stmt.bind(params);
      while (stmt.step()) {
        // a row-less write; drain any result rows without collecting them
      }
    } catch (e) {
      throw new Error(`exec_script statement ${i}: ${e.message}`);
    } finally {
      if (stmt) stmt.finalize();
    }
  }
}

/**
 * Close a database handle, releasing its connection so a re-open does not leak
 * the old one. When the last connection on a persistent pool closes, the pool
 * is paused: its OPFS sync access handles are relinquished (so another tab can
 * acquire the same database) while the files stay intact, and the pool stays
 * cached so a same-name re-open in this Worker unpauses rather than reinstalls.
 * The database is closed before pausing, since pauseVfs refuses to run with an
 * open file on the VFS. Nulling `handle.db` first makes a duplicate close a
 * no-op.
 */
export async function close(handle) {
  if (!handle || handle.db == null) return;
  const db = handle.db;
  handle.db = null;
  db.close();

  if (handle.name == null) return; // in-memory session: nothing pooled
  const pending = pools.get(handle.name);
  const entry = pending ? await pending.catch(() => null) : null;
  if (!entry) return;
  entry.refs -= 1;
  if (entry.refs <= 0 && !entry.poolUtil.isPaused()) {
    // Relinquish the sync access handles for another tab without destroying the
    // data. The pool stays in the registry (paused) for a later re-open.
    entry.poolUtil.pauseVfs();
  }
}
