//! Working [`StorageBackend`] over a wasm-bindgen bridge to the official
//! @sqlite.org/sqlite-wasm engine.
//!
//! `WasmBridgeBackend` runs the same SQL the native backend issues - both
//! consume the shared builders in [`sql_builders`] - but executes it against a
//! JS SQLite database through the bridge in `js/sqlite-wasm-bridge.js`. The
//! bridge runs inside a Web Worker and persists to OPFS via the official OPFS
//! SAHPool VFS, which browsers expose only in a Worker. The page drives the
//! engine over a message RPC; no cross-origin isolation (COOP/COEP) is
//! required.
//!
//! # Async, never blocking
//!
//! Every method awaits a real JS promise (the bridge call), so unlike the
//! native backend these futures genuinely suspend. The wasm `Database` facade
//! therefore exposes `async fn` and never calls `block_on` - the wasm main
//! thread must not block.
//!
//! # Coverage
//!
//! This backend serves every DynamoDB operation the native one does except
//! bulk put. What it doesn't provide - the database stats, `vacuum`, and the
//! cache-tracking calls, none of which a DynamoDB operation reaches - returns
//! the typed [`BackendError::Unsupported`], tagged with the capability so a
//! caller can feature-detect on it. See `docs/wasm.md`.

use std::cell::Cell;
use std::sync::Arc;

use wasm_bindgen::JsCast;
use wasm_bindgen::prelude::*;

use crate::storage::{
    CreateTableMetadata, DatabaseInfo, QueryParams, ScanParams, StreamRecord, TableMetadata,
    TableStats, TableStream,
};
use crate::storage_backend::ScannedRow;
use crate::storage_backend::journal_time::JournalTime;
use crate::storage_backend::sql_builders::{self, ScanOrder, SqlParam};
use crate::storage_backend::{
    BackendError, BackupItemRow, BackupTable, BaseItemRow, Clock, DataTable, GsiItemRow, IndexKind,
    IndexTable, IndexWriteOp, JournalChange, StorageBackend, SystemClock, VectorCandidateRow,
    VectorItemRow,
};
use crate::types::Tag;

#[wasm_bindgen(module = "/js/sqlite-wasm-bridge.js")]
extern "C" {
    #[wasm_bindgen(catch, js_name = "open")]
    async fn bridge_open(
        name: &str,
        ephemeral: bool,
        journal_ms: &js_sys::Function,
    ) -> Result<JsValue, JsValue>;

    #[wasm_bindgen(catch, js_name = "exec")]
    async fn bridge_exec(
        handle: &JsValue,
        sql: &str,
        params: js_sys::Array,
    ) -> Result<JsValue, JsValue>;

    #[wasm_bindgen(catch, js_name = "query")]
    async fn bridge_query(
        handle: &JsValue,
        sql: &str,
        params: js_sys::Array,
    ) -> Result<JsValue, JsValue>;

    #[wasm_bindgen(catch, js_name = "exec_batch")]
    async fn bridge_exec_batch(
        handle: &JsValue,
        sql: &str,
        param_rows: js_sys::Array,
    ) -> Result<JsValue, JsValue>;

    #[wasm_bindgen(catch, js_name = "exec_script")]
    async fn bridge_exec_script(
        handle: &JsValue,
        statements: js_sys::Array,
    ) -> Result<JsValue, JsValue>;

    #[wasm_bindgen(catch, js_name = "close")]
    async fn bridge_close(handle: &JsValue) -> Result<JsValue, JsValue>;
}

/// SQLite-backed storage backend driven through the JS bridge.
pub struct WasmBridgeBackend {
    /// Opaque JS handle returned by the bridge `open`.
    handle: JsValue,
    /// Active persistence mode reported by the bridge: `"opfs"` (survives
    /// reload) or `"memory"` (ephemeral). Surfaced so the widget can warn when
    /// a session will not persist.
    persistence_mode: String,
    /// Wall clock for the trait's stream/TTL paths; `web-time`-backed on wasm.
    clock: Arc<dyn Clock>,
    /// Whether `_tables` has the `physical_name` and `index_tables` columns,
    /// which a database recorded before schema version 13 lacks until the
    /// open's step adds them. Decides the column list metadata reads select.
    physical_name_columns: Cell<bool>,
    /// The time the restore journal's triggers stamp a row with, read from
    /// `clock` and fixed for each write transaction, as on native.
    journal_time: Arc<JournalTime>,
    /// Whether a write transaction this backend began is open. A change to a
    /// stream then runs in a savepoint inside it, and otherwise in a
    /// transaction of its own, as the native backend decides by asking SQLite.
    transaction_open: Cell<bool>,
}

impl WasmBridgeBackend {
    /// Open (or create) a SQLite database persisted under `name` (OPFS),
    /// bootstrapping the shared metadata schema on first use. Degrades to an
    /// ephemeral in-memory session where OPFS sync access handles are
    /// unavailable.
    pub async fn open(name: &str) -> Result<Self, BackendError> {
        Self::open_with(name, false).await
    }

    /// Open as [`open`](Self::open), but force an ephemeral in-memory session
    /// when `ephemeral` is true regardless of OPFS availability. The persistent
    /// path still degrades to memory on its own when OPFS is unusable.
    pub async fn open_with(name: &str, ephemeral: bool) -> Result<Self, BackendError> {
        // The bridge registers `dynoxide_journal_ms()` on the connection it
        // opens, every open a re-open included, and fails the open when it
        // can't, so no connection this backend holds lacks the function.
        let clock = SystemClock::arc();
        let journal_time = JournalTime::new();
        journal_time.set_clock(Arc::clone(&clock));
        // Handed over to JS, so the function SQLite holds keeps it alive for
        // as long as the connection, however this backend is dropped.
        let time = Arc::clone(&journal_time);
        let journal_ms: js_sys::Function =
            Closure::<dyn Fn() -> f64>::new(move || time.now_ms() as f64)
                .into_js_value()
                .unchecked_into();
        let handle = bridge_open(name, ephemeral, &journal_ms)
            .await
            .map_err(open_err)?;
        match Self::finish_open(handle.clone(), clock, journal_time).await {
            Ok(backend) => Ok(backend),
            Err(e) => {
                // An open that fails after the bridge opened still holds the
                // connection, and on OPFS the pool's reference to it, so a
                // retry or another tab could not acquire the file. Release
                // both; the open's own error is the one worth reporting.
                let _ = bridge_close(&handle).await;
                Err(e)
            }
        }
    }

    /// Everything an open does once the bridge has opened the database:
    /// bootstrap the schema, bring an earlier build's database up to date and
    /// record the version. [`open_with`](Self::open_with) closes the handle
    /// when this fails.
    async fn finish_open(
        handle: JsValue,
        clock: Arc<dyn Clock>,
        journal_time: Arc<JournalTime>,
    ) -> Result<Self, BackendError> {
        // The bridge reports which VFS it actually opened against; read it off
        // the handle before treating the handle as opaque.
        let persistence_mode = js_sys::Reflect::get(&handle, &JsValue::from_str("persistenceMode"))
            .ok()
            .and_then(|v| v.as_string())
            .unwrap_or_else(|| "unknown".to_string());
        // A database a newer build wrote is refused before anything here
        // writes to it, so it is left as it was found.
        refuse_newer_schema(&handle).await?;
        // Bootstrap the same metadata/config/stream schema the native backend
        // creates in `initialize`: all of it on a new database, and all but
        // the stream history on an existing one, which the step to schema
        // version 14 creates. Each is a multi-statement batch; the bridge runs
        // each statement in turn.
        let tables_exist = bridge_query(
            &handle,
            sql_builders::TABLE_EXISTS,
            params_to_js(&[SqlParam::text("_tables")]),
        )
        .await
        .map_err(js_err)?;
        let new_database = js_sys::Array::from(&tables_exist)
            .iter()
            .next()
            .is_none_or(|row| col_i64(&js_sys::Array::from(&row), 0) == 0);
        let schema = if new_database {
            sql_builders::INIT_SCHEMA
        } else {
            sql_builders::METADATA_SCHEMA
        };
        bridge_exec(&handle, schema, js_sys::Array::new())
            .await
            .map_err(js_err)?;
        // A database persisted before schema version 9 lacks the
        // `vector_index_definitions` column, and `CREATE TABLE IF NOT EXISTS`
        // cannot add it, so the column is added with an ALTER on open.
        //
        // The ALTER is asked for only when the column is genuinely missing.
        // `INIT_SCHEMA` above already creates `_tables` with it, so running the
        // ALTER unconditionally would fail on every open of every database
        // except a legacy one, leaving the tolerated-error path as the only
        // path most opens ever take. That is noisy, and it puts the whole open
        // one error-message rewording away from failing, since the tolerance is
        // a substring match. Native gates the equivalent migration on the
        // recorded schema version; the column check is the wasm equivalent and
        // works before any version has been stamped.
        let existing = bridge_query(
            &handle,
            sql_builders::TABLES_COLUMN_NAMES,
            js_sys::Array::new(),
        )
        .await
        .map_err(js_err)?;
        let has_vector_column = js_sys::Array::from(&existing).iter().any(|row| {
            col_text(&js_sys::Array::from(&row), 0).as_deref()
                == Some(sql_builders::VECTOR_INDEX_DEFINITIONS_COLUMN)
        });
        if !has_vector_column {
            // A real failure here fails the open: swallowing an OPFS fault
            // would leave the column absent and every later metadata statement
            // failing far from the cause.
            bridge_exec(
                &handle,
                sql_builders::ADD_VECTOR_INDEX_DEFINITIONS_COLUMN,
                js_sys::Array::new(),
            )
            .await
            .map_err(js_err)?;
        }
        let backend = Self {
            handle,
            persistence_mode,
            clock,
            physical_name_columns: Cell::new(false),
            journal_time,
            transaction_open: Cell::new(false),
        };
        // A database recorded before schema version 13 has no physical name
        // columns until its step adds them, so reads select NULL for them.
        backend.reload_metadata_columns().await?;
        // The version an earlier build recorded, read before this open records
        // its own. None for a database this open is creating, and for one the
        // wasm backend wrote before it began recording a version (v0.10 to
        // v0.13), which may need either migration.
        let recorded_version = backend.recorded_schema_version().await?;
        // A database an earlier build wrote may hold a multi-attribute GSI keyed
        // on its first attributes only, and number-rule sizes for the items of
        // a vector table. Bring both up to date through the steps the native
        // open runs, each in its own write transaction that records its version.
        crate::actions::schema_migrations::run_open_migrations(
            &backend,
            super::schema::open_migrations(recorded_version),
        )
        .await
        .map_err(|e| BackendError::Io(format!("bringing the database up to date: {e}")))?;
        // Record the schema version (if none is recorded yet) so future wasm
        // schema changes can migrate versioned, as the native backend does,
        // instead of accreting one unconditional ALTER per column.
        let (version_sql, version_params) =
            sql_builders::init_schema_version(sql_builders::SCHEMA_VERSION);
        bridge_exec(&backend.handle, &version_sql, params_to_js(&version_params))
            .await
            .map_err(js_err)?;
        Ok(backend)
    }

    /// Whether `_tables` has both physical name columns.
    async fn physical_name_columns_exist(&self) -> Result<bool, BackendError> {
        let rows = self
            .query(sql_builders::PHYSICAL_NAME_COLUMNS_EXIST, Vec::new())
            .await?;
        if rows.length() == 0 {
            return Ok(false);
        }
        let row: js_sys::Array = rows.get(0).unchecked_into();
        Ok(col_i64(&row, 0) == 1)
    }

    /// The active persistence mode: `"opfs"`, `"memory"`, or `"unknown"`.
    pub fn persistence_mode(&self) -> &str {
        &self.persistence_mode
    }

    /// Put an index table back the way a build before the tie digest made
    /// it, keeping its rows. For the harness fixture that leaves such a
    /// database behind for the browser spec to open.
    #[cfg(feature = "wasm-harness")]
    pub(crate) async fn index_table_before_tie_order(
        &self,
        index: &IndexTable<'_>,
        kind: IndexKind,
    ) -> Result<(), BackendError> {
        self.exec(
            &sql_builders::index_table_before_tie_order(index, kind),
            Vec::new(),
        )
        .await
    }

    /// Put every item of a data table back the way a build before the whole
    /// key digest stored it. For the harness fixture that leaves such a
    /// database behind for the browser spec to open.
    #[cfg(feature = "wasm-harness")]
    pub(crate) async fn key_digests_before_full(
        &self,
        table: DataTable<'_>,
    ) -> Result<(), BackendError> {
        self.exec(&sql_builders::key_digests_before_full(table), Vec::new())
            .await
    }

    /// The `(pk, hash_prefix)` of every item of a data table. For the harness
    /// check of the digests an open wrote.
    #[cfg(feature = "wasm-harness")]
    pub(crate) async fn key_digests(
        &self,
        table: DataTable<'_>,
    ) -> Result<Vec<(String, String)>, BackendError> {
        let rows = self
            .query(
                &format!("SELECT pk, hash_prefix FROM \"{}\"", table.escaped()),
                Vec::new(),
            )
            .await?;
        let mut digests = Vec::with_capacity(rows.length() as usize);
        for i in 0..rows.length() {
            let row: js_sys::Array = rows.get(i).unchecked_into();
            digests.push((
                col_text(&row, 0).unwrap_or_default(),
                col_text(&row, 1).unwrap_or_default(),
            ));
        }
        Ok(digests)
    }

    /// The name of every table and index in the database. For the harness
    /// check of what an open left behind.
    #[cfg(feature = "wasm-harness")]
    pub(crate) async fn schema_object_names(&self) -> Result<Vec<String>, BackendError> {
        let rows = self
            .query(sql_builders::SCHEMA_OBJECT_NAMES, Vec::new())
            .await?;
        let mut names = Vec::with_capacity(rows.length() as usize);
        for i in 0..rows.length() {
            let row: js_sys::Array = rows.get(i).unchecked_into();
            names.push(col_text(&row, 0).unwrap_or_default());
        }
        Ok(names)
    }

    /// Close the underlying SQLite connection. The wasm engine calls this
    /// before a re-open swaps in a new database, so the old connection (and the
    /// OPFS handles behind it) is released rather than leaked.
    pub async fn close(&self) -> Result<(), BackendError> {
        bridge_close(&self.handle).await.map_err(js_err)?;
        Ok(())
    }

    /// Run a statement that returns no rows.
    pub(crate) async fn exec(
        &self,
        sql: &str,
        params: Vec<SqlParam<'_>>,
    ) -> Result<(), BackendError> {
        bridge_exec(&self.handle, sql, params_to_js(&params))
            .await
            .map_err(js_err)?;
        Ok(())
    }

    /// Run one statement once per parameter row in a single bridge crossing,
    /// reusing one prepared statement on the JS side. Owns no transaction: the
    /// caller's open transaction supplies atomicity, and a mid-batch failure
    /// (reported by the bridge with the failing row index) is rolled back by
    /// that caller. Collapses what the per-row loop paid as N wasm/JS/Worker
    /// crossings into one.
    async fn exec_batch(
        &self,
        sql: &str,
        rows: Vec<Vec<SqlParam<'_>>>,
    ) -> Result<(), BackendError> {
        bridge_exec_batch(&self.handle, sql, params_rows_to_js(&rows))
            .await
            .map_err(js_err)?;
        Ok(())
    }

    /// Run several distinct `(sql, params)` statements in order in a single
    /// bridge crossing. Like [`exec_batch`](Self::exec_batch) it owns no
    /// transaction: the caller's open transaction supplies atomicity, and a
    /// mid-script failure (reported by the bridge with the failing statement
    /// index) is rolled back by that caller. Collapses the per-index fan-out -
    /// a delete and an insert per GSI/LSI - from one crossing per operation into
    /// one crossing for the whole list.
    async fn exec_script(&self, statements: js_sys::Array) -> Result<(), BackendError> {
        bridge_exec_script(&self.handle, statements)
            .await
            .map_err(js_err)?;
        Ok(())
    }

    /// Run a query, returning rows as a JS array of column arrays.
    async fn query(
        &self,
        sql: &str,
        params: Vec<SqlParam<'_>>,
    ) -> Result<js_sys::Array, BackendError> {
        let rows = bridge_query(&self.handle, sql, params_to_js(&params))
            .await
            .map_err(js_err)?;
        Ok(rows.unchecked_into())
    }

    /// Read a `(count, bytes)` pair from a two-column statement.
    async fn count_and_size(
        &self,
        sql: &str,
        params: Vec<SqlParam<'_>>,
    ) -> Result<(i64, i64), BackendError> {
        let rows = self.query(sql, params).await?;
        if rows.length() == 0 {
            return Ok((0, 0));
        }
        let row: js_sys::Array = rows.get(0).unchecked_into();
        Ok((col_i64(&row, 0), col_i64(&row, 1)))
    }

    /// Count the rows of an `item_json` statement and total each entry's
    /// projected size.
    async fn count_and_size_entries(
        &self,
        sql: &str,
        params: Vec<SqlParam<'_>>,
    ) -> Result<(i64, i64), BackendError> {
        let rows = self.query(sql, params).await?;
        let mut bytes = 0i64;
        for i in 0..rows.length() {
            let row: js_sys::Array = rows.get(i).unchecked_into();
            let json = col_text(&row, 0).unwrap_or_default();
            bytes += super::projected_entry_size(&json)?;
        }
        Ok((rows.length() as i64, bytes))
    }

    /// Run a stream history read, as the native backend's `read_streams`
    /// does.
    async fn read_streams(
        &self,
        sql: &str,
        params: Vec<SqlParam<'_>>,
    ) -> Result<Vec<TableStream>, BackendError> {
        let rows = self.query(sql, params).await?;
        let mut streams = Vec::with_capacity(rows.length() as usize);
        for i in 0..rows.length() {
            let row: js_sys::Array = rows.get(i).unchecked_into();
            let ends_at = row.get(5);
            let tags = match col_text(&row, 7) {
                Some(json) => serde_json::from_str(&json)
                    .map_err(|e| BackendError::Other(format!("Bad tags JSON: {e}")))?,
                None => Vec::new(),
            };
            streams.push(TableStream {
                table_name: col_text(&row, 0).unwrap_or_default(),
                label: col_text(&row, 1).unwrap_or_default(),
                view_type: col_text(&row, 2).unwrap_or_default(),
                key_schema: col_text(&row, 3).unwrap_or_default(),
                starts_after: col_i64(&row, 4),
                ends_at: (!ends_at.is_null() && !ends_at.is_undefined()).then(|| col_i64(&row, 5)),
                created_at: col_i64(&row, 6),
                tags,
            });
        }
        Ok(streams)
    }

    /// Begin a change to a stream: a savepoint inside the open transaction,
    /// or a transaction of its own. True when it began its own.
    async fn begin_stream_change(&self) -> Result<bool, BackendError> {
        if self.transaction_open.get() {
            self.exec(sql_builders::STREAM_CHANGE_BEGIN, Vec::new())
                .await?;
            Ok(false)
        } else {
            self.begin_transaction().await?;
            Ok(true)
        }
    }

    /// End a change to a stream [`begin_stream_change`](Self::begin_stream_change)
    /// began: keep what it did when `result` is `Ok`, and undo it otherwise.
    async fn end_stream_change<T>(
        &self,
        own_transaction: bool,
        result: Result<T, BackendError>,
    ) -> Result<T, BackendError> {
        match (own_transaction, result) {
            (true, Ok(value)) => match self.commit().await {
                Ok(()) => Ok(value),
                Err(e) => {
                    let _ = self.rollback().await;
                    Err(e)
                }
            },
            (true, Err(e)) => {
                let _ = self.rollback().await;
                Err(e)
            }
            (false, Ok(value)) => {
                self.exec(sql_builders::STREAM_CHANGE_KEEP, Vec::new())
                    .await?;
                Ok(value)
            }
            (false, Err(e)) => {
                // Best effort: when the transaction around the savepoint has
                // gone, so has everything the change did.
                let _ = self
                    .exec(sql_builders::STREAM_CHANGE_UNDO, Vec::new())
                    .await;
                Err(e)
            }
        }
    }

    /// The steps of [`StorageBackend::enable_stream`], as the native backend
    /// takes them.
    async fn enable_stream_steps(
        &self,
        table_name: &str,
        view_type: &str,
        label: &str,
    ) -> Result<(), BackendError> {
        // Ending the open stream comes first: it is a write, so the reads
        // below are made under the write lock.
        let (sql, params) = sql_builders::close_open_stream(table_name);
        self.exec(&sql, params).await?;
        let (sql, params) = sql_builders::table_key_schema(table_name);
        let rows = self.query(&sql, params).await?;
        let key_schema = if rows.length() == 0 {
            None
        } else {
            col_text(&rows.get(0).unchecked_into(), 0)
        };
        let Some(key_schema) = key_schema else {
            return Ok(());
        };
        let mut label = label.to_string();
        while self.stream_label_taken(table_name, &label).await? {
            label = crate::streams::next_stream_label(&label);
        }
        let created_at = self.clock().now_unix_secs() as i64;
        let (sql, params) =
            sql_builders::open_stream(table_name, &label, view_type, &key_schema, created_at);
        self.exec(&sql, params).await?;
        let (sql, params) = sql_builders::enable_table_stream(table_name, view_type, &label);
        self.exec(&sql, params).await
    }

    /// Whether a table name has had a stream with `label`.
    async fn stream_label_taken(
        &self,
        table_name: &str,
        label: &str,
    ) -> Result<bool, BackendError> {
        let (sql, params) = sql_builders::stream_label_taken(table_name, label);
        let rows = self.query(&sql, params).await?;
        Ok(rows.length() > 0 && col_i64(&rows.get(0).unchecked_into(), 0) != 0)
    }

    /// Change one stream's tags with `change`, as the native backend does.
    /// `false`, changing nothing, when the table name has had no stream with
    /// that label.
    async fn change_stream_tags(
        &self,
        table_name: &str,
        label: &str,
        change: impl FnOnce(Vec<Tag>) -> Result<Vec<Tag>, BackendError>,
    ) -> Result<bool, BackendError> {
        let own = self.begin_stream_change().await?;
        let result = async {
            let (sql, params) = sql_builders::stream_tags(table_name, label);
            let rows = self.query(&sql, params).await?;
            if rows.length() == 0 {
                return Ok(false);
            }
            let existing = match col_text(&rows.get(0).unchecked_into(), 0) {
                Some(json) => serde_json::from_str(&json)
                    .map_err(|e| BackendError::Other(format!("Bad tags JSON: {e}")))?,
                None => Vec::new(),
            };
            let tags = change(existing)?;
            let json = if tags.is_empty() {
                None
            } else {
                Some(serde_json::to_string(&tags).map_err(|e| BackendError::Other(e.to_string()))?)
            };
            let (sql, params) = sql_builders::set_stream_tags(table_name, label, json.as_deref());
            self.exec(&sql, params).await?;
            Ok(true)
        }
        .await;
        self.end_stream_change(own, result).await
    }

    /// Insert one stream record, with an event id of its own.
    #[allow(clippy::too_many_arguments)]
    async fn insert_stream_record_row(
        &self,
        table_name: &str,
        event_name: &str,
        keys_json: &str,
        new_image: Option<&str>,
        old_image: Option<&str>,
        sequence_number: &str,
        shard_id: &str,
        created_at: i64,
        created_at_ms: Option<i64>,
        user_identity: Option<&str>,
    ) -> Result<(), BackendError> {
        // Globally unique, as DynamoDB's eventID is: 32 lowercase hex digits.
        let event_id = uuid::Uuid::new_v4().simple().to_string();
        let (sql, params) = sql_builders::insert_stream_record(
            table_name,
            event_name,
            keys_json,
            new_image,
            old_image,
            sequence_number,
            shard_id,
            created_at,
            created_at_ms,
            user_identity,
            &event_id,
        );
        self.exec(sql, params).await
    }

    /// Read `_tables` rows in the column order the metadata reads select.
    async fn read_metadata_rows(&self, sql: &str) -> Result<Vec<TableMetadata>, BackendError> {
        let rows = self.query(sql, Vec::new()).await?;
        let mut tables = Vec::with_capacity(rows.length() as usize);
        for i in 0..rows.length() {
            tables.push(row_to_metadata(&rows.get(i).unchecked_into()));
        }
        Ok(tables)
    }

    /// Shared put path: capture the prior value, then insert-or-replace.
    async fn put(
        &self,
        table: DataTable<'_>,
        pk: &str,
        sk: &str,
        item_json: &str,
        item_size: usize,
    ) -> Result<Option<String>, BackendError> {
        let old_item = self.get_item(table, pk, sk).await?;
        let (sql, params) = sql_builders::put_item(table, pk, sk, item_json, item_size);
        self.exec(&sql, params).await?;
        Ok(old_item)
    }
}

/// Refuse a database a newer build wrote, reading it and nothing more (see
/// `schema::refuse_newer`). A database with no `_config` table yet records no
/// version.
async fn refuse_newer_schema(handle: &JsValue) -> Result<(), BackendError> {
    let config: js_sys::Array = bridge_query(
        handle,
        sql_builders::TABLE_EXISTS,
        params_to_js(&[SqlParam::text("_config")]),
    )
    .await
    .map_err(js_err)?
    .unchecked_into();
    if config.length() == 0 || col_i64(&config.get(0).unchecked_into(), 0) != 1 {
        return Ok(());
    }
    let rows = bridge_query(
        handle,
        sql_builders::GET_SCHEMA_VERSION,
        js_sys::Array::new(),
    )
    .await
    .map_err(js_err)?;
    let value = js_sys::Array::from(&rows)
        .iter()
        .next()
        .and_then(|row| col_text(&js_sys::Array::from(&row), 0));
    super::schema::accept_recorded(value.as_deref())
        .map(|_| ())
        .map_err(BackendError::Other)
}

// --- JS <-> SqlParam conversion and row readers -------------------------

/// Convert bound parameters to a positional JS array (`?1` -> index 0).
fn params_to_js(params: &[SqlParam<'_>]) -> js_sys::Array {
    let arr = js_sys::Array::new();
    for p in params {
        arr.push(&sqlparam_to_js(p));
    }
    arr
}

/// Convert a batch of parameter rows to a JS array of positional arrays - the
/// array-of-arrays shape `exec_batch` binds one row at a time.
fn params_rows_to_js(rows: &[Vec<SqlParam<'_>>]) -> js_sys::Array {
    let arr = js_sys::Array::new();
    for row in rows {
        arr.push(&params_to_js(row));
    }
    arr
}

/// Resolve one [`IndexWriteOp`] to the `(sql, params)` the wasm bridge runs for
/// it, through the same shared [`sql_builders`] the per-item methods use. The
/// returned `SqlParam`s borrow from `op`, so the value must outlive this pair.
fn index_write_op_sql(op: &IndexWriteOp) -> (String, Vec<SqlParam<'_>>) {
    match op {
        IndexWriteOp::DeleteGsi {
            index,
            table_pk,
            table_sk,
        } => sql_builders::delete_gsi_item(index, table_pk, table_sk),
        IndexWriteOp::InsertGsi {
            index,
            gsi_pk,
            gsi_sk,
            tie_hash,
            table_pk,
            table_sk,
            item_json,
            partition_hash,
        } => (
            sql_builders::gsi_insert_sql(index),
            sql_builders::gsi_insert_params(
                gsi_pk,
                gsi_sk,
                tie_hash,
                table_pk,
                table_sk,
                item_json,
                partition_hash,
            ),
        ),
        IndexWriteOp::DeleteLsi {
            index,
            base_pk,
            base_sk,
        } => sql_builders::delete_lsi_item(index, base_pk, base_sk),
        IndexWriteOp::InsertLsi {
            index,
            pk,
            sk,
            tie_hash,
            base_pk,
            base_sk,
            item_json,
            partition_hash,
        } => (
            sql_builders::lsi_insert_sql(index),
            sql_builders::lsi_insert_params(
                pk,
                sk,
                tie_hash,
                base_pk,
                base_sk,
                item_json,
                partition_hash,
            ),
        ),
        IndexWriteOp::DeleteVector {
            index,
            table_pk,
            table_sk,
        } => sql_builders::delete_vector_item(index, table_pk, table_sk),
        IndexWriteOp::InsertVector { index, row } => (
            sql_builders::vector_insert_sql(index),
            sql_builders::vector_insert_params(
                &row.table_pk,
                &row.table_sk,
                &row.hash_value,
                &row.vector_json,
                &row.filter_json,
                &row.item_json,
                row.entry_bytes,
            ),
        ),
    }
}

/// Convert an index-write op list to the JS array of `{ sql, params }` objects
/// `exec_script` runs in order. Unlike [`params_rows_to_js`] (positional arrays
/// for one reused statement), each entry pairs its own SQL with its own params,
/// since the fan-out is several different statements.
fn params_scripts_to_js(ops: &[IndexWriteOp]) -> js_sys::Array {
    let arr = js_sys::Array::new();
    for op in ops {
        let (sql, params) = index_write_op_sql(op);
        let stmt = js_sys::Object::new();
        js_sys::Reflect::set(&stmt, &JsValue::from_str("sql"), &JsValue::from_str(&sql))
            .expect("Reflect::set on a fresh object cannot fail");
        js_sys::Reflect::set(&stmt, &JsValue::from_str("params"), &params_to_js(&params))
            .expect("Reflect::set on a fresh object cannot fail");
        arr.push(&stmt);
    }
    arr
}

fn sqlparam_to_js(p: &SqlParam<'_>) -> JsValue {
    match p {
        SqlParam::Text(s) => JsValue::from_str(s),
        // JS numbers are f64, lossless only within 2^53. The integer params here
        // (sizes, counts, epoch seconds) stay inside that and bind as numbers; a
        // larger value binds as a BigInt so it round-trips with col_i64's read.
        SqlParam::Integer(i) => {
            const SAFE: i64 = 1 << 53;
            if (-SAFE..=SAFE).contains(i) {
                JsValue::from_f64(*i as f64)
            } else {
                js_sys::BigInt::from(*i).into()
            }
        }
        SqlParam::Real(f) => JsValue::from_f64(*f),
        SqlParam::Blob(b) => js_sys::Uint8Array::from(&**b).into(),
        SqlParam::Null => JsValue::NULL,
    }
}

/// Read column `i` as text, treating SQL NULL/undefined as `None`.
fn col_text(row: &js_sys::Array, i: u32) -> Option<String> {
    let v = row.get(i);
    if v.is_null() || v.is_undefined() {
        None
    } else {
        v.as_string()
    }
}

/// Read column `i` as an integer (0 when absent or non-numeric).
///
/// A value outside f64's safe range comes back as a BigInt, which `as_f64`
/// cannot read; decode it explicitly rather than truncating to 0.
fn col_i64(row: &js_sys::Array, i: u32) -> i64 {
    let v = row.get(i);
    if let Some(f) = v.as_f64() {
        return f as i64;
    }
    if let Ok(big) = v.dyn_into::<js_sys::BigInt>()
        && let Some(s) = big.to_string(10).ok().and_then(|js| js.as_string())
        && let Ok(n) = s.parse::<i64>()
    {
        return n;
    }
    0
}

/// Read column `i` as an integer, treating SQL NULL/undefined as `None`.
fn col_opt_i64(row: &js_sys::Array, i: u32) -> Option<i64> {
    let v = row.get(i);
    (!v.is_null() && !v.is_undefined()).then(|| col_i64(row, i))
}

/// A [`DynoxideError`](crate::errors::DynoxideError) from code both backends
/// share, as a backend error, keeping a validation failure's words.
fn shared_err(e: crate::errors::DynoxideError) -> BackendError {
    match e {
        crate::errors::DynoxideError::ValidationException(msg) => BackendError::Validation(msg),
        other => BackendError::Other(other.to_string()),
    }
}

/// Map query/scan result rows (each `[c0, c1, c2]`) to `(String, String, String)`.
/// Map scan rows, `(key, sort key, item_json, digest)` each, to
/// [`ScannedRow`]s.
fn rows_to_scanned(rows: &js_sys::Array) -> Vec<ScannedRow> {
    let mut out = Vec::with_capacity(rows.length() as usize);
    for i in 0..rows.length() {
        let row: js_sys::Array = rows.get(i).unchecked_into();
        out.push((
            col_text(&row, 0).unwrap_or_default(),
            col_text(&row, 1).unwrap_or_default(),
            col_text(&row, 2).unwrap_or_default(),
            col_text(&row, 3).unwrap_or_default(),
        ));
    }
    out
}

fn rows_to_triples(rows: &js_sys::Array) -> Vec<(String, String, String)> {
    let mut out = Vec::with_capacity(rows.length() as usize);
    for i in 0..rows.length() {
        let row: js_sys::Array = rows.get(i).unchecked_into();
        out.push((
            col_text(&row, 0).unwrap_or_default(),
            col_text(&row, 1).unwrap_or_default(),
            col_text(&row, 2).unwrap_or_default(),
        ));
    }
    out
}

/// Map a `_tables` row (column order per [`sql_builders`]) to [`TableMetadata`].
fn row_to_metadata(row: &js_sys::Array) -> TableMetadata {
    TableMetadata {
        table_name: col_text(row, 0).unwrap_or_default(),
        key_schema: col_text(row, 1).unwrap_or_default(),
        attribute_definitions: col_text(row, 2).unwrap_or_default(),
        gsi_definitions: col_text(row, 3),
        lsi_definitions: col_text(row, 4),
        stream_enabled: col_i64(row, 5) != 0,
        stream_view_type: col_text(row, 6),
        stream_label: col_text(row, 7),
        ttl_attribute: col_text(row, 8),
        ttl_enabled: col_i64(row, 9) != 0,
        created_at: col_i64(row, 10),
        table_status: col_text(row, 11).unwrap_or_default(),
        billing_mode: col_text(row, 12),
        provisioned_throughput: col_text(row, 13),
        sse_specification: col_text(row, 14),
        table_class: col_text(row, 15),
        deletion_protection_enabled: col_i64(row, 16) != 0,
        on_demand_throughput: col_text(row, 17),
        table_id: col_text(row, 18),
        vector_index_definitions: col_text(row, 19),
        physical_name: col_text(row, 20),
        index_tables: col_text(row, 21),
    }
}

/// Map a JS error from the bridge's `open` to a backend error, recognising the
/// `OpfsUnavailableError` the bridge throws for a busy database so it surfaces
/// as a distinct [`BackendError::OpfsUnavailable`] (and thence a stable
/// `com.dynoxide.wasm#OpfsUnavailable` envelope), not a generic failure.
fn open_err(e: JsValue) -> BackendError {
    let is_opfs = js_sys::Reflect::get(&e, &JsValue::from_str("name"))
        .ok()
        .and_then(|v| v.as_string())
        .as_deref()
        == Some("OpfsUnavailableError");
    if is_opfs {
        let msg = js_sys::Reflect::get(&e, &JsValue::from_str("message"))
            .ok()
            .and_then(|v| v.as_string())
            .unwrap_or_else(|| "OPFS is unavailable".to_string());
        return BackendError::OpfsUnavailable(msg);
    }
    js_err(e)
}

/// Wrap a JS error from the bridge as a backend error.
fn js_err(e: JsValue) -> BackendError {
    // A thrown Error object is not a string primitive, so `as_string` is None and
    // the message would fall through to noisy Debug output. Read its `.message`
    // first so the bridge's curated text (e.g. the OPFS busy guidance) is clean.
    let msg = e
        .as_string()
        .or_else(|| {
            js_sys::Reflect::get(&e, &JsValue::from_str("message"))
                .ok()
                .and_then(|v| v.as_string())
        })
        .unwrap_or_else(|| format!("{e:?}"));
    // A data or index table that isn't there, as the native backend reports
    // it, so the request is answered as for a table that isn't there.
    super::error::missing_table(&msg)
        .unwrap_or_else(|| BackendError::Other(format!("sqlite-wasm: {msg}")))
}

/// A capability this backend does not provide: the database stats, `vacuum`
/// and the cache-tracking calls. Each surfaces as the typed
/// `BackendError::Unsupported { capability }`, so a caller can feature-detect on
/// the capability tag rather than parse a message.
fn unsupported(capability: &'static str) -> BackendError {
    BackendError::Unsupported { capability }
}

impl StorageBackend for WasmBridgeBackend {
    fn clock(&self) -> &dyn Clock {
        self.clock.as_ref()
    }

    // --- Table metadata --------------------------------------------------

    async fn insert_table_metadata(&self, m: &CreateTableMetadata<'_>) -> Result<(), BackendError> {
        let (sql, params) = sql_builders::insert_table_metadata(m);
        self.exec(&sql, params).await
    }

    async fn get_table_metadata(
        &self,
        table_name: &str,
    ) -> Result<Option<TableMetadata>, BackendError> {
        let (sql, params) =
            sql_builders::get_table_metadata(table_name, self.physical_name_columns.get());
        let rows = self.query(&sql, params).await?;
        if rows.length() == 0 {
            return Ok(None);
        }
        let row: js_sys::Array = rows.get(0).unchecked_into();
        Ok(Some(row_to_metadata(&row)))
    }

    async fn delete_table_metadata(&self, table_name: &str) -> Result<bool, BackendError> {
        let existed = self.table_exists(table_name).await?;
        let (sql, params) = sql_builders::delete_table_metadata(table_name);
        self.exec(&sql, params).await?;
        Ok(existed)
    }

    async fn update_table_metadata(
        &self,
        table_name: &str,
        attribute_definitions: &str,
        gsi_definitions: Option<&str>,
    ) -> Result<(), BackendError> {
        let (sql, params) =
            sql_builders::update_table_metadata(table_name, attribute_definitions, gsi_definitions);
        self.exec(&sql, params).await
    }

    async fn update_vector_index_definitions(
        &self,
        table_name: &str,
        vector_index_definitions: Option<&str>,
    ) -> Result<(), BackendError> {
        let (sql, params) =
            sql_builders::update_vector_index_definitions(table_name, vector_index_definitions);
        self.exec(&sql, params).await
    }

    async fn update_provisioned_throughput(
        &self,
        table_name: &str,
        provisioned_throughput: &str,
    ) -> Result<(), BackendError> {
        let (sql, params) =
            sql_builders::update_provisioned_throughput(table_name, provisioned_throughput);
        self.exec(&sql, params).await
    }

    async fn clear_provisioned_throughput(&self, table_name: &str) -> Result<(), BackendError> {
        let (sql, params) = sql_builders::clear_provisioned_throughput(table_name);
        self.exec(&sql, params).await
    }

    async fn update_billing_mode(
        &self,
        table_name: &str,
        billing_mode: &str,
    ) -> Result<(), BackendError> {
        let (sql, params) = sql_builders::update_billing_mode(table_name, billing_mode);
        self.exec(&sql, params).await
    }

    async fn update_table_class(
        &self,
        table_name: &str,
        table_class: &str,
    ) -> Result<(), BackendError> {
        let (sql, params) = sql_builders::update_table_class(table_name, table_class);
        self.exec(&sql, params).await
    }

    async fn get_record(&self, key: &str) -> Result<Option<String>, BackendError> {
        let (sql, params) = sql_builders::get_record(key);
        let rows = self.query(&sql, params).await?;
        if rows.length() == 0 {
            return Ok(None);
        }
        let row: js_sys::Array = rows.get(0).unchecked_into();
        Ok(col_text(&row, 0))
    }

    async fn set_record(&self, key: &str, value: Option<&str>) -> Result<(), BackendError> {
        let (sql, params) = match value {
            Some(value) => sql_builders::set_record(key, value),
            None => sql_builders::delete_records(&[key.to_string()]),
        };
        self.exec(&sql, params).await
    }

    async fn delete_records(&self, keys: &[String]) -> Result<(), BackendError> {
        if keys.is_empty() {
            return Ok(());
        }
        let (sql, params) = sql_builders::delete_records(keys);
        self.exec(&sql, params).await
    }

    async fn list_records(&self, kind: &str) -> Result<Vec<(String, String)>, BackendError> {
        let (sql, params) = sql_builders::list_records(kind);
        let rows = self.query(&sql, params).await?;
        let mut records = Vec::with_capacity(rows.length() as usize);
        for i in 0..rows.length() {
            let row: js_sys::Array = rows.get(i).unchecked_into();
            if let (Some(key), Some(value)) = (col_text(&row, 0), col_text(&row, 1)) {
                records.push((key, value));
            }
        }
        Ok(records)
    }

    async fn update_on_demand_throughput(
        &self,
        table_name: &str,
        on_demand_throughput: &str,
    ) -> Result<(), BackendError> {
        let (sql, params) =
            sql_builders::update_on_demand_throughput(table_name, on_demand_throughput);
        self.exec(&sql, params).await
    }

    async fn clear_on_demand_throughput(&self, table_name: &str) -> Result<(), BackendError> {
        let (sql, params) = sql_builders::clear_on_demand_throughput(table_name);
        self.exec(&sql, params).await
    }

    async fn get_tags(&self, table_name: &str) -> Result<Vec<Tag>, BackendError> {
        let (sql, params) = sql_builders::table_tags(table_name);
        let rows = self.query(&sql, params).await?;
        let json = if rows.length() == 0 {
            None
        } else {
            col_text(&rows.get(0).unchecked_into(), 0)
        };
        match json {
            Some(json) => serde_json::from_str(&json)
                .map_err(|e| BackendError::Other(format!("Bad tags JSON: {e}"))),
            None => Ok(Vec::new()),
        }
    }

    async fn set_tags(&self, table_name: &str, new_tags: &[Tag]) -> Result<(), BackendError> {
        let merged = crate::storage::merge_tags(self.get_tags(table_name).await?, new_tags)
            .map_err(shared_err)?;
        let json =
            serde_json::to_string(&merged).map_err(|e| BackendError::Other(e.to_string()))?;
        let (sql, params) = sql_builders::set_table_tags(table_name, Some(&json));
        self.exec(&sql, params).await
    }

    async fn update_deletion_protection(
        &self,
        table_name: &str,
        enabled: bool,
    ) -> Result<(), BackendError> {
        let (sql, params) = sql_builders::update_deletion_protection(table_name, enabled);
        self.exec(&sql, params).await
    }

    async fn remove_tags(&self, table_name: &str, keys: &[String]) -> Result<(), BackendError> {
        let mut tags = self.get_tags(table_name).await?;
        tags.retain(|t| !keys.contains(&t.key));
        let json = if tags.is_empty() {
            None
        } else {
            Some(serde_json::to_string(&tags).map_err(|e| BackendError::Other(e.to_string()))?)
        };
        let (sql, params) = sql_builders::set_table_tags(table_name, json.as_deref());
        self.exec(&sql, params).await
    }

    async fn list_table_names(&self) -> Result<Vec<String>, BackendError> {
        let (sql, params) = sql_builders::list_table_names();
        let rows = self.query(&sql, params).await?;
        let mut names = Vec::with_capacity(rows.length() as usize);
        for i in 0..rows.length() {
            let row: js_sys::Array = rows.get(i).unchecked_into();
            if let Some(name) = col_text(&row, 0) {
                names.push(name);
            }
        }
        Ok(names)
    }

    async fn table_exists(&self, table_name: &str) -> Result<bool, BackendError> {
        let (sql, params) = sql_builders::table_exists(table_name);
        let rows = self.query(&sql, params).await?;
        if rows.length() == 0 {
            return Ok(false);
        }
        let row: js_sys::Array = rows.get(0).unchecked_into();
        Ok(col_i64(&row, 0) > 0)
    }

    async fn table_has_column(
        &self,
        index: &IndexTable<'_>,
        column: &str,
    ) -> Result<bool, BackendError> {
        let rows = self
            .query(
                sql_builders::TABLE_HAS_COLUMN,
                vec![SqlParam::text(index.name()), SqlParam::text(column)],
            )
            .await?;
        if rows.length() == 0 {
            return Ok(false);
        }
        let row: js_sys::Array = rows.get(0).unchecked_into();
        Ok(col_i64(&row, 0) == 1)
    }

    async fn data_table_exists(&self, table: DataTable<'_>) -> Result<bool, BackendError> {
        let rows = self
            .query(
                sql_builders::TABLE_EXISTS,
                vec![SqlParam::text(table.name())],
            )
            .await?;
        if rows.length() == 0 {
            return Ok(false);
        }
        let row: js_sys::Array = rows.get(0).unchecked_into();
        Ok(col_i64(&row, 0) == 1)
    }

    async fn sqlite_table_names(&self) -> Result<Vec<String>, BackendError> {
        let rows = self
            .query(sql_builders::SQLITE_TABLE_NAMES, Vec::new())
            .await?;
        let mut names = Vec::with_capacity(rows.length() as usize);
        for i in 0..rows.length() {
            let row: js_sys::Array = rows.get(i).unchecked_into();
            if let Some(name) = col_text(&row, 0) {
                names.push(name);
            }
        }
        Ok(names)
    }

    async fn add_physical_name_columns(&self) -> Result<(), BackendError> {
        // A database this open created already has both columns, from
        // `INIT_SCHEMA`, so the ALTERs are run only when they are missing
        // rather than left to fail as duplicates on every new database.
        if self.physical_name_columns_exist().await? {
            return Ok(());
        }
        for sql in [
            sql_builders::ADD_PHYSICAL_NAME_COLUMN,
            sql_builders::ADD_INDEX_TABLES_COLUMN,
        ] {
            match self.exec(sql, Vec::new()).await {
                Err(e) if sql_builders::is_duplicate_column_error(&e.to_string()) => {}
                result => result?,
            }
        }
        Ok(())
    }

    async fn set_physical_names(
        &self,
        table_name: &str,
        physical_name: Option<&str>,
        index_tables: Option<&str>,
    ) -> Result<(), BackendError> {
        let (sql, params) =
            sql_builders::set_physical_names(table_name, physical_name, index_tables);
        self.exec(&sql, params).await
    }

    async fn set_index_tables(
        &self,
        table_name: &str,
        table_id: Option<&str>,
        index_tables: Option<&str>,
    ) -> Result<bool, BackendError> {
        let (sql, params) = sql_builders::set_index_tables(table_name, table_id, index_tables);
        self.exec(&sql, params).await?;
        let rows = self.query("SELECT changes()", Vec::new()).await?;
        let row: js_sys::Array = rows.get(0).unchecked_into();
        Ok(col_i64(&row, 0) > 0)
    }

    async fn reload_metadata_columns(&self) -> Result<(), BackendError> {
        let present = self.physical_name_columns_exist().await?;
        self.physical_name_columns.set(present);
        Ok(())
    }

    // --- Data tables -----------------------------------------------------

    async fn create_data_table(&self, table: DataTable<'_>) -> Result<(), BackendError> {
        let (sql, params) = sql_builders::create_data_table(table);
        self.exec(&sql, params).await
    }

    async fn copy_into_backup(
        &self,
        backup: &BackupTable,
        from: DataTable<'_>,
    ) -> Result<(i64, i64), BackendError> {
        let (sql, params) = sql_builders::copy_into_backup(backup, from);
        self.exec(&sql, params).await?;
        let (sql, params) = sql_builders::backup_count_and_size(backup);
        self.count_and_size(&sql, params).await
    }

    async fn backup_items_page(
        &self,
        backup: &BackupTable,
        after: i64,
        limit: usize,
    ) -> Result<Vec<BackupItemRow>, BackendError> {
        let (sql, params) = sql_builders::backup_items_page(backup, after, limit);
        let rows = self.query(&sql, params).await?;
        let mut page = Vec::with_capacity(rows.length() as usize);
        for i in 0..rows.length() {
            let row: js_sys::Array = rows.get(i).unchecked_into();
            page.push(BackupItemRow {
                rowid: col_i64(&row, 0),
                pk: col_text(&row, 1).unwrap_or_default(),
                sk: col_text(&row, 2).unwrap_or_default(),
                item_json: col_text(&row, 3).unwrap_or_default(),
                item_size: col_i64(&row, 4),
            });
        }
        Ok(page)
    }

    async fn drop_backup_table(&self, backup: &BackupTable) -> Result<(), BackendError> {
        let (sql, params) = sql_builders::drop_backup_table(backup);
        self.exec(&sql, params).await
    }

    async fn data_items_page(
        &self,
        table: DataTable<'_>,
        after: i64,
        limit: usize,
    ) -> Result<Vec<BackupItemRow>, BackendError> {
        let (sql, params) = sql_builders::data_items_page(table, after, limit);
        let rows = self.query(&sql, params).await?;
        let mut page = Vec::with_capacity(rows.length() as usize);
        for i in 0..rows.length() {
            let row: js_sys::Array = rows.get(i).unchecked_into();
            page.push(BackupItemRow {
                rowid: col_i64(&row, 0),
                pk: col_text(&row, 1).unwrap_or_default(),
                sk: col_text(&row, 2).unwrap_or_default(),
                item_json: col_text(&row, 3).unwrap_or_default(),
                item_size: col_i64(&row, 4),
            });
        }
        Ok(page)
    }

    // The same statements as the native backend, so a file either opens
    // reads alike. The triggers call `dynoxide_journal_ms()`, which the
    // bridge registers on every connection it opens.

    async fn create_journal_triggers(
        &self,
        table: DataTable<'_>,
        table_id: &str,
    ) -> Result<(), BackendError> {
        let (sql, params) = sql_builders::create_journal_triggers(table, table_id);
        self.exec(&sql, params).await
    }

    async fn stop_journal(
        &self,
        table: Option<DataTable<'_>>,
        table_id: &str,
    ) -> Result<(), BackendError> {
        let (sql, params) = sql_builders::stop_journal(table, table_id);
        self.exec(&sql, params).await
    }

    async fn journal_triggers_on(&self, table: DataTable<'_>) -> Result<u32, BackendError> {
        let (sql, params) = sql_builders::journal_triggers_on(table);
        let rows = self.query(&sql, params).await?;
        if rows.length() == 0 {
            return Ok(0);
        }
        let row: js_sys::Array = rows.get(0).unchecked_into();
        Ok(col_i64(&row, 0) as u32)
    }

    async fn drop_every_journal_trigger(&self) -> Result<usize, BackendError> {
        let rows = self
            .query(sql_builders::JOURNAL_TRIGGER_NAMES, Vec::new())
            .await?;
        let mut names = Vec::with_capacity(rows.length() as usize);
        for i in 0..rows.length() {
            let row: js_sys::Array = rows.get(i).unchecked_into();
            names.extend(col_text(&row, 0));
        }
        for name in &names {
            let (sql, params) = sql_builders::drop_trigger(name);
            self.exec(&sql, params).await?;
        }
        Ok(names.len())
    }

    async fn journal_cut(&self, table_id: &str, at_ms: i64) -> Result<i64, BackendError> {
        let (sql, params) = sql_builders::journal_cut(table_id, at_ms);
        let rows = self.query(&sql, params).await?;
        if rows.length() == 0 {
            return Ok(0);
        }
        let row: js_sys::Array = rows.get(0).unchecked_into();
        Ok(col_i64(&row, 0))
    }

    async fn trim_journal(&self, table_id: &str, cut: i64) -> Result<Option<i64>, BackendError> {
        let (sql, params) = sql_builders::journal_latest_up_to(table_id, cut);
        let rows = self.query(&sql, params).await?;
        let latest = if rows.length() == 0 {
            None
        } else {
            let row: js_sys::Array = rows.get(0).unchecked_into();
            let value = row.get(0);
            (!value.is_null() && !value.is_undefined()).then(|| col_i64(&row, 0))
        };
        let (sql, params) = sql_builders::trim_journal(table_id, cut);
        self.exec(&sql, params).await?;
        Ok(latest)
    }

    async fn journal_rows_page(
        &self,
        table_id: &str,
        after: i64,
        limit: usize,
    ) -> Result<Vec<JournalChange>, BackendError> {
        let (sql, params) = sql_builders::journal_rows_page(table_id, after, limit);
        let rows = self.query(&sql, params).await?;
        let mut page = Vec::with_capacity(rows.length() as usize);
        for i in 0..rows.length() {
            let row: js_sys::Array = rows.get(i).unchecked_into();
            page.push(JournalChange {
                seq: col_i64(&row, 0),
                pk: col_text(&row, 1).unwrap_or_default(),
                sk: col_text(&row, 2).unwrap_or_default(),
                previous: col_text(&row, 3),
                previous_size: col_i64(&row, 4),
            });
        }
        Ok(page)
    }

    async fn drop_data_table(&self, table: DataTable<'_>) -> Result<(), BackendError> {
        let (sql, params) = sql_builders::drop_data_table(table);
        self.exec(&sql, params).await
    }

    async fn create_gsi_table(&self, index: &IndexTable<'_>) -> Result<(), BackendError> {
        let (sql, params) = sql_builders::create_gsi_table(index);
        self.exec(&sql, params).await
    }

    async fn drop_gsi_table(&self, index: &IndexTable<'_>) -> Result<(), BackendError> {
        let (sql, params) = sql_builders::drop_gsi_table(index);
        self.exec(&sql, params).await
    }

    async fn create_lsi_table(&self, index: &IndexTable<'_>) -> Result<(), BackendError> {
        let (sql, params) = sql_builders::create_lsi_table(index);
        self.exec(&sql, params).await
    }

    async fn drop_lsi_table(&self, index: &IndexTable<'_>) -> Result<(), BackendError> {
        let (sql, params) = sql_builders::drop_lsi_table(index);
        self.exec(&sql, params).await
    }

    async fn create_vector_table(&self, index: &IndexTable<'_>) -> Result<(), BackendError> {
        let (sql, params) = sql_builders::create_vector_table(index);
        self.exec(&sql, params).await
    }

    async fn drop_vector_table(&self, index: &IndexTable<'_>) -> Result<(), BackendError> {
        let (sql, params) = sql_builders::drop_vector_table(index);
        self.exec(&sql, params).await
    }

    async fn insert_vector_items(
        &self,
        index: &IndexTable<'_>,
        rows: &[VectorItemRow],
    ) -> Result<(), BackendError> {
        // Mirrors insert_gsi_items: build the SQL once, assemble every row's
        // parameters, and make a single bridge crossing. Atomicity comes from
        // the caller's open transaction.
        if rows.is_empty() {
            return Ok(());
        }
        let sql = sql_builders::vector_insert_sql(index);
        let param_rows = rows
            .iter()
            .map(|row| {
                sql_builders::vector_insert_params(
                    &row.table_pk,
                    &row.table_sk,
                    &row.hash_value,
                    &row.vector_json,
                    &row.filter_json,
                    &row.item_json,
                    row.entry_bytes,
                )
            })
            .collect();
        self.exec_batch(&sql, param_rows).await
    }

    async fn delete_vector_item(
        &self,
        index: &IndexTable<'_>,
        table_pk: &str,
        table_sk: &str,
    ) -> Result<(), BackendError> {
        let (sql, params) = sql_builders::delete_vector_item(index, table_pk, table_sk);
        self.exec(&sql, params).await
    }

    async fn query_vector_candidates(
        &self,
        index: &IndexTable<'_>,
        hash_value: Option<&str>,
    ) -> Result<Vec<VectorCandidateRow>, BackendError> {
        let (sql, p) = sql_builders::query_vector_candidates(index, hash_value);
        let rows = self.query(&sql, p).await?;
        let mut out = Vec::with_capacity(rows.length() as usize);
        for i in 0..rows.length() {
            let row: js_sys::Array = rows.get(i).unchecked_into();
            out.push(VectorCandidateRow {
                table_pk: col_text(&row, 0).unwrap_or_default(),
                table_sk: col_text(&row, 1).unwrap_or_default(),
                vector_json: col_text(&row, 2).unwrap_or_default(),
                filter_json: col_text(&row, 3).unwrap_or_default(),
                entry_bytes: col_i64(&row, 4),
            });
        }
        Ok(out)
    }

    async fn vector_items_for_keys(
        &self,
        index: &IndexTable<'_>,
        keys: &[(String, String)],
    ) -> Result<Vec<(String, String, String)>, BackendError> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let (sql, p) = sql_builders::vector_items_for_keys(index, keys);
        let rows = self.query(&sql, p).await?;
        let mut out = Vec::with_capacity(rows.length() as usize);
        for i in 0..rows.length() {
            let row: js_sys::Array = rows.get(i).unchecked_into();
            out.push((
                col_text(&row, 0).unwrap_or_default(),
                col_text(&row, 1).unwrap_or_default(),
                col_text(&row, 2).unwrap_or_default(),
            ));
        }
        Ok(out)
    }

    // --- GSI items -------------------------------------------------------

    async fn insert_gsi_item(
        &self,
        index: &IndexTable<'_>,
        gsi_pk: &str,
        gsi_sk: &str,
        tie_hash: &str,
        table_pk: &str,
        table_sk: &str,
        item_json: &str,
        partition_hash: &str,
    ) -> Result<(), BackendError> {
        let sql = sql_builders::gsi_insert_sql(index);
        let params = sql_builders::gsi_insert_params(
            gsi_pk,
            gsi_sk,
            tie_hash,
            table_pk,
            table_sk,
            item_json,
            partition_hash,
        );
        self.exec(&sql, params).await
    }

    async fn insert_gsi_items(
        &self,
        index: &IndexTable<'_>,
        rows: &[GsiItemRow],
    ) -> Result<(), BackendError> {
        // Empty backfill window: cross zero times, exactly as the per-row loop
        // did, so a sparse window with no keyed rows stays a strict improvement.
        if rows.is_empty() {
            return Ok(());
        }
        // Build the SQL once and assemble every row's parameters, then make a
        // single bridge crossing instead of one per row. Atomicity is unchanged:
        // the caller's open transaction (UpdateTable's backfill runs inside one)
        // still commits or rolls back the whole batch.
        let sql = sql_builders::gsi_insert_sql(index);
        let param_rows = rows
            .iter()
            .map(|row| {
                sql_builders::gsi_insert_params(
                    &row.gsi_pk,
                    &row.gsi_sk,
                    &row.tie_hash,
                    &row.table_pk,
                    &row.table_sk,
                    &row.item_json,
                    &row.partition_hash,
                )
            })
            .collect();
        self.exec_batch(&sql, param_rows).await
    }

    async fn delete_gsi_item(
        &self,
        index: &IndexTable<'_>,
        table_pk: &str,
        table_sk: &str,
    ) -> Result<(), BackendError> {
        let (sql, params) = sql_builders::delete_gsi_item(index, table_pk, table_sk);
        self.exec(&sql, params).await
    }

    async fn query_gsi_items(
        &self,
        index: &IndexTable<'_>,
        gsi_pk: &str,
        params: &QueryParams<'_>,
    ) -> Result<Vec<(String, String, String)>, BackendError> {
        sql_builders::check_index_cursor(
            params.exclusive_start_tie_hash,
            params.exclusive_start_base_pk,
            params.exclusive_start_base_sk,
        )
        .map_err(BackendError::Other)?;
        let (sql, p) = sql_builders::query_gsi_items(index, gsi_pk, params);
        let rows = self.query(&sql, p).await?;
        Ok(rows_to_triples(&rows))
    }

    async fn scan_gsi_items(
        &self,
        index: &IndexTable<'_>,
        params: &ScanParams<'_>,
    ) -> Result<Vec<(String, String, String)>, BackendError> {
        sql_builders::check_scan_cursor(params, ScanOrder::Key, true)
            .map_err(BackendError::Other)?;
        let (sql, p) = sql_builders::scan_gsi_items(index, params);
        let rows = self.query(&sql, p).await?;
        Ok(rows_to_triples(&rows))
    }

    async fn scan_gsi_items_by_digest(
        &self,
        index: &IndexTable<'_>,
        params: &ScanParams<'_>,
    ) -> Result<Vec<ScannedRow>, BackendError> {
        sql_builders::check_scan_cursor(params, ScanOrder::Digest, true)
            .map_err(BackendError::Other)?;
        let (sql, p) = sql_builders::scan_gsi_items_in(index, params, ScanOrder::Digest);
        let rows = self.query(&sql, p).await?;
        Ok(rows_to_scanned(&rows))
    }

    // --- LSI items -------------------------------------------------------

    async fn insert_lsi_item(
        &self,
        index: &IndexTable<'_>,
        pk: &str,
        sk: &str,
        tie_hash: &str,
        base_pk: &str,
        base_sk: &str,
        item_json: &str,
        partition_hash: &str,
    ) -> Result<(), BackendError> {
        let sql = sql_builders::lsi_insert_sql(index);
        let params = sql_builders::lsi_insert_params(
            pk,
            sk,
            tie_hash,
            base_pk,
            base_sk,
            item_json,
            partition_hash,
        );
        self.exec(&sql, params).await
    }

    async fn delete_lsi_item(
        &self,
        index: &IndexTable<'_>,
        base_pk: &str,
        base_sk: &str,
    ) -> Result<(), BackendError> {
        let (sql, params) = sql_builders::delete_lsi_item(index, base_pk, base_sk);
        self.exec(&sql, params).await
    }

    async fn query_lsi_items(
        &self,
        index: &IndexTable<'_>,
        pk: &str,
        params: &QueryParams<'_>,
    ) -> Result<Vec<(String, String, String)>, BackendError> {
        sql_builders::check_index_cursor(
            params.exclusive_start_tie_hash,
            params.exclusive_start_base_pk,
            params.exclusive_start_base_sk,
        )
        .map_err(BackendError::Other)?;
        let (sql, p) = sql_builders::query_lsi_items(index, pk, params);
        let rows = self.query(&sql, p).await?;
        Ok(rows_to_triples(&rows))
    }

    async fn scan_lsi_items(
        &self,
        index: &IndexTable<'_>,
        params: &ScanParams<'_>,
    ) -> Result<Vec<(String, String, String)>, BackendError> {
        sql_builders::check_scan_cursor(params, ScanOrder::Key, true)
            .map_err(BackendError::Other)?;
        let (sql, p) = sql_builders::scan_lsi_items(index, params);
        let rows = self.query(&sql, p).await?;
        Ok(rows_to_triples(&rows))
    }

    async fn scan_lsi_items_by_digest(
        &self,
        index: &IndexTable<'_>,
        params: &ScanParams<'_>,
    ) -> Result<Vec<ScannedRow>, BackendError> {
        sql_builders::check_scan_cursor(params, ScanOrder::Digest, true)
            .map_err(BackendError::Other)?;
        let (sql, p) = sql_builders::scan_lsi_items_in(index, params, ScanOrder::Digest);
        let rows = self.query(&sql, p).await?;
        Ok(rows_to_scanned(&rows))
    }

    // --- Index write fan-out --------------------------------------------

    /// Collapse the per-index fan-out into a single bridge crossing. The default
    /// impl would replay each op through the per-item methods, one crossing
    /// each; here the whole `(sql, params)` list crosses once as an ordered
    /// `exec_script`. An empty list crosses zero times, exactly as the per-op
    /// loop's empty iteration did, so a table with no indexes pays nothing.
    async fn apply_index_writes(&self, ops: &[IndexWriteOp]) -> Result<(), BackendError> {
        if ops.is_empty() {
            return Ok(());
        }
        self.exec_script(params_scripts_to_js(ops)).await
    }

    // --- Transactions ----------------------------------------------------

    // The journal's time is fixed for a transaction only once it has begun,
    // and freed before it ends, in the order the native backend keeps.
    async fn begin_transaction(&self) -> Result<(), BackendError> {
        self.exec(sql_builders::BEGIN, Vec::new()).await?;
        self.transaction_open.set(true);
        self.journal_time.begin();
        Ok(())
    }

    async fn commit(&self) -> Result<(), BackendError> {
        self.journal_time.end();
        self.transaction_open.set(false);
        self.exec(sql_builders::COMMIT, Vec::new()).await
    }

    async fn rollback(&self) -> Result<(), BackendError> {
        self.journal_time.end();
        self.transaction_open.set(false);
        self.exec(sql_builders::ROLLBACK, Vec::new()).await
    }

    // --- Schema version --------------------------------------------------

    async fn recorded_schema_version(&self) -> Result<Option<u32>, BackendError> {
        let rows = bridge_query(
            &self.handle,
            sql_builders::GET_SCHEMA_VERSION,
            js_sys::Array::new(),
        )
        .await
        .map_err(js_err)?;
        let value = js_sys::Array::from(&rows)
            .iter()
            .next()
            .and_then(|row| col_text(&js_sys::Array::from(&row), 0));
        super::schema::parse_recorded(value.as_deref()).map_err(BackendError::Other)
    }

    async fn record_schema_version(&self, version: u32) -> Result<(), BackendError> {
        let (sql, params) = sql_builders::set_schema_version(version);
        self.exec(&sql, params).await
    }

    // Bulk-loading PRAGMAs do not apply to the OPFS SAHPool VFS; treat the
    // toggles as no-ops so callers that bracket writes still work.
    async fn enable_bulk_loading(&self) -> Result<(), BackendError> {
        Ok(())
    }

    async fn disable_bulk_loading(&self) -> Result<(), BackendError> {
        Ok(())
    }

    // --- Item CRUD -------------------------------------------------------

    async fn put_item(
        &self,
        table: DataTable<'_>,
        pk: &str,
        sk: &str,
        item_json: &str,
        item_size: usize,
    ) -> Result<Option<String>, BackendError> {
        self.put(table, pk, sk, item_json, item_size).await
    }

    // One bridge crossing for the page of rows, inside the caller's
    // transaction, as a restore writes them.
    async fn put_base_items(
        &self,
        table: DataTable<'_>,
        rows: &[BaseItemRow],
    ) -> Result<(), BackendError> {
        let params = rows
            .iter()
            .map(sql_builders::put_base_item_params)
            .collect();
        self.exec_batch(&sql_builders::put_base_item(table), params)
            .await
    }

    async fn get_item(
        &self,
        table: DataTable<'_>,
        pk: &str,
        sk: &str,
    ) -> Result<Option<String>, BackendError> {
        let (sql, params) = sql_builders::get_item(table, pk, sk);
        let rows = self.query(&sql, params).await?;
        if rows.length() == 0 {
            return Ok(None);
        }
        let row: js_sys::Array = rows.get(0).unchecked_into();
        Ok(col_text(&row, 0))
    }

    async fn get_partition_size(
        &self,
        table: DataTable<'_>,
        pk: &str,
    ) -> Result<i64, BackendError> {
        let (sql, params) = sql_builders::get_partition_size(table, pk);
        let rows = self.query(&sql, params).await?;
        if rows.length() == 0 {
            return Ok(0);
        }
        let row: js_sys::Array = rows.get(0).unchecked_into();
        Ok(col_i64(&row, 0))
    }

    async fn get_lsi_partition_size(
        &self,
        index: &IndexTable<'_>,
        pk: &str,
    ) -> Result<i64, BackendError> {
        let (sql, params) = sql_builders::get_lsi_partition_size(index, pk);
        let rows = self.query(&sql, params).await?;
        if rows.length() == 0 {
            return Ok(0);
        }
        let row: js_sys::Array = rows.get(0).unchecked_into();
        Ok(col_i64(&row, 0))
    }

    async fn delete_item(
        &self,
        table: DataTable<'_>,
        pk: &str,
        sk: &str,
    ) -> Result<Option<String>, BackendError> {
        let old_item = self.get_item(table, pk, sk).await?;
        let (sql, params) = sql_builders::delete_item(table, pk, sk);
        self.exec(&sql, params).await?;
        Ok(old_item)
    }

    async fn query_items(
        &self,
        table: DataTable<'_>,
        pk: &str,
        params: &QueryParams<'_>,
    ) -> Result<Vec<(String, String, String)>, BackendError> {
        let (sql, p) = sql_builders::query_items(table, pk, params);
        let rows = self.query(&sql, p).await?;
        Ok(rows_to_triples(&rows))
    }

    async fn scan_items(
        &self,
        table: DataTable<'_>,
        params: &ScanParams<'_>,
    ) -> Result<Vec<(String, String, String)>, BackendError> {
        let (sql, p) = sql_builders::scan_items(table, params);
        let rows = self.query(&sql, p).await?;
        Ok(rows_to_triples(&rows))
    }

    async fn scan_items_by_digest(
        &self,
        table: DataTable<'_>,
        params: &ScanParams<'_>,
    ) -> Result<Vec<ScannedRow>, BackendError> {
        let (sql, p) = sql_builders::scan_items_in(table, params, ScanOrder::Digest);
        let rows = self.query(&sql, p).await?;
        Ok(rows_to_scanned(&rows))
    }

    async fn count_index_rows(&self, index: &IndexTable<'_>) -> Result<i64, BackendError> {
        let (sql, params) = sql_builders::count_index_rows(index);
        let rows = self.query(&sql, params).await?;
        if rows.length() == 0 {
            return Ok(0);
        }
        let row: js_sys::Array = rows.get(0).unchecked_into();
        Ok(col_i64(&row, 0))
    }

    async fn count_items(&self, table: DataTable<'_>) -> Result<i64, BackendError> {
        let (sql, params) = sql_builders::count_items(table);
        let rows = self.query(&sql, params).await?;
        if rows.length() == 0 {
            return Ok(0);
        }
        let row: js_sys::Array = rows.get(0).unchecked_into();
        Ok(col_i64(&row, 0))
    }

    async fn item_count_and_size(&self, table: DataTable<'_>) -> Result<(i64, i64), BackendError> {
        let (sql, params) = sql_builders::item_count_and_size(table);
        self.count_and_size(&sql, params).await
    }

    async fn gsi_item_count_and_size(
        &self,
        table: DataTable<'_>,
        index: &IndexTable<'_>,
        whole_items: bool,
    ) -> Result<(i64, i64), BackendError> {
        if whole_items {
            let (sql, params) = sql_builders::gsi_count_and_size_from_base(table, index);
            self.count_and_size(&sql, params).await
        } else {
            let (sql, params) = sql_builders::gsi_entries_item_json(index);
            self.count_and_size_entries(&sql, params).await
        }
    }

    async fn lsi_item_count_and_size(
        &self,
        table: DataTable<'_>,
        index: &IndexTable<'_>,
        whole_items: bool,
    ) -> Result<(i64, i64), BackendError> {
        if whole_items {
            let (sql, params) = sql_builders::lsi_count_and_size_from_base(table, index);
            self.count_and_size(&sql, params).await
        } else {
            let (sql, params) = sql_builders::lsi_entries_item_json(index);
            self.count_and_size_entries(&sql, params).await
        }
    }

    async fn vector_item_count_and_size(
        &self,
        index: &IndexTable<'_>,
    ) -> Result<(i64, i64), BackendError> {
        let (sql, params) = sql_builders::vector_count_and_size(index);
        self.count_and_size(&sql, params).await
    }

    async fn set_item_sizes(
        &self,
        table: DataTable<'_>,
        sizes: &[(String, String, usize)],
    ) -> Result<(), BackendError> {
        for (pk, sk, size) in sizes {
            let (sql, params) = sql_builders::set_item_size(table, pk, sk, *size);
            self.exec(&sql, params).await?;
        }
        Ok(())
    }

    async fn create_scan_order_index(&self, table: DataTable<'_>) -> Result<(), BackendError> {
        let [_, scan_order] = sql_builders::data_table_ddl(table);
        self.exec(&scan_order, Vec::new()).await
    }

    async fn rewrite_key_digests(
        &self,
        table: DataTable<'_>,
        digests: &[(i64, String)],
        after: Option<i64>,
        limit: usize,
    ) -> Result<Vec<(i64, String, String)>, BackendError> {
        if !digests.is_empty() {
            // One crossing for the page, as the hash prefix fill makes.
            let rows = digests
                .iter()
                .map(|(rowid, digest)| {
                    vec![SqlParam::text(digest.as_str()), SqlParam::Integer(*rowid)]
                })
                .collect();
            self.exec_batch(&sql_builders::set_key_digest(table), rows)
                .await?;
        }
        if limit == 0 {
            return Ok(Vec::new());
        }
        let sql = sql_builders::keys_without_full_digest(table, after.is_some(), limit);
        let params = after
            .map(|rowid| vec![SqlParam::Integer(rowid)])
            .unwrap_or_default();
        let rows = self.query(&sql, params).await?;
        let mut keys = Vec::with_capacity(rows.length() as usize);
        for i in 0..rows.length() {
            let row: js_sys::Array = rows.get(i).unchecked_into();
            keys.push((
                col_i64(&row, 0),
                col_text(&row, 1).unwrap_or_default(),
                col_text(&row, 2).unwrap_or_default(),
            ));
        }
        Ok(keys)
    }

    async fn fill_hash_prefixes(
        &self,
        table: DataTable<'_>,
        fill: &[(String, String, String)],
        after: Option<i64>,
        limit: usize,
    ) -> Result<Vec<(i64, String, String)>, BackendError> {
        if !fill.is_empty() {
            let rows = fill
                .iter()
                .map(|(pk, sk, prefix)| {
                    vec![
                        SqlParam::text(prefix.as_str()),
                        SqlParam::text(pk.as_str()),
                        SqlParam::text(sk.as_str()),
                    ]
                })
                .collect();
            self.exec_batch(&sql_builders::fill_hash_prefix(table), rows)
                .await?;
        }
        if limit == 0 {
            return Ok(Vec::new());
        }
        let sql = sql_builders::keys_without_hash_prefix(table, after.is_some(), limit);
        let params = after
            .map(|rowid| vec![SqlParam::Integer(rowid)])
            .unwrap_or_default();
        let rows = self.query(&sql, params).await?;
        let mut keys = Vec::with_capacity(rows.length() as usize);
        for i in 0..rows.length() {
            let row: js_sys::Array = rows.get(i).unchecked_into();
            keys.push((
                col_i64(&row, 0),
                col_text(&row, 1).unwrap_or_default(),
                col_text(&row, 2).unwrap_or_default(),
            ));
        }
        Ok(keys)
    }

    async fn begin_index_rekey(
        &self,
        index: &IndexTable<'_>,
        kind: IndexKind,
    ) -> Result<(), BackendError> {
        for sql in sql_builders::set_index_table_aside(index) {
            self.exec(&sql, Vec::new()).await?;
        }
        let [table, _] = sql_builders::index_table_ddl(index, kind);
        self.exec(&table, Vec::new()).await?;
        for sql in sql_builders::MAKE_TIE_DIGESTS {
            self.exec(sql, Vec::new()).await?;
        }
        Ok(())
    }

    async fn rekey_index_rows(
        &self,
        index: &IndexTable<'_>,
        kind: IndexKind,
        digests: &[(i64, String, String)],
        after: Option<i64>,
        limit: usize,
    ) -> Result<Vec<crate::storage_backend::IndexRowKeys>, BackendError> {
        if !digests.is_empty() {
            // One crossing for the page, as the hash prefix fill makes.
            let rows = digests
                .iter()
                .map(|(rowid, tie_hash, partition_hash)| {
                    vec![
                        SqlParam::Integer(*rowid),
                        SqlParam::text(tie_hash.as_str()),
                        SqlParam::text(partition_hash.as_str()),
                    ]
                })
                .collect();
            self.exec_batch(sql_builders::STORE_TIE_DIGEST, rows)
                .await?;
        }
        if limit == 0 {
            return Ok(Vec::new());
        }
        let sql = sql_builders::index_rows_set_aside(index, kind, after.is_some(), limit);
        let params = after
            .map(|rowid| vec![SqlParam::Integer(rowid)])
            .unwrap_or_default();
        let rows = self.query(&sql, params).await?;
        let mut keys = Vec::with_capacity(rows.length() as usize);
        for i in 0..rows.length() {
            let row: js_sys::Array = rows.get(i).unchecked_into();
            keys.push((
                col_i64(&row, 0),
                col_text(&row, 1).unwrap_or_default(),
                col_text(&row, 2).unwrap_or_default(),
                col_text(&row, 3).unwrap_or_default(),
            ));
        }
        Ok(keys)
    }

    async fn finish_index_rekey(
        &self,
        index: &IndexTable<'_>,
        kind: IndexKind,
    ) -> Result<(), BackendError> {
        self.exec(
            &sql_builders::copy_index_rows_with_tie_hash(index, kind),
            Vec::new(),
        )
        .await?;
        let [_, base_key_index] = sql_builders::index_table_ddl(index, kind);
        self.exec(&base_key_index, Vec::new()).await?;
        self.exec(sql_builders::DROP_TIE_DIGESTS, Vec::new())
            .await?;
        self.exec(&sql_builders::drop_index_table_set_aside(index), Vec::new())
            .await
    }

    async fn page_cache_size(&self) -> Result<i64, BackendError> {
        let rows = self.query(sql_builders::CACHE_SIZE, Vec::new()).await?;
        if rows.length() == 0 {
            return Err(BackendError::Other(
                "PRAGMA cache_size returned no row".to_string(),
            ));
        }
        let row: js_sys::Array = rows.get(0).unchecked_into();
        Ok(col_i64(&row, 0))
    }

    async fn set_page_cache_size(&self, size: i64) -> Result<(), BackendError> {
        self.exec(&sql_builders::set_cache_size(size), Vec::new())
            .await
    }

    // This backend never switches a database to WAL mode, so there is no log
    // to cut back.
    async fn truncate_log(&self) -> Result<(), BackendError> {
        Ok(())
    }

    // --- Introspection ---------------------------------------------------

    async fn db_size_bytes(&self) -> Result<u64, BackendError> {
        Err(unsupported("db_size_bytes"))
    }

    async fn table_count(&self) -> Result<usize, BackendError> {
        Err(unsupported("table_count"))
    }

    async fn table_stats(&self) -> Result<Vec<TableStats>, BackendError> {
        Err(unsupported("table_stats"))
    }

    async fn database_info(&self) -> Result<DatabaseInfo, BackendError> {
        Err(unsupported("database_info"))
    }

    async fn vacuum(&self) -> Result<(), BackendError> {
        Err(unsupported("vacuum"))
    }

    // --- Streams -----------------------------------------------------------
    //
    // The same SQL as the native backend, read from the file every time: this
    // backend keeps no metadata cache, and the Worker holds the OPFS file
    // alone while it is open.

    async fn enable_stream(
        &self,
        table_name: &str,
        view_type: &str,
        label: &str,
    ) -> Result<(), BackendError> {
        let own = self.begin_stream_change().await?;
        let result = self.enable_stream_steps(table_name, view_type, label).await;
        self.end_stream_change(own, result).await
    }

    async fn disable_stream(&self, table_name: &str) -> Result<(), BackendError> {
        let own = self.begin_stream_change().await?;
        let result = async {
            let (sql, params) = sql_builders::close_open_stream(table_name);
            self.exec(&sql, params).await?;
            let (sql, params) = sql_builders::disable_table_stream(table_name);
            self.exec(&sql, params).await
        }
        .await;
        self.end_stream_change(own, result).await
    }

    async fn close_stream(&self, table_name: &str) -> Result<(), BackendError> {
        let own = self.begin_stream_change().await?;
        let (sql, params) = sql_builders::close_open_stream(table_name);
        let result = self.exec(&sql, params).await;
        self.end_stream_change(own, result).await
    }

    async fn insert_stream_record(
        &self,
        table_name: &str,
        event_name: &str,
        keys_json: &str,
        new_image: Option<&str>,
        old_image: Option<&str>,
        sequence_number: &str,
        shard_id: &str,
        created_at: i64,
    ) -> Result<(), BackendError> {
        self.insert_stream_record_row(
            table_name,
            event_name,
            keys_json,
            new_image,
            old_image,
            sequence_number,
            shard_id,
            created_at,
            None,
            None,
        )
        .await
    }

    async fn insert_stream_record_with_identity(
        &self,
        table_name: &str,
        event_name: &str,
        keys_json: &str,
        new_image: Option<&str>,
        old_image: Option<&str>,
        sequence_number: &str,
        shard_id: &str,
        created_at: i64,
        user_identity: Option<&str>,
    ) -> Result<(), BackendError> {
        self.insert_stream_record_row(
            table_name,
            event_name,
            keys_json,
            new_image,
            old_image,
            sequence_number,
            shard_id,
            created_at,
            None,
            user_identity,
        )
        .await
    }

    async fn insert_stream_record_at_ms(
        &self,
        table_name: &str,
        event_name: &str,
        keys_json: &str,
        new_image: Option<&str>,
        old_image: Option<&str>,
        sequence_number: &str,
        shard_id: &str,
        created_at_ms: i64,
        user_identity: Option<&str>,
    ) -> Result<(), BackendError> {
        self.insert_stream_record_row(
            table_name,
            event_name,
            keys_json,
            new_image,
            old_image,
            sequence_number,
            shard_id,
            created_at_ms.div_euclid(1000),
            Some(created_at_ms),
            user_identity,
        )
        .await
    }

    async fn next_stream_sequence_number(&self, table_name: &str) -> Result<i64, BackendError> {
        let (sql, params) = sql_builders::next_stream_sequence_number(table_name);
        let rows = self.query(&sql, params).await?;
        let next = if rows.length() == 0 {
            1
        } else {
            col_i64(&rows.get(0).unchecked_into(), 0)
        };
        Ok(next.max(crate::streams::sequence_number_floor(self.clock())))
    }

    // A table without a stream needs no query. `meta` was read in the same
    // dispatch, which holds the backend lock throughout, and the Worker holds
    // the OPFS file alone, so nothing can have turned a stream on since. A
    // table with one reads the stream history inside the write's transaction,
    // which is what the native backend falls back to when its cache may be
    // stale.
    async fn stream_for_write(
        &self,
        meta: &TableMetadata,
    ) -> Result<Option<(String, i64)>, BackendError> {
        if !meta.stream_enabled {
            return Ok(None);
        }
        let rows = self
            .query(
                sql_builders::STREAM_FOR_WRITE,
                vec![SqlParam::text(&meta.table_name)],
            )
            .await?;
        if rows.length() == 0 {
            return Ok(None);
        }
        let row: js_sys::Array = rows.get(0).unchecked_into();
        let floor = crate::streams::sequence_number_floor(self.clock());
        Ok(Some((
            col_text(&row, 0).unwrap_or_default(),
            col_i64(&row, 1).max(floor),
        )))
    }

    async fn get_stream_records(
        &self,
        table_name: &str,
        shard_id: &str,
        after_sequence: i64,
        limit: usize,
    ) -> Result<Vec<StreamRecord>, BackendError> {
        Ok(self
            .get_stream_records_between(table_name, shard_id, after_sequence, None, limit)
            .await?
            .into_iter()
            .map(|(record, _)| record)
            .collect())
    }

    async fn get_stream_records_with_event_ids(
        &self,
        table_name: &str,
        shard_id: &str,
        after_sequence: i64,
        limit: usize,
    ) -> Result<Vec<(StreamRecord, Option<String>)>, BackendError> {
        self.get_stream_records_between(table_name, shard_id, after_sequence, None, limit)
            .await
    }

    async fn list_stream_enabled_tables(&self) -> Result<Vec<TableMetadata>, BackendError> {
        self.read_metadata_rows(&sql_builders::stream_enabled_tables(
            self.physical_name_columns.get(),
        ))
        .await
    }

    async fn table_streams(&self, table_name: &str) -> Result<Vec<TableStream>, BackendError> {
        let (sql, params) = sql_builders::table_streams(table_name);
        self.read_streams(&sql, params).await
    }

    async fn all_streams(&self) -> Result<Vec<TableStream>, BackendError> {
        self.read_streams(&sql_builders::all_streams(), Vec::new())
            .await
    }

    async fn get_stream_records_between(
        &self,
        table_name: &str,
        shard_id: &str,
        after_sequence: i64,
        up_to: Option<i64>,
        limit: usize,
    ) -> Result<Vec<(StreamRecord, Option<String>)>, BackendError> {
        let (sql, params) =
            sql_builders::stream_records(table_name, shard_id, after_sequence, up_to, limit);
        let rows = self.query(&sql, params).await?;
        let mut records = Vec::with_capacity(rows.length() as usize);
        for i in 0..rows.length() {
            let row: js_sys::Array = rows.get(i).unchecked_into();
            records.push((
                StreamRecord {
                    event_name: col_text(&row, 0).unwrap_or_default(),
                    keys_json: col_text(&row, 1).unwrap_or_default(),
                    new_image: col_text(&row, 2),
                    old_image: col_text(&row, 3),
                    sequence_number: col_text(&row, 4).unwrap_or_default(),
                    created_at: col_i64(&row, 5),
                    user_identity: col_text(&row, 6),
                },
                col_text(&row, 7),
            ));
        }
        Ok(records)
    }

    async fn set_stream_tags(
        &self,
        table_name: &str,
        label: &str,
        new_tags: &[Tag],
    ) -> Result<bool, BackendError> {
        self.change_stream_tags(table_name, label, |existing| {
            crate::storage::merge_tags(existing, new_tags).map_err(shared_err)
        })
        .await
    }

    async fn remove_stream_tags(
        &self,
        table_name: &str,
        label: &str,
        keys: &[String],
    ) -> Result<bool, BackendError> {
        self.change_stream_tags(table_name, label, |mut existing| {
            existing.retain(|tag| !keys.contains(&tag.key));
            Ok(existing)
        })
        .await
    }

    // The step to schema version 14 runs on a browser file as on a native one,
    // so the stream history is created and filled here too, by the same SQL.

    async fn streams_to_record(&self) -> Result<usize, BackendError> {
        let rows = self
            .query(sql_builders::TABLES_WITH_A_STREAM, Vec::new())
            .await?;
        if rows.length() == 0 {
            return Ok(0);
        }
        let row: js_sys::Array = rows.get(0).unchecked_into();
        Ok(usize::try_from(col_i64(&row, 0)).unwrap_or(0))
    }

    async fn recreate_restore_journal(&self) -> Result<(), BackendError> {
        self.exec(sql_builders::RECREATE_RESTORE_JOURNAL, Vec::new())
            .await
    }

    // The step to schema version 18 runs on a browser file as on a native
    // one, by the same SQL, so a file either build opens is laid out alike.
    async fn index_stream_records(&self) -> Result<(), BackendError> {
        let rows = self
            .query(sql_builders::STREAM_RECORDS_HAVE_CREATED_AT_MS, Vec::new())
            .await?;
        let has_column = rows.length() > 0 && {
            let row: js_sys::Array = rows.get(0).unchecked_into();
            col_i64(&row, 0) != 0
        };
        if !has_column {
            self.exec(sql_builders::ADD_STREAM_RECORD_CREATED_AT_MS, Vec::new())
                .await?;
        }
        self.exec(sql_builders::CREATE_STREAM_RECORDS_INDEX, Vec::new())
            .await
    }

    async fn record_stream_history(&self) -> Result<usize, BackendError> {
        self.exec(sql_builders::RECREATE_STREAM_HISTORY, Vec::new())
            .await?;
        let before = self.streams_to_record().await?;
        self.exec(sql_builders::BACKFILL_STREAM_HISTORY, Vec::new())
            .await?;
        Ok(before)
    }

    // As on native, a failed read is answered as a shard with no records.
    async fn get_shard_sequence_range(
        &self,
        table_name: &str,
        shard_id: &str,
    ) -> Result<(Option<String>, Option<String>), BackendError> {
        let (sql, params) = sql_builders::shard_sequence_range(table_name, shard_id);
        let Ok(rows) = self.query(sql, params).await else {
            return Ok((None, None));
        };
        if rows.length() == 0 {
            return Ok((None, None));
        }
        let row: js_sys::Array = rows.get(0).unchecked_into();
        Ok((
            col_opt_i64(&row, 0).map(|n| n.to_string()),
            col_opt_i64(&row, 1).map(|n| n.to_string()),
        ))
    }

    async fn stream_position_at(
        &self,
        table_name: &str,
        shard_id: &str,
        after: i64,
        up_to: Option<i64>,
        at_ms: i64,
        with_ms_column: bool,
    ) -> Result<(Option<i64>, Option<i64>), BackendError> {
        let (sql, params) = sql_builders::stream_position_at(
            table_name,
            shard_id,
            after,
            up_to,
            at_ms,
            with_ms_column,
        );
        let rows = self.query(&sql, params).await?;
        if rows.length() == 0 {
            return Ok((None, None));
        }
        let row: js_sys::Array = rows.get(0).unchecked_into();
        Ok((col_opt_i64(&row, 0), col_opt_i64(&row, 1)))
    }

    // --- TTL ---------------------------------------------------------------
    //
    // The configuration only. Nothing in the Worker sweeps expired items, as
    // nothing does on the native HTTP server: they stay until a sweep runs.

    async fn update_ttl_config(
        &self,
        table_name: &str,
        attribute_name: Option<&str>,
        enabled: bool,
    ) -> Result<(), BackendError> {
        let (sql, params) = sql_builders::update_ttl_config(table_name, attribute_name, enabled);
        self.exec(sql, params).await
    }

    async fn list_ttl_enabled_tables(&self) -> Result<Vec<TableMetadata>, BackendError> {
        self.read_metadata_rows(&sql_builders::ttl_enabled_tables(
            self.physical_name_columns.get(),
        ))
        .await
    }

    // --- Cache tracking (not provided) ----------------------------------

    async fn touch_cached_at(
        &self,
        _table: DataTable<'_>,
        _pk: &str,
        _sk: &str,
        _timestamp: f64,
    ) -> Result<(), BackendError> {
        Err(unsupported("touch_cached_at"))
    }

    async fn get_lru_items(
        &self,
        _table: DataTable<'_>,
        _limit: usize,
    ) -> Result<Vec<(String, String, i64)>, BackendError> {
        Err(unsupported("get_lru_items"))
    }
}
