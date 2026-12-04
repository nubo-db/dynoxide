//! Storage backend abstraction.
//!
//! Defines the [`StorageBackend`] trait that decouples Dynoxide's data layer
//! from a specific SQLite binding. The native [`rusqlite`]-backed
//! [`Storage`](crate::storage::Storage) implements the trait, and the
//! `wasm-sqlite` build adds `wasm_backend::WasmBridgeBackend`, which runs the
//! same SQL against a JS SQLite database over a wasm-bindgen bridge. Both
//! backends issue identical SQL because they share the builders in
//! [`sql_builders`].
//!
//! The native build consumes the trait monomorphically through `Storage`; the
//! wasm build consumes it through `WasmBridgeBackend`. The escape hatches
//! `Storage::conn()` and `Storage::conn_mut()` are not exposed by the trait
//! and remain native-only.
//!
//! # No `Send + Sync` super-trait
//!
//! [`Storage`](crate::storage::Storage) carries a `RefCell<HashMap<...>>` for
//! its metadata cache, so `Storage: !Sync`. A `Send + Sync` super-trait would
//! refuse the impl on `Storage`. With no dynamic dispatch site in scope,
//! auto-trait propagation across `.await` is decided per-callsite anyway, so
//! adding `Send` to the super-trait would not earn any compile-time
//! guarantee on the futures returned by trait methods.

pub mod clock;
pub mod error;
pub(crate) mod journal_time;
pub mod names;
// Internal: the shared SQL contract between the rusqlite and wasm backends.
// `pub` only because both backend modules consume it across the cfg split; it
// is not a stable API, hence `#[doc(hidden)]`.
#[doc(hidden)]
pub mod sql_builders;

/// One row a scan in digest order reads: its key, its sort key, its item JSON
/// and the digest of its partition key, which the row stores.
pub type ScannedRow = (String, String, String, String);

/// The `(key, sort key, item_json)` of scanned rows, their digests left out.
pub(crate) fn without_digests(rows: Vec<ScannedRow>) -> Vec<(String, String, String)> {
    rows.into_iter()
        .map(|(pk, sk, item_json, _)| (pk, sk, item_json))
        .collect()
}
// Schema versions and the migrations a recorded version calls for on open.
pub(crate) mod schema;
// The native rusqlite-backed `Storage` exists whenever either SQLite backend
// feature is on (the crate refuses to build with neither), and the handlers
// now consume `StorageBackend` through it, so the impl must track the same
// condition rather than `native-sqlite` alone.
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
pub mod rusqlite_impl;
#[cfg(feature = "wasm-sqlite")]
pub mod wasm_backend;
// Compile-only proof that the trait is satisfiable by a fresh impl. In-crate
// rather than under `tests/`, because a sealed trait cannot be implemented
// from outside.
#[cfg(test)]
mod trait_compile;

use crate::storage::{
    CreateTableMetadata, DatabaseInfo, QueryParams, ScanParams, StreamRecord, TableMetadata,
    TableStats, TableStream,
};
use crate::types::Tag;

pub use clock::{Clock, ManualClock, SystemClock};
pub use error::BackendError;
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
pub use error::from_rusqlite;
pub use names::{BackupTable, DataTable, IndexKind, IndexTable};
#[doc(hidden)]
pub use sql_builders::SqlParam;
#[cfg(feature = "wasm-sqlite")]
pub use wasm_backend::WasmBridgeBackend;

/// One row of a table's restore journal, as
/// [`StorageBackend::journal_rows_page`] reads it: a change to a key, with
/// the item as it was before the change.
#[derive(Debug, Clone, PartialEq)]
pub struct JournalChange {
    /// The row's sequence number, which orders the table's changes.
    pub seq: i64,
    /// Partition key string, as the table stores it.
    pub pk: String,
    /// Sort key string, as the table stores it.
    pub sk: String,
    /// The item as stored before the change, `None` when it wasn't there.
    pub previous: Option<String>,
    /// The stored size of `previous`.
    pub previous_size: i64,
}

/// One item kept in an on-demand backup, as
/// [`StorageBackend::backup_items_page`] reads it.
#[derive(Debug, Clone)]
pub struct BackupItemRow {
    /// The row's place in the backup, to read the next page after.
    pub rowid: i64,
    /// Partition key string, as the source table stored it.
    pub pk: String,
    /// Sort key string, as the source table stored it.
    pub sk: String,
    /// The item as the source table stored it.
    pub item_json: String,
    /// The item's size in bytes, as the source table stored it.
    pub item_size: i64,
}

/// One base-table row for a bulk insert via [`StorageBackend::put_base_items`].
///
/// Unlike [`StorageBackend::put_item`], which preserves any existing
/// `cached_at` value, the bulk path writes `cached_at` verbatim: the import
/// flow sets the timestamp explicitly (or clears it) for every row it loads,
/// and a restore from a backup or a point in time clears it. The digest of the row's partition key is worked out
/// from `pk`, as `put_item` works it out.
#[derive(Debug, Clone)]
pub struct BaseItemRow {
    /// Partition key string.
    pub pk: String,
    /// Sort key string (empty for tables without a sort key).
    pub sk: String,
    /// Serialised item JSON.
    pub item_json: String,
    /// Item size in bytes.
    pub item_size: usize,
    /// Cache timestamp written verbatim; `None` clears the column.
    pub cached_at: Option<f64>,
}

/// The `(rowid, base table pk, base table sk, index pk)` of a row of an index
/// table an earlier build made, as
/// [`StorageBackend::rekey_index_rows`] reads them.
#[doc(hidden)]
pub type IndexRowKeys = (i64, String, String, String);

/// One GSI-table row for a bulk insert via [`StorageBackend::insert_gsi_items`].
///
/// The fields mirror the argument order of the single-row
/// [`StorageBackend::insert_gsi_item`].
#[derive(Debug, Clone)]
pub struct GsiItemRow {
    /// GSI partition key string.
    pub gsi_pk: String,
    /// GSI sort key string (empty when the index has no sort key).
    pub gsi_sk: String,
    /// The digest that orders this row among rows sharing its index key, from
    /// `IndexDef::tie_hash`.
    pub tie_hash: String,
    /// Base-table partition key string.
    pub table_pk: String,
    /// Base-table sort key string.
    pub table_sk: String,
    /// Projected item JSON.
    pub item_json: String,
    /// The digest of the GSI partition key, which a Scan of the index orders
    /// and places the row by, from `IndexDef::partition_hash`.
    pub partition_hash: String,
}

/// The DynamoDB size of one stored index entry, read from its projected JSON.
/// Both backends size a non-ALL index this way, so they agree on it.
pub(crate) fn projected_entry_size(item_json: &str) -> Result<i64, BackendError> {
    let item: crate::types::Item = serde_json::from_str(item_json)
        .map_err(|e| BackendError::Other(format!("unreadable index entry: {e}")))?;
    Ok(crate::types::item_size(&item) as i64)
}

/// One vector shadow-table row for a bulk insert via
/// [`StorageBackend::insert_vector_items`].
///
/// The fields mirror the shadow table's column order.
#[derive(Debug, Clone)]
pub struct VectorItemRow {
    /// Base-table partition key string.
    pub table_pk: String,
    /// Base-table sort key string.
    pub table_sk: String,
    /// SearchSchema HASH attribute key string (empty when the schema declares
    /// no HASH element).
    pub hash_value: String,
    /// The f32-truncated vector as a JSON array.
    pub vector_json: String,
    /// INLINE_FILTER attribute values as a JSON object.
    pub filter_json: String,
    /// Projected item JSON.
    pub item_json: String,
    /// The entry's billable size in bytes, by the captured write formula.
    /// Stored so the index's IndexSizeBytes is a sum over one column instead
    /// of a rebuild of every entry. A search does not read it: its capacity
    /// is costed from the results it returns.
    pub entry_bytes: i64,
}

/// One candidate row loaded from a vector shadow table for scoring by
/// SearchVectors, via [`StorageBackend::query_vector_candidates`].
///
/// Carries no `hash_value`: scoping by HASH value happens in the query
/// itself, so every returned row already matches the scope.
#[derive(Debug, Clone)]
pub struct VectorCandidateRow {
    /// Base-table partition key string.
    pub table_pk: String,
    /// Base-table sort key string.
    pub table_sk: String,
    /// The stored f32-truncated vector as a JSON array.
    pub vector_json: String,
    /// INLINE_FILTER attribute values as a wire-shaped JSON object.
    pub filter_json: String,
    /// The entry's billable size as stored. A search does not read it: its
    /// capacity is costed from the results it returns (see
    /// [`VectorItemRow::entry_bytes`]). The projected item is deliberately
    /// absent: a search scores from the vector and the filter, and only the
    /// rows it returns need the item, so carrying it here made a scan of a
    /// large index materialise every entry to throw almost all of them away.
    pub entry_bytes: i64,
}

/// One index-table write operation, backend-neutral.
///
/// The per-write and per-delete GSI/LSI fan-out builds an ordered list of these
/// and hands it to [`StorageBackend::apply_index_writes`] in a single call. The
/// default impl replays each op through the matching per-item method, identical
/// to the per-op loop it replaces; the wasm backend overrides it to collapse the
/// list into one bridge crossing. Each variant's fields mirror the argument
/// order of the per-item method it stands in for.
#[derive(Debug, Clone)]
pub enum IndexWriteOp {
    /// Remove this base key's entry from a GSI table.
    DeleteGsi {
        index: IndexTable<'static>,
        table_pk: String,
        table_sk: String,
    },
    /// Insert (or replace) this item's projected entry into a GSI table.
    InsertGsi {
        index: IndexTable<'static>,
        gsi_pk: String,
        gsi_sk: String,
        /// The digest that orders this entry among those sharing its index
        /// key, from `IndexDef::tie_hash`.
        tie_hash: String,
        table_pk: String,
        table_sk: String,
        item_json: String,
        /// The digest of the entry's index partition key, from
        /// `IndexDef::partition_hash`.
        partition_hash: String,
    },
    /// Remove this base key's entry from an LSI table.
    DeleteLsi {
        index: IndexTable<'static>,
        base_pk: String,
        base_sk: String,
    },
    /// Insert (or replace) this item's projected entry into an LSI table.
    InsertLsi {
        index: IndexTable<'static>,
        pk: String,
        sk: String,
        /// The digest that orders this entry among those sharing its index
        /// key, from `IndexDef::tie_hash`.
        tie_hash: String,
        base_pk: String,
        base_sk: String,
        item_json: String,
        /// The digest of the entry's partition key, the table's, from
        /// `IndexDef::partition_hash`.
        partition_hash: String,
    },
    /// Remove this base key's row from a vector index shadow table.
    DeleteVector {
        index: IndexTable<'static>,
        table_pk: String,
        table_sk: String,
    },
    /// Insert (or replace) this item's derived row into a vector index shadow
    /// table. Carries the whole [`VectorItemRow`] rather than flattened fields
    /// because the row struct already mirrors the shadow table's column order.
    /// Boxed so the six-string row does not widen the whole enum: every op in
    /// a fan-out pays for the largest variant, and the size should stay
    /// pinned by `InsertGsi` (see the size test below).
    InsertVector {
        index: IndexTable<'static>,
        row: Box<VectorItemRow>,
    },
}

/// Restricts [`StorageBackend`] to this crate's own backends.
///
/// The trait's method set tracks engine features rather than a stable
/// interface: vector index support added seven methods to it in a single
/// release. Sealing keeps that growth out of the versioning contract, because
/// a trait nothing downstream can implement cannot be broken by a new method.
/// The trait stays nameable, so [`Database`](crate::Database) and the wasm
/// dispatch bounds are unaffected.
///
/// Unsealing later is a minor, if third-party backends ever earn their place.
/// Sealing after 1.0.0 would not be, which is why it happens before.
mod private {
    pub trait Sealed {}

    #[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
    impl Sealed for crate::storage::Storage {}

    #[cfg(feature = "wasm-sqlite")]
    impl Sealed for super::wasm_backend::WasmBridgeBackend {}
}

/// Backend-neutral storage interface.
///
/// Sealed: implemented by this crate's own backends only. It is public because
/// [`Database`](crate::Database) is generic over it and the wasm dispatch
/// functions take it as a bound, so it can be named and used as a bound from
/// anywhere. Its method set tracks engine features rather than a stable
/// interface, so closing it to outside impls keeps adding one out of the
/// versioning contract. The [versioning policy] carries the reasoning.
///
/// [versioning policy]: https://github.com/nubo-db/dynoxide/blob/main/docs/versioning.md
///
/// Method signatures mirror [`Storage`](crate::storage::Storage)'s public
/// surface, with three mechanical transformations:
///
/// 1. `Result<T, DynoxideError>` becomes `Result<T, BackendError>`.
/// 2. `fn` becomes `async fn`.
/// 3. Filesystem-typed and rusqlite-typed methods are excluded; they remain
///    on the native [`Storage`](crate::storage::Storage) only.
///
/// Methods marked `#[doc(hidden)]` serve this crate's own action handlers,
/// have no public `Storage` counterpart and are not part of the stable API.
///
/// The trait is not consumed dynamically today. The native
/// [`Storage`](crate::storage::Storage) and the wasm
/// `WasmBridgeBackend` each implement it
/// monomorphically.
///
/// The `#[allow(async_fn_in_trait)]` reflects the monomorphic-only consumption
/// model. The lint can be revisited if and when `dyn StorageBackend` becomes
/// a real callsite.
#[allow(async_fn_in_trait)]
pub trait StorageBackend: private::Sealed {
    // -----------------------------------------------------------------------
    // Capabilities
    // -----------------------------------------------------------------------

    /// Wall-clock access for the stream and TTL paths.
    ///
    /// Sync because reading the clock is not I/O. The native backend returns
    /// its injected [`Clock`]; the wasm SQLite backend supplies its own.
    fn clock(&self) -> &dyn Clock;

    /// Whether this backend can record and serve DynamoDB Streams.
    ///
    /// A backend that answers `false` still gets its stream methods called
    /// nowhere on the happy path: the actions consult this before mutating, so
    /// a request that needs streams is refused before anything is created,
    /// rather than half-applied and then failed. Defaults to `true`; the wasm
    /// backend answers `false` until a delivery mechanism exists.
    fn supports_streams(&self) -> bool {
        true
    }

    /// Whether this backend stores resource tags. Same contract as
    /// [`supports_streams`](Self::supports_streams): consulted before a
    /// mutation that would need `set_tags`, so a tagged `CreateTable` on a
    /// backend without tags is refused whole rather than creating the table
    /// and then failing.
    fn supports_tags(&self) -> bool {
        true
    }

    // -----------------------------------------------------------------------
    // Table metadata
    // -----------------------------------------------------------------------

    async fn insert_table_metadata(&self, m: &CreateTableMetadata<'_>) -> Result<(), BackendError>;

    async fn get_table_metadata(
        &self,
        table_name: &str,
    ) -> Result<Option<TableMetadata>, BackendError>;

    /// [`get_table_metadata`](Self::get_table_metadata), read from `_tables`
    /// rather than from any cache, for a write that changes the row or drops
    /// the tables it names. Another process sharing the file can have changed
    /// the row since this one cached it.
    async fn fresh_table_metadata(
        &self,
        table_name: &str,
    ) -> Result<Option<TableMetadata>, BackendError> {
        self.get_table_metadata(table_name).await
    }

    async fn delete_table_metadata(&self, table_name: &str) -> Result<bool, BackendError>;

    async fn update_table_metadata(
        &self,
        table_name: &str,
        attribute_definitions: &str,
        gsi_definitions: Option<&str>,
    ) -> Result<(), BackendError>;

    /// Update a table's vector index definitions. The write the
    /// add/delete-vector path of `UpdateTable` issues; `None` clears the
    /// column when no vector indexes remain.
    async fn update_vector_index_definitions(
        &self,
        table_name: &str,
        vector_index_definitions: Option<&str>,
    ) -> Result<(), BackendError>;

    async fn update_provisioned_throughput(
        &self,
        table_name: &str,
        provisioned_throughput: &str,
    ) -> Result<(), BackendError>;

    async fn clear_provisioned_throughput(&self, table_name: &str) -> Result<(), BackendError>;

    async fn update_billing_mode(
        &self,
        table_name: &str,
        billing_mode: &str,
    ) -> Result<(), BackendError>;

    async fn update_table_class(
        &self,
        table_name: &str,
        table_class: &str,
    ) -> Result<(), BackendError>;

    /// The record stored under `key` in `_config`, or `None` when there is
    /// none. Records are JSON the actions own (a table's setting changes,
    /// contributor insights status, resource policy and restore summary, and
    /// the backup catalogue), stored opaquely beside the schema version
    /// rather than in the table's metadata row, so a database written before
    /// a record existed needs nothing added to it. Keys come from
    /// [`sql_builders::record_key`].
    async fn get_record(&self, key: &str) -> Result<Option<String>, BackendError>;

    /// Store a record under `key`, replacing any there. `None` removes it.
    async fn set_record(&self, key: &str, value: Option<&str>) -> Result<(), BackendError>;

    /// Remove the records under each of `keys`, in one statement.
    async fn delete_records(&self, keys: &[String]) -> Result<(), BackendError>;

    /// Every record of `kind`, as `(key, value)` in key order.
    async fn list_records(&self, kind: &str) -> Result<Vec<(String, String)>, BackendError>;

    /// Store the serialised on-demand throughput ceilings. Implementations
    /// must store the payload opaquely: the `clear_on_demand_throughput`
    /// default passes a JSON `null` through this method, which every reader
    /// treats as absent, so parsing or rejecting the payload here would break
    /// that default.
    async fn update_on_demand_throughput(
        &self,
        table_name: &str,
        on_demand_throughput: &str,
    ) -> Result<(), BackendError>;

    /// Remove any stored on-demand throughput ceilings. The default stores a
    /// JSON `null`, which every reader treats as absent. Both backends
    /// override it to clear the column instead.
    async fn clear_on_demand_throughput(&self, table_name: &str) -> Result<(), BackendError> {
        self.update_on_demand_throughput(table_name, "null").await
    }

    async fn get_tags(&self, table_name: &str) -> Result<Vec<Tag>, BackendError>;

    async fn set_tags(&self, table_name: &str, new_tags: &[Tag]) -> Result<(), BackendError>;

    async fn update_deletion_protection(
        &self,
        table_name: &str,
        enabled: bool,
    ) -> Result<(), BackendError>;

    async fn remove_tags(&self, table_name: &str, keys: &[String]) -> Result<(), BackendError>;

    async fn list_table_names(&self) -> Result<Vec<String>, BackendError>;

    async fn table_exists(&self, table_name: &str) -> Result<bool, BackendError>;

    /// Whether SQLite holds a table under exactly this name, compared with
    /// case: a listed table's data table, or one of its index tables
    /// (`<table>::gsi::<index>` and the like). A file an earlier release
    /// damaged can list a table that lacks either.
    async fn data_table_exists(&self, table: DataTable<'_>) -> Result<bool, BackendError>;

    /// The name of every table SQLite holds, as stored, its own included.
    #[doc(hidden)]
    async fn sqlite_table_names(&self) -> Result<Vec<String>, BackendError>;

    /// Add the `physical_name` and `index_tables` columns to `_tables`, leaving
    /// one that is already there alone. Runs inside the caller's transaction;
    /// metadata reads go on selecting NULL for both until
    /// [`reload_metadata_columns`](Self::reload_metadata_columns).
    #[doc(hidden)]
    async fn add_physical_name_columns(&self) -> Result<(), BackendError>;

    /// Record the SQLite tables `table_name`'s data and indexes are stored in:
    /// `physical_name` for its data table (NULL for its own name), and
    /// `index_tables` as a JSON object from `{kind}:{index}` to an index
    /// table's name (NULL for none). Needs the columns
    /// [`add_physical_name_columns`](Self::add_physical_name_columns) adds.
    #[doc(hidden)]
    async fn set_physical_names(
        &self,
        table_name: &str,
        physical_name: Option<&str>,
        index_tables: Option<&str>,
    ) -> Result<(), BackendError>;

    /// Record `index_tables` for `table_name`, only while its row still has
    /// the id `table_id`. Returns whether a row was changed.
    #[doc(hidden)]
    async fn set_index_tables(
        &self,
        table_name: &str,
        table_id: Option<&str>,
        index_tables: Option<&str>,
    ) -> Result<bool, BackendError>;

    /// Ask again whether `_tables` has the physical name columns, so metadata
    /// reads select them once the step adding them has committed, and forget
    /// any metadata read before. Each backend asks once at open; this is for
    /// after the step.
    #[doc(hidden)]
    async fn reload_metadata_columns(&self) -> Result<(), BackendError>;

    /// Whether the index table `index` has a column named `column`. False
    /// for a table that isn't there. An open asks this to tell an index table
    /// an earlier build made from one this build made.
    #[doc(hidden)]
    async fn table_has_column(
        &self,
        index: &IndexTable<'_>,
        column: &str,
    ) -> Result<bool, BackendError>;

    // -----------------------------------------------------------------------
    // Dynamic data tables (DDL)
    // -----------------------------------------------------------------------

    async fn create_data_table(&self, table: DataTable<'_>) -> Result<(), BackendError>;

    /// Copy every item of `from` into the new backup table `backup`, and
    /// return how many items it holds and their total size.
    async fn copy_into_backup(
        &self,
        backup: &BackupTable,
        from: DataTable<'_>,
    ) -> Result<(i64, i64), BackendError>;

    /// Up to `limit` of a backup's items after row `after`, in row order.
    async fn backup_items_page(
        &self,
        backup: &BackupTable,
        after: i64,
        limit: usize,
    ) -> Result<Vec<BackupItemRow>, BackendError>;

    /// Drop a backup's table.
    async fn drop_backup_table(&self, backup: &BackupTable) -> Result<(), BackendError>;

    /// Up to `limit` of a data table's items after row `after`, in row order.
    async fn data_items_page(
        &self,
        table: DataTable<'_>,
        after: i64,
        limit: usize,
    ) -> Result<Vec<BackupItemRow>, BackendError>;

    // -----------------------------------------------------------------------
    // The restore journal (see `sql_builders::create_journal_triggers`)
    // -----------------------------------------------------------------------

    /// Create `table`'s journal triggers afresh, journalling its writes as
    /// those of the table with the id `table_id`.
    async fn create_journal_triggers(
        &self,
        table: DataTable<'_>,
        table_id: &str,
    ) -> Result<(), BackendError>;

    /// Remove every journal row for `table_id`, and drop `table`'s triggers
    /// when it is given.
    async fn stop_journal(
        &self,
        table: Option<DataTable<'_>>,
        table_id: &str,
    ) -> Result<(), BackendError>;

    /// How many of its two journal triggers `table` has.
    async fn journal_triggers_on(&self, table: DataTable<'_>) -> Result<u32, BackendError>;

    /// Drop every journal trigger the database holds, whichever table it is
    /// on and whatever it is named after, and return how many there were.
    async fn drop_every_journal_trigger(&self) -> Result<usize, BackendError>;

    /// The highest sequence number of `table_id`'s rows stamped at or before
    /// `at_ms`, `0` when there is none.
    async fn journal_cut(&self, table_id: &str, at_ms: i64) -> Result<i64, BackendError>;

    /// Remove `table_id`'s rows up to and including `cut`, and return the
    /// latest time stamped on them, `None` when there were none.
    async fn trim_journal(&self, table_id: &str, cut: i64) -> Result<Option<i64>, BackendError>;

    /// Up to `limit` of `table_id`'s journal rows after sequence number
    /// `after`, in sequence order.
    async fn journal_rows_page(
        &self,
        table_id: &str,
        after: i64,
        limit: usize,
    ) -> Result<Vec<JournalChange>, BackendError>;

    async fn drop_data_table(&self, table: DataTable<'_>) -> Result<(), BackendError>;

    async fn create_gsi_table(&self, index: &IndexTable<'_>) -> Result<(), BackendError>;

    async fn drop_gsi_table(&self, index: &IndexTable<'_>) -> Result<(), BackendError>;

    async fn create_lsi_table(&self, index: &IndexTable<'_>) -> Result<(), BackendError>;

    async fn drop_lsi_table(&self, index: &IndexTable<'_>) -> Result<(), BackendError>;

    /// Create the physical shadow table for a vector index.
    async fn create_vector_table(&self, index: &IndexTable<'_>) -> Result<(), BackendError>;

    /// Drop the physical shadow table for a vector index, if it exists.
    async fn drop_vector_table(&self, index: &IndexTable<'_>) -> Result<(), BackendError>;

    /// Bulk-insert many rows into one vector shadow table.
    ///
    /// Batch-shaped so a backend can amortise per-row round-trips, mirroring
    /// [`insert_gsi_items`](Self::insert_gsi_items). Used by the vector index
    /// backfill path, and by the default
    /// [`apply_index_writes`](Self::apply_index_writes) with a one-row slice
    /// for live-write maintenance.
    async fn insert_vector_items(
        &self,
        index: &IndexTable<'_>,
        rows: &[VectorItemRow],
    ) -> Result<(), BackendError>;

    /// Delete a vector shadow-table row by base-table primary key. Used by the
    /// live-write maintenance fan-out, mirroring
    /// [`delete_gsi_item`](Self::delete_gsi_item).
    async fn delete_vector_item(
        &self,
        index: &IndexTable<'_>,
        table_pk: &str,
        table_sk: &str,
    ) -> Result<(), BackendError>;

    /// Load the rows SearchVectors scores, optionally scoped to one
    /// SearchSchema HASH value (key-string encoded, matching the write
    /// path's `hash_value` column). Rows come back ordered by base-table
    /// primary key so equal scores tie-break deterministically.
    async fn query_vector_candidates(
        &self,
        index: &IndexTable<'_>,
        hash_value: Option<&str>,
    ) -> Result<Vec<VectorCandidateRow>, BackendError>;

    /// Load the projected entries for the base-table keys a search returns.
    ///
    /// Paired with [`query_vector_candidates`](Self::query_vector_candidates),
    /// which leaves the projected item behind so a scan of a large index does
    /// not materialise every entry only to score it and drop it. `keys` are the
    /// post-`TopK` survivors, so this reads at most `TopK` rows. Returns
    /// `(table_pk, table_sk, item_json)` per row found; a key with no row is
    /// omitted rather than erroring.
    async fn vector_items_for_keys(
        &self,
        index: &IndexTable<'_>,
        keys: &[(String, String)],
    ) -> Result<Vec<(String, String, String)>, BackendError>;

    // -----------------------------------------------------------------------
    // GSI item operations
    // -----------------------------------------------------------------------

    #[allow(clippy::too_many_arguments)]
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
    ) -> Result<(), BackendError>;

    /// Bulk-insert many rows into one GSI table.
    ///
    /// Batch-shaped so a backend can amortise per-row round-trips (the native
    /// backend reuses a single cached prepared statement). Used by the GSI
    /// backfill path; the per-row [`insert_gsi_item`](Self::insert_gsi_item)
    /// covers single writes during normal fan-out.
    async fn insert_gsi_items(
        &self,
        index: &IndexTable<'_>,
        rows: &[GsiItemRow],
    ) -> Result<(), BackendError>;

    async fn delete_gsi_item(
        &self,
        index: &IndexTable<'_>,
        table_pk: &str,
        table_sk: &str,
    ) -> Result<(), BackendError>;

    async fn query_gsi_items(
        &self,
        index: &IndexTable<'_>,
        gsi_pk: &str,
        params: &QueryParams<'_>,
    ) -> Result<Vec<(String, String, String)>, BackendError>;

    async fn scan_gsi_items(
        &self,
        index: &IndexTable<'_>,
        params: &ScanParams<'_>,
    ) -> Result<Vec<(String, String, String)>, BackendError>;

    /// Scan a GSI in the order a DynamoDB Scan reads it: by the digest of
    /// each entry's partition key, then its index key, tie digest and base
    /// key. Each row carries that digest, so a Scan places it in its
    /// partition without hashing its key again. A cursor needs every part of
    /// that order (see `ScanParams::exclusive_start_digest`).
    #[doc(hidden)]
    async fn scan_gsi_items_by_digest(
        &self,
        index: &IndexTable<'_>,
        params: &ScanParams<'_>,
    ) -> Result<Vec<ScannedRow>, BackendError>;

    // -----------------------------------------------------------------------
    // LSI item operations
    // -----------------------------------------------------------------------

    #[allow(clippy::too_many_arguments)]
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
    ) -> Result<(), BackendError>;

    async fn delete_lsi_item(
        &self,
        index: &IndexTable<'_>,
        base_pk: &str,
        base_sk: &str,
    ) -> Result<(), BackendError>;

    async fn query_lsi_items(
        &self,
        index: &IndexTable<'_>,
        pk: &str,
        params: &QueryParams<'_>,
    ) -> Result<Vec<(String, String, String)>, BackendError>;

    async fn scan_lsi_items(
        &self,
        index: &IndexTable<'_>,
        params: &ScanParams<'_>,
    ) -> Result<Vec<(String, String, String)>, BackendError>;

    /// Scan an LSI in the order a DynamoDB Scan reads it, as
    /// [`scan_gsi_items_by_digest`](Self::scan_gsi_items_by_digest) scans a
    /// GSI. An LSI entry's partition key is its table's.
    #[doc(hidden)]
    async fn scan_lsi_items_by_digest(
        &self,
        index: &IndexTable<'_>,
        params: &ScanParams<'_>,
    ) -> Result<Vec<ScannedRow>, BackendError>;

    // -----------------------------------------------------------------------
    // Index write fan-out
    // -----------------------------------------------------------------------

    /// Apply an ordered batch of GSI/LSI write operations.
    ///
    /// The GSI/LSI maintenance helpers build the list and call this once per
    /// fan-out instead of invoking the per-item methods one at a time. The
    /// default impl replays each op through the matching per-item method in
    /// order, so a backend that does not override it behaves exactly as the
    /// per-op loop did. The wasm backend overrides this to issue the whole list
    /// in a single bridge crossing.
    ///
    /// Owns no transaction: the caller's open transaction supplies atomicity, so
    /// a mid-batch failure is rolled back by that caller. An empty list does no
    /// work.
    async fn apply_index_writes(&self, ops: &[IndexWriteOp]) -> Result<(), BackendError> {
        for op in ops {
            match op {
                IndexWriteOp::DeleteGsi {
                    index,
                    table_pk,
                    table_sk,
                } => {
                    self.delete_gsi_item(index, table_pk, table_sk).await?;
                }
                IndexWriteOp::InsertGsi {
                    index,
                    gsi_pk,
                    gsi_sk,
                    tie_hash,
                    table_pk,
                    table_sk,
                    item_json,
                    partition_hash,
                } => {
                    self.insert_gsi_item(
                        index,
                        gsi_pk,
                        gsi_sk,
                        tie_hash,
                        table_pk,
                        table_sk,
                        item_json,
                        partition_hash,
                    )
                    .await?;
                }
                IndexWriteOp::DeleteLsi {
                    index,
                    base_pk,
                    base_sk,
                } => {
                    self.delete_lsi_item(index, base_pk, base_sk).await?;
                }
                IndexWriteOp::InsertLsi {
                    index,
                    pk,
                    sk,
                    tie_hash,
                    base_pk,
                    base_sk,
                    item_json,
                    partition_hash,
                } => {
                    self.insert_lsi_item(
                        index,
                        pk,
                        sk,
                        tie_hash,
                        base_pk,
                        base_sk,
                        item_json,
                        partition_hash,
                    )
                    .await?;
                }
                IndexWriteOp::DeleteVector {
                    index,
                    table_pk,
                    table_sk,
                } => {
                    self.delete_vector_item(index, table_pk, table_sk).await?;
                }
                IndexWriteOp::InsertVector { index, row } => {
                    // The batch-shaped insert with a one-row slice: no separate
                    // per-item method exists because the row struct already
                    // carries the full column set.
                    self.insert_vector_items(index, std::slice::from_ref(row.as_ref()))
                        .await?;
                }
            }
        }
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Transactions
    // -----------------------------------------------------------------------

    async fn begin_transaction(&self) -> Result<(), BackendError>;
    async fn commit(&self) -> Result<(), BackendError>;
    async fn rollback(&self) -> Result<(), BackendError>;

    // -----------------------------------------------------------------------
    // Schema version
    // -----------------------------------------------------------------------

    /// The schema version the database records, or `None` when it records
    /// none. A value that isn't a whole number, or is too large to be a
    /// version, is an error.
    async fn recorded_schema_version(&self) -> Result<Option<u32>, BackendError>;

    /// Record `version` as the database's schema version, replacing any
    /// recorded one.
    async fn record_schema_version(&self, version: u32) -> Result<(), BackendError>;

    // -----------------------------------------------------------------------
    // Bulk-loading PRAGMAs
    // -----------------------------------------------------------------------

    async fn enable_bulk_loading(&self) -> Result<(), BackendError>;
    async fn disable_bulk_loading(&self) -> Result<(), BackendError>;

    // -----------------------------------------------------------------------
    // Item CRUD
    // -----------------------------------------------------------------------

    /// Insert or replace an item, returning the item it replaced. The row
    /// stores the digest of its partition key that a Scan orders it by,
    /// worked out from `pk`.
    async fn put_item(
        &self,
        table: DataTable<'_>,
        pk: &str,
        sk: &str,
        item_json: &str,
        item_size: usize,
    ) -> Result<Option<String>, BackendError>;

    /// Bulk-insert many base-table rows in one call (`INSERT OR REPLACE`).
    ///
    /// Batch-shaped so a backend can amortise per-row round-trips (the native
    /// backend reuses a single cached prepared statement). Used by the import
    /// path and by restores from a backup or a point in time. Writes `cached_at` verbatim from each [`BaseItemRow`]; see the
    /// note there for how this differs from
    /// [`put_item`](Self::put_item).
    async fn put_base_items(
        &self,
        table: DataTable<'_>,
        rows: &[BaseItemRow],
    ) -> Result<(), BackendError>;

    async fn get_item(
        &self,
        table: DataTable<'_>,
        pk: &str,
        sk: &str,
    ) -> Result<Option<String>, BackendError>;

    async fn get_partition_size(&self, table: DataTable<'_>, pk: &str)
    -> Result<i64, BackendError>;

    async fn get_lsi_partition_size(
        &self,
        index: &IndexTable<'_>,
        pk: &str,
    ) -> Result<i64, BackendError>;

    async fn delete_item(
        &self,
        table: DataTable<'_>,
        pk: &str,
        sk: &str,
    ) -> Result<Option<String>, BackendError>;

    async fn query_items(
        &self,
        table: DataTable<'_>,
        pk: &str,
        params: &QueryParams<'_>,
    ) -> Result<Vec<(String, String, String)>, BackendError>;

    async fn scan_items(
        &self,
        table: DataTable<'_>,
        params: &ScanParams<'_>,
    ) -> Result<Vec<(String, String, String)>, BackendError>;

    /// Scan a data table in the order a DynamoDB Scan reads it: by the
    /// digest of each item's partition key, then its key. Each row carries
    /// that digest. The walks Dynoxide makes of its own tables keep to
    /// [`scan_items`](Self::scan_items) and key order.
    #[doc(hidden)]
    async fn scan_items_by_digest(
        &self,
        table: DataTable<'_>,
        params: &ScanParams<'_>,
    ) -> Result<Vec<ScannedRow>, BackendError>;

    async fn count_items(&self, table: DataTable<'_>) -> Result<i64, BackendError>;

    /// The number of rows in an index table.
    #[doc(hidden)]
    async fn count_index_rows(&self, index: &IndexTable<'_>) -> Result<i64, BackendError>;

    /// The number of items in a data table and the sum of their stored
    /// `item_size`, which is the DynamoDB item size each write computed.
    async fn item_count_and_size(&self, table: DataTable<'_>) -> Result<(i64, i64), BackendError>;

    /// The number of entries in a GSI and the total of their projected item
    /// sizes: its `ItemCount` and `IndexSizeBytes`. `whole_items` is true for
    /// an ALL projection, where each entry is the base item and the base
    /// table's stored size is its size; any other projection sizes each
    /// entry's stored JSON.
    async fn gsi_item_count_and_size(
        &self,
        table: DataTable<'_>,
        index: &IndexTable<'_>,
        whole_items: bool,
    ) -> Result<(i64, i64), BackendError>;

    /// [`gsi_item_count_and_size`](Self::gsi_item_count_and_size) for an LSI.
    async fn lsi_item_count_and_size(
        &self,
        table: DataTable<'_>,
        index: &IndexTable<'_>,
        whole_items: bool,
    ) -> Result<(i64, i64), BackendError>;

    /// The number of entries in a vector index and the total of their stored
    /// billable sizes: its `ItemCount` and `IndexSizeBytes`.
    async fn vector_item_count_and_size(
        &self,
        index: &IndexTable<'_>,
    ) -> Result<(i64, i64), BackendError>;

    /// Rewrite the stored `item_size` of the given rows, each a
    /// `(pk, sk, item_size)`, leaving the rows otherwise unchanged.
    async fn set_item_sizes(
        &self,
        table: DataTable<'_>,
        sizes: &[(String, String, usize)],
    ) -> Result<(), BackendError>;

    /// Set the stored `hash_prefix` of the rows in `fill`, each a
    /// `(pk, sk, hash_prefix)`, where it is empty, then return the
    /// `(rowid, pk, sk)` of up to `limit` rows whose `hash_prefix` is empty, in
    /// rowid order, past the rowid `after` when it is given. A row that
    /// already has a prefix, and every other column, is left unchanged.
    /// Nothing is written when `fill` is empty, and nothing is read when
    /// `limit` is 0.
    async fn fill_hash_prefixes(
        &self,
        table: DataTable<'_>,
        fill: &[(String, String, String)],
        after: Option<i64>,
        limit: usize,
    ) -> Result<Vec<(i64, String, String)>, BackendError>;

    /// Make the index a Scan reads a data table by, the order of each item's
    /// key digest and then its key, where it is missing. CreateTable makes it
    /// with the table; the open makes it for a table an earlier build made.
    #[doc(hidden)]
    async fn create_scan_order_index(&self, table: DataTable<'_>) -> Result<(), BackendError>;

    /// Set the stored `hash_prefix` of the rows in `digests`, each a
    /// `(rowid, hash_prefix)`, then return the `(rowid, pk, hash_prefix)` of
    /// up to `limit` rows whose `hash_prefix` is not 32 characters long, in
    /// rowid order, past the rowid `after` when it is given. Every other
    /// column is left unchanged. Nothing is written when `digests` is empty,
    /// and nothing is read when `limit` is 0. Owns no transaction.
    #[doc(hidden)]
    async fn rewrite_key_digests(
        &self,
        table: DataTable<'_>,
        digests: &[(i64, String)],
        after: Option<i64>,
        limit: usize,
    ) -> Result<Vec<(i64, String, String)>, BackendError>;

    /// Start giving an index table an earlier build made its tie digests:
    /// set the table aside under another name, with its base-key index
    /// dropped, make the table again as this build makes one, empty and
    /// without its base-key index yet, and make the temporary table the
    /// digests are kept in. [`rekey_index_rows`](Self::rekey_index_rows) then
    /// stores each row's digest and
    /// [`finish_index_rekey`](Self::finish_index_rekey) copies the rows
    /// across. Owns no transaction: the open supplies one for each index
    /// table, so a failure anywhere leaves the old table as it was.
    #[doc(hidden)]
    async fn begin_index_rekey(
        &self,
        index: &IndexTable<'_>,
        kind: IndexKind,
    ) -> Result<(), BackendError>;

    /// Store the digests in `digests`, each a `(rowid, tie_hash,
    /// partition_hash)` naming a row of the index table set aside, for
    /// [`finish_index_rekey`](Self::finish_index_rekey) to copy the rows
    /// with. Then return the `(rowid, base table pk, base table sk, index pk)`
    /// of up to `limit` rows of the table set aside, in rowid order, past the
    /// rowid `after` when it is given. Nothing is written when `digests` is empty,
    /// and nothing is read when `limit` is 0.
    #[doc(hidden)]
    async fn rekey_index_rows(
        &self,
        index: &IndexTable<'_>,
        kind: IndexKind,
        digests: &[(i64, String, String)],
        after: Option<i64>,
        limit: usize,
    ) -> Result<Vec<IndexRowKeys>, BackendError>;

    /// Copy every row of the index table
    /// [`begin_index_rekey`](Self::begin_index_rekey) set aside into the new
    /// one, each with the digest stored for it and every other column as it
    /// is, in one statement; a row with no digest stored fails the copy. Then
    /// make the new table's base-key index, and drop the digests and the
    /// table set aside.
    #[doc(hidden)]
    async fn finish_index_rekey(
        &self,
        index: &IndexTable<'_>,
        kind: IndexKind,
    ) -> Result<(), BackendError>;

    /// The connection's page cache size, as `PRAGMA cache_size` gives it:
    /// pages when positive, KiB when negative.
    #[doc(hidden)]
    async fn page_cache_size(&self) -> Result<i64, BackendError>;

    /// Set the connection's page cache size, in the form
    /// [`page_cache_size`](Self::page_cache_size) gives it. The open that
    /// copies index tables makes the cache larger for the copy and puts it
    /// back afterwards.
    #[doc(hidden)]
    async fn set_page_cache_size(&self, size: i64) -> Result<(), BackendError>;

    /// Write the write-ahead log into the database file and cut the log back
    /// to nothing, giving its disk space back. Does nothing on a database
    /// with no write-ahead log. Doesn't wait for another connection reading
    /// the log: with one, the log is left as it is.
    #[doc(hidden)]
    async fn truncate_log(&self) -> Result<(), BackendError>;

    // -----------------------------------------------------------------------
    // Introspection
    // -----------------------------------------------------------------------

    async fn db_size_bytes(&self) -> Result<u64, BackendError>;
    async fn table_count(&self) -> Result<usize, BackendError>;
    async fn table_stats(&self) -> Result<Vec<TableStats>, BackendError>;
    async fn database_info(&self) -> Result<DatabaseInfo, BackendError>;
    async fn vacuum(&self) -> Result<(), BackendError>;

    // -----------------------------------------------------------------------
    // Streams
    // -----------------------------------------------------------------------

    /// Enable a new stream on a table, under `label`, or under the label
    /// after it when the table name has had a stream with that one. The new
    /// stream starts empty. A stream the table has enabled is ended first.
    async fn enable_stream(
        &self,
        table_name: &str,
        view_type: &str,
        label: &str,
    ) -> Result<(), BackendError>;

    /// Disable a table's stream: end it at the last record it holds, and
    /// keep it, with its records and tags, as the table's latest stream.
    async fn disable_stream(&self, table_name: &str) -> Result<(), BackendError>;

    /// End the stream a table has enabled, if it has one, without changing
    /// `_tables`. DeleteTable calls this before it removes the table's row,
    /// so the table's streams outlive it.
    async fn close_stream(&self, table_name: &str) -> Result<(), BackendError>;

    /// Insert a stream record written at `created_at`, in whole seconds. The
    /// record holds no write time in milliseconds, so a lookup by time counts
    /// it as written at the last millisecond of its second. Dynoxide's own
    /// writes go through `insert_stream_record_at_ms`.
    #[allow(clippy::too_many_arguments)]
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
    ) -> Result<(), BackendError>;

    /// As `insert_stream_record`, with a user identity (for TTL deletions).
    #[allow(clippy::too_many_arguments)]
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
    ) -> Result<(), BackendError>;

    /// Insert a stream record written at `created_at_ms`, in milliseconds
    /// since the epoch. It holds that time and the whole seconds it falls in,
    /// which GetRecords reports as the record's ApproximateCreationDateTime.
    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)]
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
    ) -> Result<(), BackendError>;

    async fn next_stream_sequence_number(&self, table_name: &str) -> Result<i64, BackendError>;

    /// The stream a write to `meta`'s table records in: its view type and the
    /// sequence number the next record takes, or `None` when the table has
    /// no enabled stream. Called inside the write's transaction. A backend
    /// that keeps streams doesn't go by `meta`'s stream fields, since `meta`
    /// can be a copy from before another process sharing the file changed
    /// the stream: it answers from what the file holds when the write is made.
    #[doc(hidden)]
    async fn stream_for_write(
        &self,
        meta: &TableMetadata,
    ) -> Result<Option<(String, i64)>, BackendError>;

    async fn get_stream_records(
        &self,
        table_name: &str,
        shard_id: &str,
        after_sequence: i64,
        limit: usize,
    ) -> Result<Vec<StreamRecord>, BackendError>;

    /// As `get_stream_records`, with each record's stored event id. The id is
    /// `None` only on a row an older build wrote since this one opened the file.
    #[doc(hidden)]
    async fn get_stream_records_with_event_ids(
        &self,
        table_name: &str,
        shard_id: &str,
        after_sequence: i64,
        limit: usize,
    ) -> Result<Vec<(StreamRecord, Option<String>)>, BackendError>;

    async fn list_stream_enabled_tables(&self) -> Result<Vec<TableMetadata>, BackendError>;

    /// Every stream a table name has had, newest first, a deleted table's
    /// included. None for a name that never had one.
    async fn table_streams(&self, table_name: &str) -> Result<Vec<TableStream>, BackendError>;

    /// Every stream of every table name, by table name and, within one,
    /// newest first.
    async fn all_streams(&self) -> Result<Vec<TableStream>, BackendError>;

    /// As `get_stream_records_with_event_ids`, stopping at `up_to`, the last
    /// sequence number of a stream that has ended, when one is given.
    #[doc(hidden)]
    async fn get_stream_records_between(
        &self,
        table_name: &str,
        shard_id: &str,
        after_sequence: i64,
        up_to: Option<i64>,
        limit: usize,
    ) -> Result<Vec<(StreamRecord, Option<String>)>, BackendError>;

    /// Set (merge) tags on one stream of a table. `false`, with nothing
    /// changed, when the table has no stream with that label.
    async fn set_stream_tags(
        &self,
        table_name: &str,
        label: &str,
        new_tags: &[Tag],
    ) -> Result<bool, BackendError>;

    /// Remove tags by key from one stream of a table. `false`, with nothing
    /// changed, when the table has no stream with that label.
    async fn remove_stream_tags(
        &self,
        table_name: &str,
        label: &str,
        keys: &[String],
    ) -> Result<bool, BackendError>;

    /// How many tables `_tables` gives a stream, enabled or disabled, that
    /// the stream history doesn't record. Only the open of a file below schema
    /// version 14 asks, before the history exists.
    #[doc(hidden)]
    async fn streams_to_record(&self) -> Result<usize, BackendError>;

    /// Create the stream history table afresh and give each table with a
    /// stream a row for it, returning how many rows that added. Only the step
    /// to schema version 14 calls this, inside its write transaction.
    #[doc(hidden)]
    async fn record_stream_history(&self) -> Result<usize, BackendError>;

    /// Create the restore journal afresh. Only the step to schema version 17
    /// calls this, inside its write transaction.
    #[doc(hidden)]
    async fn recreate_restore_journal(&self) -> Result<(), BackendError>;

    /// Give the stream records their `created_at_ms` column, where it is
    /// missing, and their index, where it is missing. Only the step to schema
    /// version 18 calls this, inside its write transaction.
    #[doc(hidden)]
    async fn index_stream_records(&self) -> Result<(), BackendError>;

    // -----------------------------------------------------------------------
    // TTL operations
    // -----------------------------------------------------------------------

    async fn update_ttl_config(
        &self,
        table_name: &str,
        attribute_name: Option<&str>,
        enabled: bool,
    ) -> Result<(), BackendError>;

    async fn list_ttl_enabled_tables(&self) -> Result<Vec<TableMetadata>, BackendError>;

    async fn get_shard_sequence_range(
        &self,
        table_name: &str,
        shard_id: &str,
    ) -> Result<(Option<String>, Option<String>), BackendError>;

    /// Where an AT_TIMESTAMP iterator starts, read in one statement: the
    /// lowest sequence number of the shard after `after` and, when given, up
    /// to and including `up_to`, whose record was written at or after
    /// `at_ms`, and the highest sequence number the shard holds (see
    /// `sql_builders::stream_position_at`). `with_ms_column` is false only for
    /// a file below schema version 18, whose records hold whole seconds only.
    #[doc(hidden)]
    async fn stream_position_at(
        &self,
        table_name: &str,
        shard_id: &str,
        after: i64,
        up_to: Option<i64>,
        at_ms: i64,
        with_ms_column: bool,
    ) -> Result<(Option<i64>, Option<i64>), BackendError>;

    // -----------------------------------------------------------------------
    // Cache tracking
    // -----------------------------------------------------------------------

    async fn touch_cached_at(
        &self,
        table: DataTable<'_>,
        pk: &str,
        sk: &str,
        timestamp: f64,
    ) -> Result<(), BackendError>;

    async fn get_lru_items(
        &self,
        table: DataTable<'_>,
        limit: usize,
    ) -> Result<Vec<(String, String, i64)>, BackendError>;
}

#[cfg(test)]
mod tests {
    use super::IndexWriteOp;

    /// `InsertVector` carries its row boxed so the vector family does not
    /// widen the whole enum: every op in a fan-out list pays for the largest
    /// variant, and before the vector variants arrived that was `InsertGsi`
    /// at seven `String`s plus the discriminant word. It is nine now that an
    /// index insert carries its tie digest and its partition key's. Pin the
    /// enum to that size so a future field on the vector row cannot regrow it
    /// unnoticed.
    #[test]
    fn index_write_op_stays_at_the_insert_gsi_driven_size() {
        let insert_gsi_driven = 9 * std::mem::size_of::<String>() + std::mem::size_of::<usize>();
        assert!(
            std::mem::size_of::<IndexWriteOp>() <= insert_gsi_driven,
            "IndexWriteOp grew past the InsertGsi-driven size: {} > {}",
            std::mem::size_of::<IndexWriteOp>(),
            insert_gsi_driven
        );
    }
}
