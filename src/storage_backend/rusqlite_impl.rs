//! Native [`StorageBackend`] implementation backed by the rusqlite-typed
//! [`Storage`].
//!
//! Each impl method is a thin async wrapper over the existing sync method on
//! `Storage`: the body invokes the sync method synchronously and returns a
//! ready future. No `spawn_blocking` is used, so today's behaviour of running
//! rusqlite calls on the active executor thread is preserved exactly.
//!
//! # Load-bearing invariant: native futures never suspend
//!
//! Every method here resolves on the first poll (it runs synchronous work and
//! returns `Ready`). The synchronous `Database` facade depends on this: it
//! drives these futures with `block_on`, which is only safe to call from inside
//! the tokio-based HTTP and MCP servers because an always-ready future never
//! parks the worker thread. Do not introduce a real `.await` on external async
//! I/O (a socket, a timer, a task spawn, a channel) into any method here
//! without first moving the facade off `block_on`; otherwise the server worker
//! threads will stall.

use crate::errors::DynoxideError;
use crate::storage::{
    CreateTableMetadata, DatabaseInfo, QueryParams, ScanParams, Storage, StreamRecord,
    TableMetadata, TableStats, TableStream,
};
use crate::storage_backend::ScannedRow;
use crate::storage_backend::sql_builders::ScanOrder;
use crate::storage_backend::{
    BackendError, BackupItemRow, BackupTable, BaseItemRow, Clock, DataTable, GsiItemRow, IndexKind,
    IndexTable, JournalChange, StorageBackend, error,
};
use crate::types::Tag;

/// Convert a [`DynoxideError`] into a [`BackendError`].
///
/// Storage's sync surface returns `Result<T, DynoxideError>`; the trait surface
/// returns `Result<T, BackendError>`. The conversion preserves rusqlite error
/// codes via [`error::from_rusqlite`]. A client-facing `ValidationException`
/// (a backend method such as `set_tags` enforces the tag-count limit) is
/// preserved as [`BackendError::Validation`] so the reverse conversion can
/// restore its 400 envelope; any other variant falls through to
/// [`BackendError::Other`] carrying the original `Display` output.
fn dyno_to_backend(err: DynoxideError) -> BackendError {
    match err {
        DynoxideError::SqliteError(e) => error::from_rusqlite(e),
        DynoxideError::ValidationException(msg) => BackendError::Validation(msg),
        other => BackendError::Other(other.to_string()),
    }
}

impl Storage {
    /// [`dyno_to_backend`], forgetting every cached metadata row when a data
    /// or index table isn't there. The table was resolved from a cached row
    /// that another process has since made stale, by deleting the table or
    /// deleting it and creating it again under other names, so the next
    /// request reads the row afresh. A stale row that names tables still
    /// there, such as those of a table created from 1.9.0 and created again
    /// under the same names, reaches them instead and isn't caught here;
    /// DeleteTable and UpdateTable read the row again before they change it.
    fn backend_error(&self, err: DynoxideError) -> BackendError {
        self.sqlite_error(match err {
            DynoxideError::SqliteError(e) => error::from_rusqlite(e),
            other => return dyno_to_backend(other),
        })
    }

    /// [`Self::backend_error`] for an error already converted.
    fn sqlite_error(&self, err: BackendError) -> BackendError {
        if matches!(err, BackendError::MissingTable(_)) {
            self.forget_metadata();
        }
        err
    }
}

impl StorageBackend for Storage {
    fn clock(&self) -> &dyn Clock {
        Storage::clock(self)
    }

    async fn insert_table_metadata(&self, m: &CreateTableMetadata<'_>) -> Result<(), BackendError> {
        Storage::insert_table_metadata(self, m).map_err(|e| self.backend_error(e))
    }

    async fn get_table_metadata(
        &self,
        table_name: &str,
    ) -> Result<Option<TableMetadata>, BackendError> {
        // Counted at the trait boundary rather than inside `Storage`, because
        // the figure that matters is how many times a caller asks. This backend
        // answers most of them from its own cache; the wasm one crosses a bridge
        // for every single call and caches nothing.
        crate::bench_counters::record(&crate::bench_counters::METADATA_READS);
        Storage::get_table_metadata(self, table_name).map_err(|e| self.backend_error(e))
    }

    async fn fresh_table_metadata(
        &self,
        table_name: &str,
    ) -> Result<Option<TableMetadata>, BackendError> {
        self.invalidate_metadata_cache(table_name);
        Storage::get_table_metadata(self, table_name).map_err(|e| self.backend_error(e))
    }

    async fn delete_table_metadata(&self, table_name: &str) -> Result<bool, BackendError> {
        Storage::delete_table_metadata(self, table_name).map_err(|e| self.backend_error(e))
    }

    async fn update_table_metadata(
        &self,
        table_name: &str,
        attribute_definitions: &str,
        gsi_definitions: Option<&str>,
    ) -> Result<(), BackendError> {
        Storage::update_table_metadata(self, table_name, attribute_definitions, gsi_definitions)
            .map_err(|e| self.backend_error(e))
    }

    async fn update_vector_index_definitions(
        &self,
        table_name: &str,
        vector_index_definitions: Option<&str>,
    ) -> Result<(), BackendError> {
        Storage::update_vector_index_definitions(self, table_name, vector_index_definitions)
            .map_err(|e| self.backend_error(e))
    }

    async fn update_provisioned_throughput(
        &self,
        table_name: &str,
        provisioned_throughput: &str,
    ) -> Result<(), BackendError> {
        Storage::update_provisioned_throughput(self, table_name, provisioned_throughput)
            .map_err(|e| self.backend_error(e))
    }

    async fn clear_provisioned_throughput(&self, table_name: &str) -> Result<(), BackendError> {
        Storage::clear_provisioned_throughput(self, table_name).map_err(|e| self.backend_error(e))
    }

    async fn update_billing_mode(
        &self,
        table_name: &str,
        billing_mode: &str,
    ) -> Result<(), BackendError> {
        Storage::update_billing_mode(self, table_name, billing_mode)
            .map_err(|e| self.backend_error(e))
    }

    async fn update_table_class(
        &self,
        table_name: &str,
        table_class: &str,
    ) -> Result<(), BackendError> {
        Storage::update_table_class(self, table_name, table_class)
            .map_err(|e| self.backend_error(e))
    }

    async fn get_record(&self, key: &str) -> Result<Option<String>, BackendError> {
        Storage::get_record(self, key).map_err(dyno_to_backend)
    }

    async fn set_record(&self, key: &str, value: Option<&str>) -> Result<(), BackendError> {
        Storage::set_record(self, key, value).map_err(dyno_to_backend)
    }

    async fn delete_records(&self, keys: &[String]) -> Result<(), BackendError> {
        Storage::delete_records(self, keys).map_err(dyno_to_backend)
    }

    async fn list_records(&self, kind: &str) -> Result<Vec<(String, String)>, BackendError> {
        Storage::list_records(self, kind).map_err(dyno_to_backend)
    }

    async fn update_on_demand_throughput(
        &self,
        table_name: &str,
        on_demand_throughput: &str,
    ) -> Result<(), BackendError> {
        Storage::update_on_demand_throughput(self, table_name, on_demand_throughput)
            .map_err(|e| self.backend_error(e))
    }

    async fn clear_on_demand_throughput(&self, table_name: &str) -> Result<(), BackendError> {
        Storage::clear_on_demand_throughput(self, table_name).map_err(|e| self.backend_error(e))
    }

    async fn get_tags(&self, table_name: &str) -> Result<Vec<Tag>, BackendError> {
        Storage::get_tags(self, table_name).map_err(|e| self.backend_error(e))
    }

    async fn set_tags(&self, table_name: &str, new_tags: &[Tag]) -> Result<(), BackendError> {
        Storage::set_tags(self, table_name, new_tags).map_err(|e| self.backend_error(e))
    }

    async fn update_deletion_protection(
        &self,
        table_name: &str,
        enabled: bool,
    ) -> Result<(), BackendError> {
        Storage::update_deletion_protection(self, table_name, enabled)
            .map_err(|e| self.backend_error(e))
    }

    async fn remove_tags(&self, table_name: &str, keys: &[String]) -> Result<(), BackendError> {
        Storage::remove_tags(self, table_name, keys).map_err(|e| self.backend_error(e))
    }

    async fn list_table_names(&self) -> Result<Vec<String>, BackendError> {
        Storage::list_table_names(self).map_err(|e| self.backend_error(e))
    }

    async fn table_exists(&self, table_name: &str) -> Result<bool, BackendError> {
        Storage::table_exists(self, table_name).map_err(|e| self.backend_error(e))
    }

    async fn data_table_exists(&self, table: DataTable<'_>) -> Result<bool, BackendError> {
        Storage::data_table_exists(self, table).map_err(|e| self.backend_error(e))
    }

    async fn sqlite_table_names(&self) -> Result<Vec<String>, BackendError> {
        Storage::sqlite_table_names(self).map_err(|e| self.backend_error(e))
    }

    async fn table_has_column(
        &self,
        index: &IndexTable<'_>,
        column: &str,
    ) -> Result<bool, BackendError> {
        Storage::table_has_column(self, index, column).map_err(|e| self.backend_error(e))
    }

    async fn add_physical_name_columns(&self) -> Result<(), BackendError> {
        Storage::add_physical_name_columns(self).map_err(|e| self.backend_error(e))
    }

    async fn set_physical_names(
        &self,
        table_name: &str,
        physical_name: Option<&str>,
        index_tables: Option<&str>,
    ) -> Result<(), BackendError> {
        Storage::set_physical_names(self, table_name, physical_name, index_tables)
            .map_err(|e| self.backend_error(e))
    }

    async fn set_index_tables(
        &self,
        table_name: &str,
        table_id: Option<&str>,
        index_tables: Option<&str>,
    ) -> Result<bool, BackendError> {
        Storage::set_index_tables(self, table_name, table_id, index_tables)
            .map_err(|e| self.backend_error(e))
    }

    async fn reload_metadata_columns(&self) -> Result<(), BackendError> {
        Storage::reload_metadata_columns(self).map_err(|e| self.backend_error(e))
    }

    async fn create_data_table(&self, table: DataTable<'_>) -> Result<(), BackendError> {
        Storage::create_data_table(self, table).map_err(|e| self.backend_error(e))
    }

    async fn copy_into_backup(
        &self,
        backup: &BackupTable,
        from: DataTable<'_>,
    ) -> Result<(i64, i64), BackendError> {
        Storage::copy_into_backup(self, backup, from).map_err(|e| self.backend_error(e))
    }

    async fn backup_items_page(
        &self,
        backup: &BackupTable,
        after: i64,
        limit: usize,
    ) -> Result<Vec<BackupItemRow>, BackendError> {
        Storage::backup_items_page(self, backup, after, limit).map_err(|e| self.backend_error(e))
    }

    async fn drop_backup_table(&self, backup: &BackupTable) -> Result<(), BackendError> {
        Storage::drop_backup_table(self, backup).map_err(|e| self.backend_error(e))
    }

    async fn data_items_page(
        &self,
        table: DataTable<'_>,
        after: i64,
        limit: usize,
    ) -> Result<Vec<BackupItemRow>, BackendError> {
        Storage::data_items_page(self, table, after, limit).map_err(|e| self.backend_error(e))
    }

    async fn create_journal_triggers(
        &self,
        table: DataTable<'_>,
        table_id: &str,
    ) -> Result<(), BackendError> {
        Storage::create_journal_triggers(self, table, table_id).map_err(|e| self.backend_error(e))
    }

    async fn stop_journal(
        &self,
        table: Option<DataTable<'_>>,
        table_id: &str,
    ) -> Result<(), BackendError> {
        Storage::stop_journal(self, table, table_id).map_err(|e| self.backend_error(e))
    }

    async fn journal_triggers_on(&self, table: DataTable<'_>) -> Result<u32, BackendError> {
        Storage::journal_triggers_on(self, table).map_err(|e| self.backend_error(e))
    }

    async fn drop_every_journal_trigger(&self) -> Result<usize, BackendError> {
        Storage::drop_every_journal_trigger(self).map_err(|e| self.backend_error(e))
    }

    async fn journal_cut(&self, table_id: &str, at_ms: i64) -> Result<i64, BackendError> {
        Storage::journal_cut(self, table_id, at_ms).map_err(|e| self.backend_error(e))
    }

    async fn trim_journal(&self, table_id: &str, cut: i64) -> Result<Option<i64>, BackendError> {
        Storage::trim_journal(self, table_id, cut).map_err(|e| self.backend_error(e))
    }

    async fn journal_rows_page(
        &self,
        table_id: &str,
        after: i64,
        limit: usize,
    ) -> Result<Vec<JournalChange>, BackendError> {
        Storage::journal_rows_page(self, table_id, after, limit).map_err(|e| self.backend_error(e))
    }

    async fn drop_data_table(&self, table: DataTable<'_>) -> Result<(), BackendError> {
        Storage::drop_data_table(self, table).map_err(|e| self.backend_error(e))
    }

    async fn create_gsi_table(&self, index: &IndexTable<'_>) -> Result<(), BackendError> {
        Storage::create_gsi_table(self, index).map_err(|e| self.backend_error(e))
    }

    async fn drop_gsi_table(&self, index: &IndexTable<'_>) -> Result<(), BackendError> {
        Storage::drop_gsi_table(self, index).map_err(|e| self.backend_error(e))
    }

    async fn create_lsi_table(&self, index: &IndexTable<'_>) -> Result<(), BackendError> {
        Storage::create_lsi_table(self, index).map_err(|e| self.backend_error(e))
    }

    async fn drop_lsi_table(&self, index: &IndexTable<'_>) -> Result<(), BackendError> {
        Storage::drop_lsi_table(self, index).map_err(|e| self.backend_error(e))
    }

    async fn create_vector_table(&self, index: &IndexTable<'_>) -> Result<(), BackendError> {
        Storage::create_vector_table(self, index).map_err(|e| self.backend_error(e))
    }

    async fn drop_vector_table(&self, index: &IndexTable<'_>) -> Result<(), BackendError> {
        Storage::drop_vector_table(self, index).map_err(|e| self.backend_error(e))
    }

    async fn insert_vector_items(
        &self,
        index: &IndexTable<'_>,
        rows: &[crate::storage_backend::VectorItemRow],
    ) -> Result<(), BackendError> {
        Storage::insert_vector_items(self, index, rows).map_err(|e| self.backend_error(e))
    }

    async fn delete_vector_item(
        &self,
        index: &IndexTable<'_>,
        table_pk: &str,
        table_sk: &str,
    ) -> Result<(), BackendError> {
        Storage::delete_vector_item(self, index, table_pk, table_sk)
            .map_err(|e| self.backend_error(e))
    }

    async fn query_vector_candidates(
        &self,
        index: &IndexTable<'_>,
        hash_value: Option<&str>,
    ) -> Result<Vec<crate::storage_backend::VectorCandidateRow>, BackendError> {
        Storage::query_vector_candidates(self, index, hash_value).map_err(|e| self.backend_error(e))
    }

    async fn vector_items_for_keys(
        &self,
        index: &IndexTable<'_>,
        keys: &[(String, String)],
    ) -> Result<Vec<(String, String, String)>, BackendError> {
        Storage::vector_items_for_keys(self, index, keys).map_err(|e| self.backend_error(e))
    }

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
        #[cfg(test)]
        self.check_gsi_insert_fault()
            .map_err(|e| self.backend_error(e))?;
        Storage::insert_gsi_item(
            self,
            index,
            gsi_pk,
            gsi_sk,
            tie_hash,
            table_pk,
            table_sk,
            item_json,
            partition_hash,
        )
        .map_err(|e| self.backend_error(e))
    }

    async fn insert_gsi_items(
        &self,
        index: &IndexTable<'_>,
        rows: &[GsiItemRow],
    ) -> Result<(), BackendError> {
        #[cfg(test)]
        self.check_gsi_insert_fault()
            .map_err(|e| self.backend_error(e))?;
        Storage::insert_gsi_items(self, index, rows).map_err(|e| self.backend_error(e))
    }

    async fn delete_gsi_item(
        &self,
        index: &IndexTable<'_>,
        table_pk: &str,
        table_sk: &str,
    ) -> Result<(), BackendError> {
        Storage::delete_gsi_item(self, index, table_pk, table_sk).map_err(|e| self.backend_error(e))
    }

    async fn query_gsi_items(
        &self,
        index: &IndexTable<'_>,
        gsi_pk: &str,
        params: &QueryParams<'_>,
    ) -> Result<Vec<(String, String, String)>, BackendError> {
        Storage::query_gsi_items(self, index, gsi_pk, params).map_err(|e| self.backend_error(e))
    }

    async fn scan_gsi_items(
        &self,
        index: &IndexTable<'_>,
        params: &ScanParams<'_>,
    ) -> Result<Vec<(String, String, String)>, BackendError> {
        Storage::scan_gsi_items(self, index, params).map_err(|e| self.backend_error(e))
    }

    async fn scan_gsi_items_by_digest(
        &self,
        index: &IndexTable<'_>,
        params: &ScanParams<'_>,
    ) -> Result<Vec<ScannedRow>, BackendError> {
        Storage::scan_gsi_items_in(self, index, params, ScanOrder::Digest)
            .map_err(|e| self.backend_error(e))
    }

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
        Storage::insert_lsi_item(
            self,
            index,
            pk,
            sk,
            tie_hash,
            base_pk,
            base_sk,
            item_json,
            partition_hash,
        )
        .map_err(|e| self.backend_error(e))
    }

    async fn delete_lsi_item(
        &self,
        index: &IndexTable<'_>,
        base_pk: &str,
        base_sk: &str,
    ) -> Result<(), BackendError> {
        Storage::delete_lsi_item(self, index, base_pk, base_sk).map_err(|e| self.backend_error(e))
    }

    async fn query_lsi_items(
        &self,
        index: &IndexTable<'_>,
        pk: &str,
        params: &QueryParams<'_>,
    ) -> Result<Vec<(String, String, String)>, BackendError> {
        Storage::query_lsi_items(self, index, pk, params).map_err(|e| self.backend_error(e))
    }

    async fn scan_lsi_items(
        &self,
        index: &IndexTable<'_>,
        params: &ScanParams<'_>,
    ) -> Result<Vec<(String, String, String)>, BackendError> {
        Storage::scan_lsi_items(self, index, params).map_err(|e| self.backend_error(e))
    }

    async fn scan_lsi_items_by_digest(
        &self,
        index: &IndexTable<'_>,
        params: &ScanParams<'_>,
    ) -> Result<Vec<ScannedRow>, BackendError> {
        Storage::scan_lsi_items_in(self, index, params, ScanOrder::Digest)
            .map_err(|e| self.backend_error(e))
    }

    async fn begin_transaction(&self) -> Result<(), BackendError> {
        Storage::begin_transaction(self).map_err(|e| self.backend_error(e))
    }

    async fn commit(&self) -> Result<(), BackendError> {
        Storage::commit(self).map_err(|e| self.backend_error(e))
    }

    async fn rollback(&self) -> Result<(), BackendError> {
        Storage::rollback(self).map_err(|e| self.backend_error(e))
    }

    async fn recorded_schema_version(&self) -> Result<Option<u32>, BackendError> {
        Storage::recorded_schema_version(self).map_err(|e| self.backend_error(e))
    }

    async fn record_schema_version(&self, version: u32) -> Result<(), BackendError> {
        Storage::record_schema_version(self, version).map_err(|e| self.backend_error(e))
    }

    async fn enable_bulk_loading(&self) -> Result<(), BackendError> {
        Storage::enable_bulk_loading(self).map_err(|e| self.backend_error(e))
    }

    async fn disable_bulk_loading(&self) -> Result<(), BackendError> {
        Storage::disable_bulk_loading(self).map_err(|e| self.backend_error(e))
    }

    async fn put_item(
        &self,
        table: DataTable<'_>,
        pk: &str,
        sk: &str,
        item_json: &str,
        item_size: usize,
    ) -> Result<Option<String>, BackendError> {
        Storage::put_item(self, table, pk, sk, item_json, item_size)
            .map_err(|e| self.backend_error(e))
    }

    async fn put_base_items(
        &self,
        table: DataTable<'_>,
        rows: &[BaseItemRow],
    ) -> Result<(), BackendError> {
        Storage::put_base_items(self, table, rows).map_err(|e| self.backend_error(e))
    }

    async fn get_item(
        &self,
        table: DataTable<'_>,
        pk: &str,
        sk: &str,
    ) -> Result<Option<String>, BackendError> {
        Storage::get_item(self, table, pk, sk).map_err(|e| self.backend_error(e))
    }

    async fn get_partition_size(
        &self,
        table: DataTable<'_>,
        pk: &str,
    ) -> Result<i64, BackendError> {
        Storage::get_partition_size(self, table, pk).map_err(|e| self.backend_error(e))
    }

    async fn get_lsi_partition_size(
        &self,
        index: &IndexTable<'_>,
        pk: &str,
    ) -> Result<i64, BackendError> {
        Storage::get_lsi_partition_size(self, index, pk).map_err(|e| self.backend_error(e))
    }

    async fn delete_item(
        &self,
        table: DataTable<'_>,
        pk: &str,
        sk: &str,
    ) -> Result<Option<String>, BackendError> {
        Storage::delete_item(self, table, pk, sk).map_err(|e| self.backend_error(e))
    }

    async fn query_items(
        &self,
        table: DataTable<'_>,
        pk: &str,
        params: &QueryParams<'_>,
    ) -> Result<Vec<(String, String, String)>, BackendError> {
        Storage::query_items(self, table, pk, params).map_err(|e| self.backend_error(e))
    }

    async fn scan_items(
        &self,
        table: DataTable<'_>,
        params: &ScanParams<'_>,
    ) -> Result<Vec<(String, String, String)>, BackendError> {
        Storage::scan_items(self, table, params).map_err(|e| self.backend_error(e))
    }

    async fn scan_items_by_digest(
        &self,
        table: DataTable<'_>,
        params: &ScanParams<'_>,
    ) -> Result<Vec<ScannedRow>, BackendError> {
        Storage::scan_items_in(self, table, params, ScanOrder::Digest)
            .map_err(|e| self.backend_error(e))
    }

    async fn count_items(&self, table: DataTable<'_>) -> Result<i64, BackendError> {
        Storage::count_items(self, table).map_err(|e| self.backend_error(e))
    }

    async fn count_index_rows(&self, index: &IndexTable<'_>) -> Result<i64, BackendError> {
        Storage::count_index_rows(self, index).map_err(|e| self.backend_error(e))
    }

    async fn item_count_and_size(&self, table: DataTable<'_>) -> Result<(i64, i64), BackendError> {
        Storage::item_count_and_size(self, table).map_err(|e| self.backend_error(e))
    }

    async fn gsi_item_count_and_size(
        &self,
        table: DataTable<'_>,
        index: &IndexTable<'_>,
        whole_items: bool,
    ) -> Result<(i64, i64), BackendError> {
        Storage::gsi_item_count_and_size(self, table, index, whole_items)
            .map_err(|e| self.backend_error(e))
    }

    async fn lsi_item_count_and_size(
        &self,
        table: DataTable<'_>,
        index: &IndexTable<'_>,
        whole_items: bool,
    ) -> Result<(i64, i64), BackendError> {
        Storage::lsi_item_count_and_size(self, table, index, whole_items)
            .map_err(|e| self.backend_error(e))
    }

    async fn vector_item_count_and_size(
        &self,
        index: &IndexTable<'_>,
    ) -> Result<(i64, i64), BackendError> {
        Storage::vector_item_count_and_size(self, index).map_err(|e| self.backend_error(e))
    }

    async fn set_item_sizes(
        &self,
        table: DataTable<'_>,
        sizes: &[(String, String, usize)],
    ) -> Result<(), BackendError> {
        Storage::set_item_sizes(self, table, sizes).map_err(|e| self.backend_error(e))
    }

    async fn create_scan_order_index(&self, table: DataTable<'_>) -> Result<(), BackendError> {
        Storage::create_scan_order_index(self, table).map_err(|e| self.backend_error(e))
    }

    async fn rewrite_key_digests(
        &self,
        table: DataTable<'_>,
        digests: &[(i64, String)],
        after: Option<i64>,
        limit: usize,
    ) -> Result<Vec<(i64, String, String)>, BackendError> {
        use crate::storage_backend::sql_builders;
        if !digests.is_empty() {
            let mut stmt = self
                .conn()
                .prepare_cached(&sql_builders::set_key_digest(table))
                .map_err(|e| self.sqlite_error(error::from_rusqlite(e)))?;
            for (rowid, digest) in digests {
                stmt.execute(rusqlite::params![digest, rowid])
                    .map_err(|e| self.sqlite_error(error::from_rusqlite(e)))?;
            }
        }
        if limit == 0 {
            return Ok(Vec::new());
        }
        let sql = sql_builders::keys_without_full_digest(table, after.is_some(), limit);
        let mut stmt = self
            .conn()
            .prepare_cached(&sql)
            .map_err(|e| self.sqlite_error(error::from_rusqlite(e)))?;
        let rows = stmt
            .query_map(rusqlite::params_from_iter(after), |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .map_err(|e| self.sqlite_error(error::from_rusqlite(e)))?;
        rows.collect::<rusqlite::Result<_>>()
            .map_err(|e| self.sqlite_error(error::from_rusqlite(e)))
    }

    async fn fill_hash_prefixes(
        &self,
        table: DataTable<'_>,
        fill: &[(String, String, String)],
        after: Option<i64>,
        limit: usize,
    ) -> Result<Vec<(i64, String, String)>, BackendError> {
        use crate::storage_backend::sql_builders;
        if !fill.is_empty() {
            let mut stmt = self
                .conn()
                .prepare_cached(&sql_builders::fill_hash_prefix(table))
                .map_err(|e| self.sqlite_error(error::from_rusqlite(e)))?;
            for (pk, sk, prefix) in fill {
                stmt.execute(rusqlite::params![prefix, pk, sk])
                    .map_err(|e| self.sqlite_error(error::from_rusqlite(e)))?;
            }
        }
        if limit == 0 {
            return Ok(Vec::new());
        }
        let sql = sql_builders::keys_without_hash_prefix(table, after.is_some(), limit);
        let mut stmt = self
            .conn()
            .prepare_cached(&sql)
            .map_err(|e| self.sqlite_error(error::from_rusqlite(e)))?;
        let rows = stmt
            .query_map(rusqlite::params_from_iter(after), |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .map_err(|e| self.sqlite_error(error::from_rusqlite(e)))?;
        rows.collect::<rusqlite::Result<_>>()
            .map_err(|e| self.sqlite_error(error::from_rusqlite(e)))
    }

    async fn begin_index_rekey(
        &self,
        index: &IndexTable<'_>,
        kind: IndexKind,
    ) -> Result<(), BackendError> {
        Storage::begin_index_rekey(self, index, kind).map_err(|e| self.backend_error(e))
    }

    async fn rekey_index_rows(
        &self,
        index: &IndexTable<'_>,
        kind: IndexKind,
        digests: &[(i64, String, String)],
        after: Option<i64>,
        limit: usize,
    ) -> Result<Vec<crate::storage_backend::IndexRowKeys>, BackendError> {
        use crate::storage_backend::sql_builders;
        if !digests.is_empty() {
            #[cfg(test)]
            self.check_index_copy_fault().map_err(dyno_to_backend)?;
            let mut stmt = self
                .conn()
                .prepare_cached(sql_builders::STORE_TIE_DIGEST)
                .map_err(|e| self.sqlite_error(error::from_rusqlite(e)))?;
            for (rowid, tie_hash, partition_hash) in digests {
                stmt.execute(rusqlite::params![rowid, tie_hash, partition_hash])
                    .map_err(|e| self.sqlite_error(error::from_rusqlite(e)))?;
            }
        }
        if limit == 0 {
            return Ok(Vec::new());
        }
        let sql = sql_builders::index_rows_set_aside(index, kind, after.is_some(), limit);
        let mut stmt = self
            .conn()
            .prepare(&sql)
            .map_err(|e| self.sqlite_error(error::from_rusqlite(e)))?;
        let rows = stmt
            .query_map(rusqlite::params_from_iter(after), |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
            })
            .map_err(|e| self.sqlite_error(error::from_rusqlite(e)))?;
        rows.collect::<rusqlite::Result<_>>()
            .map_err(|e| self.sqlite_error(error::from_rusqlite(e)))
    }

    async fn finish_index_rekey(
        &self,
        index: &IndexTable<'_>,
        kind: IndexKind,
    ) -> Result<(), BackendError> {
        Storage::finish_index_rekey(self, index, kind).map_err(|e| self.backend_error(e))
    }

    async fn page_cache_size(&self) -> Result<i64, BackendError> {
        Storage::page_cache_size(self).map_err(dyno_to_backend)
    }

    async fn set_page_cache_size(&self, size: i64) -> Result<(), BackendError> {
        Storage::set_page_cache_size(self, size).map_err(dyno_to_backend)
    }

    async fn truncate_log(&self) -> Result<(), BackendError> {
        Storage::truncate_log(self).map_err(dyno_to_backend)
    }

    async fn db_size_bytes(&self) -> Result<u64, BackendError> {
        Storage::db_size_bytes(self).map_err(|e| self.backend_error(e))
    }

    async fn table_count(&self) -> Result<usize, BackendError> {
        Storage::table_count(self).map_err(|e| self.backend_error(e))
    }

    async fn table_stats(&self) -> Result<Vec<TableStats>, BackendError> {
        Storage::table_stats(self).map_err(|e| self.backend_error(e))
    }

    async fn database_info(&self) -> Result<DatabaseInfo, BackendError> {
        Storage::database_info(self).map_err(|e| self.backend_error(e))
    }

    async fn vacuum(&self) -> Result<(), BackendError> {
        Storage::vacuum(self).map_err(|e| self.backend_error(e))
    }

    async fn enable_stream(
        &self,
        table_name: &str,
        view_type: &str,
        label: &str,
    ) -> Result<(), BackendError> {
        Storage::enable_stream(self, table_name, view_type, label)
            .map_err(|e| self.backend_error(e))
    }

    async fn disable_stream(&self, table_name: &str) -> Result<(), BackendError> {
        Storage::disable_stream(self, table_name).map_err(|e| self.backend_error(e))
    }

    async fn close_stream(&self, table_name: &str) -> Result<(), BackendError> {
        Storage::close_stream(self, table_name).map_err(|e| self.backend_error(e))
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
        Storage::insert_stream_record(
            self,
            table_name,
            event_name,
            keys_json,
            new_image,
            old_image,
            sequence_number,
            shard_id,
            created_at,
        )
        .map_err(|e| self.backend_error(e))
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
        Storage::insert_stream_record_with_identity(
            self,
            table_name,
            event_name,
            keys_json,
            new_image,
            old_image,
            sequence_number,
            shard_id,
            created_at,
            user_identity,
        )
        .map_err(|e| self.backend_error(e))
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
        Storage::insert_stream_record_at_ms(
            self,
            table_name,
            event_name,
            keys_json,
            new_image,
            old_image,
            sequence_number,
            shard_id,
            created_at_ms,
            user_identity,
        )
        .map_err(|e| self.backend_error(e))
    }

    async fn next_stream_sequence_number(&self, table_name: &str) -> Result<i64, BackendError> {
        Storage::next_stream_sequence_number(self, table_name).map_err(|e| self.backend_error(e))
    }

    async fn stream_for_write(
        &self,
        meta: &TableMetadata,
    ) -> Result<Option<(String, i64)>, BackendError> {
        Storage::stream_for_write(self, &meta.table_name).map_err(|e| self.backend_error(e))
    }

    async fn get_stream_records(
        &self,
        table_name: &str,
        shard_id: &str,
        after_sequence: i64,
        limit: usize,
    ) -> Result<Vec<StreamRecord>, BackendError> {
        Storage::get_stream_records(self, table_name, shard_id, after_sequence, limit)
            .map_err(|e| self.backend_error(e))
    }

    async fn get_stream_records_with_event_ids(
        &self,
        table_name: &str,
        shard_id: &str,
        after_sequence: i64,
        limit: usize,
    ) -> Result<Vec<(StreamRecord, Option<String>)>, BackendError> {
        Storage::stream_records_with_event_ids(self, table_name, shard_id, after_sequence, limit)
            .map_err(|e| self.backend_error(e))
    }

    async fn list_stream_enabled_tables(&self) -> Result<Vec<TableMetadata>, BackendError> {
        Storage::list_stream_enabled_tables(self).map_err(|e| self.backend_error(e))
    }

    async fn table_streams(&self, table_name: &str) -> Result<Vec<TableStream>, BackendError> {
        Storage::table_streams(self, table_name).map_err(dyno_to_backend)
    }

    async fn all_streams(&self) -> Result<Vec<TableStream>, BackendError> {
        Storage::all_streams(self).map_err(dyno_to_backend)
    }

    async fn get_stream_records_between(
        &self,
        table_name: &str,
        shard_id: &str,
        after_sequence: i64,
        up_to: Option<i64>,
        limit: usize,
    ) -> Result<Vec<(StreamRecord, Option<String>)>, BackendError> {
        Storage::stream_records_between(self, table_name, shard_id, after_sequence, up_to, limit)
            .map_err(dyno_to_backend)
    }

    async fn set_stream_tags(
        &self,
        table_name: &str,
        label: &str,
        new_tags: &[Tag],
    ) -> Result<bool, BackendError> {
        Storage::set_stream_tags(self, table_name, label, new_tags).map_err(dyno_to_backend)
    }

    async fn remove_stream_tags(
        &self,
        table_name: &str,
        label: &str,
        keys: &[String],
    ) -> Result<bool, BackendError> {
        Storage::remove_stream_tags(self, table_name, label, keys).map_err(dyno_to_backend)
    }

    async fn streams_to_record(&self) -> Result<usize, BackendError> {
        Storage::streams_to_record(self).map_err(|e| self.backend_error(e))
    }

    async fn record_stream_history(&self) -> Result<usize, BackendError> {
        Storage::record_stream_history(self).map_err(|e| self.backend_error(e))
    }

    async fn recreate_restore_journal(&self) -> Result<(), BackendError> {
        Storage::recreate_restore_journal(self).map_err(|e| self.backend_error(e))
    }

    async fn index_stream_records(&self) -> Result<(), BackendError> {
        Storage::index_stream_records(self).map_err(|e| self.backend_error(e))
    }

    async fn update_ttl_config(
        &self,
        table_name: &str,
        attribute_name: Option<&str>,
        enabled: bool,
    ) -> Result<(), BackendError> {
        Storage::update_ttl_config(self, table_name, attribute_name, enabled)
            .map_err(|e| self.backend_error(e))
    }

    async fn list_ttl_enabled_tables(&self) -> Result<Vec<TableMetadata>, BackendError> {
        Storage::list_ttl_enabled_tables(self).map_err(|e| self.backend_error(e))
    }

    async fn get_shard_sequence_range(
        &self,
        table_name: &str,
        shard_id: &str,
    ) -> Result<(Option<String>, Option<String>), BackendError> {
        Storage::get_shard_sequence_range(self, table_name, shard_id)
            .map_err(|e| self.backend_error(e))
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
        Storage::stream_position_at(
            self,
            table_name,
            shard_id,
            after,
            up_to,
            at_ms,
            with_ms_column,
        )
        .map_err(|e| self.backend_error(e))
    }

    async fn touch_cached_at(
        &self,
        table: DataTable<'_>,
        pk: &str,
        sk: &str,
        timestamp: f64,
    ) -> Result<(), BackendError> {
        Storage::touch_cached_at(self, table, pk, sk, timestamp).map_err(|e| self.backend_error(e))
    }

    async fn get_lru_items(
        &self,
        table: DataTable<'_>,
        limit: usize,
    ) -> Result<Vec<(String, String, i64)>, BackendError> {
        Storage::get_lru_items(self, table, limit).map_err(|e| self.backend_error(e))
    }
}
