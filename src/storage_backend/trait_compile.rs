//! Compile-only sanity check for the [`StorageBackend`] trait.
//!
//! This test does not exercise behaviour; it confirms the trait can be
//! satisfied natively by a hand-rolled stub, catching signature drift between
//! the trait and any future impls. A companion `wasm32-unknown-unknown`
//! `cargo check` job is the cross-platform sibling.
//!
//! It sits inside the crate rather than under `tests/` because the trait is
//! sealed, so the stub needs a `Sealed` impl that only this crate can write.
//!
//! [`StorageBackend`]: super::StorageBackend

use crate::storage::{
    CreateTableMetadata, DatabaseInfo, QueryParams, ScanParams, StreamRecord, TableMetadata,
    TableStats, TableStream,
};
use crate::storage_backend::{
    BackendError, BackupItemRow, BackupTable, BaseItemRow, Clock, DataTable, GsiItemRow, IndexKind,
    IndexTable, JournalChange, StorageBackend, VectorCandidateRow, VectorItemRow,
};
use crate::types::Tag;

/// A type that satisfies [`StorageBackend`] with `unimplemented!()` bodies.
///
/// Catches missing methods, signature drift, and basic type-fit issues.
pub struct TestBackend;

impl super::private::Sealed for TestBackend {}

impl StorageBackend for TestBackend {
    fn clock(&self) -> &dyn Clock {
        unimplemented!()
    }

    async fn insert_gsi_items(
        &self,
        _index: &IndexTable<'_>,
        _rows: &[GsiItemRow],
    ) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn put_base_items(
        &self,
        _table: DataTable<'_>,
        _rows: &[BaseItemRow],
    ) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn insert_table_metadata(
        &self,
        _m: &CreateTableMetadata<'_>,
    ) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn get_table_metadata(
        &self,
        _table_name: &str,
    ) -> Result<Option<TableMetadata>, BackendError> {
        unimplemented!()
    }

    async fn delete_table_metadata(&self, _table_name: &str) -> Result<bool, BackendError> {
        unimplemented!()
    }

    async fn update_table_metadata(
        &self,
        _table_name: &str,
        _attribute_definitions: &str,
        _gsi_definitions: Option<&str>,
    ) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn update_vector_index_definitions(
        &self,
        _table_name: &str,
        _vector_index_definitions: Option<&str>,
    ) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn update_provisioned_throughput(
        &self,
        _table_name: &str,
        _provisioned_throughput: &str,
    ) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn clear_provisioned_throughput(&self, _table_name: &str) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn update_billing_mode(
        &self,
        _table_name: &str,
        _billing_mode: &str,
    ) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn update_table_class(
        &self,
        _table_name: &str,
        _table_class: &str,
    ) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn get_record(&self, _key: &str) -> Result<Option<String>, BackendError> {
        unimplemented!()
    }

    async fn set_record(&self, _key: &str, _value: Option<&str>) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn delete_records(&self, _keys: &[String]) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn list_records(&self, _kind: &str) -> Result<Vec<(String, String)>, BackendError> {
        unimplemented!()
    }

    async fn update_on_demand_throughput(
        &self,
        _table_name: &str,
        _on_demand_throughput: &str,
    ) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn get_tags(&self, _table_name: &str) -> Result<Vec<Tag>, BackendError> {
        unimplemented!()
    }

    async fn set_tags(&self, _table_name: &str, _new_tags: &[Tag]) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn update_deletion_protection(
        &self,
        _table_name: &str,
        _enabled: bool,
    ) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn remove_tags(&self, _table_name: &str, _keys: &[String]) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn list_table_names(&self) -> Result<Vec<String>, BackendError> {
        unimplemented!()
    }

    async fn table_exists(&self, _table_name: &str) -> Result<bool, BackendError> {
        unimplemented!()
    }

    async fn data_table_exists(&self, _table: DataTable<'_>) -> Result<bool, BackendError> {
        unimplemented!()
    }

    async fn sqlite_table_names(&self) -> Result<Vec<String>, BackendError> {
        unimplemented!()
    }

    async fn table_has_column(
        &self,
        _index: &IndexTable<'_>,
        _column: &str,
    ) -> Result<bool, BackendError> {
        unimplemented!()
    }

    async fn add_physical_name_columns(&self) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn set_physical_names(
        &self,
        _table_name: &str,
        _physical_name: Option<&str>,
        _index_tables: Option<&str>,
    ) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn set_index_tables(
        &self,
        _table_name: &str,
        _table_id: Option<&str>,
        _index_tables: Option<&str>,
    ) -> Result<bool, BackendError> {
        unimplemented!()
    }

    async fn reload_metadata_columns(&self) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn create_data_table(&self, _table: DataTable<'_>) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn copy_into_backup(
        &self,
        _backup: &BackupTable,
        _from: DataTable<'_>,
    ) -> Result<(i64, i64), BackendError> {
        unimplemented!()
    }

    async fn backup_items_page(
        &self,
        _backup: &BackupTable,
        _after: i64,
        _limit: usize,
    ) -> Result<Vec<BackupItemRow>, BackendError> {
        unimplemented!()
    }

    async fn drop_backup_table(&self, _backup: &BackupTable) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn data_items_page(
        &self,
        _table: DataTable<'_>,
        _after: i64,
        _limit: usize,
    ) -> Result<Vec<BackupItemRow>, BackendError> {
        unimplemented!()
    }

    async fn create_journal_triggers(
        &self,
        _table: DataTable<'_>,
        _table_id: &str,
    ) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn stop_journal(
        &self,
        _table: Option<DataTable<'_>>,
        _table_id: &str,
    ) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn journal_triggers_on(&self, _table: DataTable<'_>) -> Result<u32, BackendError> {
        unimplemented!()
    }

    async fn drop_every_journal_trigger(&self) -> Result<usize, BackendError> {
        unimplemented!()
    }

    async fn journal_cut(&self, _table_id: &str, _at_ms: i64) -> Result<i64, BackendError> {
        unimplemented!()
    }

    async fn trim_journal(&self, _table_id: &str, _cut: i64) -> Result<Option<i64>, BackendError> {
        unimplemented!()
    }

    async fn journal_rows_page(
        &self,
        _table_id: &str,
        _after: i64,
        _limit: usize,
    ) -> Result<Vec<JournalChange>, BackendError> {
        unimplemented!()
    }

    async fn drop_data_table(&self, _table: DataTable<'_>) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn create_gsi_table(&self, _index: &IndexTable<'_>) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn drop_gsi_table(&self, _index: &IndexTable<'_>) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn create_lsi_table(&self, _index: &IndexTable<'_>) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn drop_lsi_table(&self, _index: &IndexTable<'_>) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn create_vector_table(&self, _index: &IndexTable<'_>) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn drop_vector_table(&self, _index: &IndexTable<'_>) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn insert_vector_items(
        &self,
        _index: &IndexTable<'_>,
        _rows: &[VectorItemRow],
    ) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn delete_vector_item(
        &self,
        _index: &IndexTable<'_>,
        _table_pk: &str,
        _table_sk: &str,
    ) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn query_vector_candidates(
        &self,
        _index: &IndexTable<'_>,
        _hash_value: Option<&str>,
    ) -> Result<Vec<VectorCandidateRow>, BackendError> {
        unimplemented!()
    }

    async fn vector_items_for_keys(
        &self,
        _index: &IndexTable<'_>,
        _keys: &[(String, String)],
    ) -> Result<Vec<(String, String, String)>, BackendError> {
        unimplemented!()
    }

    async fn insert_gsi_item(
        &self,
        _index: &IndexTable<'_>,
        _gsi_pk: &str,
        _gsi_sk: &str,
        _tie_hash: &str,
        _table_pk: &str,
        _table_sk: &str,
        _item_json: &str,
        _partition_hash: &str,
    ) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn delete_gsi_item(
        &self,
        _index: &IndexTable<'_>,
        _table_pk: &str,
        _table_sk: &str,
    ) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn query_gsi_items(
        &self,
        _index: &IndexTable<'_>,
        _gsi_pk: &str,
        _params: &QueryParams<'_>,
    ) -> Result<Vec<(String, String, String)>, BackendError> {
        unimplemented!()
    }

    async fn scan_gsi_items(
        &self,
        _index: &IndexTable<'_>,
        _params: &ScanParams<'_>,
    ) -> Result<Vec<(String, String, String)>, BackendError> {
        unimplemented!()
    }

    async fn scan_gsi_items_by_digest(
        &self,
        _index: &IndexTable<'_>,
        _params: &ScanParams<'_>,
    ) -> Result<Vec<super::ScannedRow>, BackendError> {
        unimplemented!()
    }

    async fn insert_lsi_item(
        &self,
        _index: &IndexTable<'_>,
        _pk: &str,
        _sk: &str,
        _tie_hash: &str,
        _base_pk: &str,
        _base_sk: &str,
        _item_json: &str,
        _partition_hash: &str,
    ) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn delete_lsi_item(
        &self,
        _index: &IndexTable<'_>,
        _base_pk: &str,
        _base_sk: &str,
    ) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn query_lsi_items(
        &self,
        _index: &IndexTable<'_>,
        _pk: &str,
        _params: &QueryParams<'_>,
    ) -> Result<Vec<(String, String, String)>, BackendError> {
        unimplemented!()
    }

    async fn scan_lsi_items(
        &self,
        _index: &IndexTable<'_>,
        _params: &ScanParams<'_>,
    ) -> Result<Vec<(String, String, String)>, BackendError> {
        unimplemented!()
    }

    async fn scan_lsi_items_by_digest(
        &self,
        _index: &IndexTable<'_>,
        _params: &ScanParams<'_>,
    ) -> Result<Vec<super::ScannedRow>, BackendError> {
        unimplemented!()
    }

    async fn begin_transaction(&self) -> Result<(), BackendError> {
        unimplemented!()
    }
    async fn commit(&self) -> Result<(), BackendError> {
        unimplemented!()
    }
    async fn rollback(&self) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn recorded_schema_version(&self) -> Result<Option<u32>, BackendError> {
        unimplemented!()
    }

    async fn record_schema_version(&self, _version: u32) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn enable_bulk_loading(&self) -> Result<(), BackendError> {
        unimplemented!()
    }
    async fn disable_bulk_loading(&self) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn put_item(
        &self,
        _table: DataTable<'_>,
        _pk: &str,
        _sk: &str,
        _item_json: &str,
        _item_size: usize,
    ) -> Result<Option<String>, BackendError> {
        unimplemented!()
    }

    async fn get_item(
        &self,
        _table: DataTable<'_>,
        _pk: &str,
        _sk: &str,
    ) -> Result<Option<String>, BackendError> {
        unimplemented!()
    }

    async fn get_partition_size(
        &self,
        _table: DataTable<'_>,
        _pk: &str,
    ) -> Result<i64, BackendError> {
        unimplemented!()
    }

    async fn get_lsi_partition_size(
        &self,
        _index: &IndexTable<'_>,
        _pk: &str,
    ) -> Result<i64, BackendError> {
        unimplemented!()
    }

    async fn delete_item(
        &self,
        _table: DataTable<'_>,
        _pk: &str,
        _sk: &str,
    ) -> Result<Option<String>, BackendError> {
        unimplemented!()
    }

    async fn query_items(
        &self,
        _table: DataTable<'_>,
        _pk: &str,
        _params: &QueryParams<'_>,
    ) -> Result<Vec<(String, String, String)>, BackendError> {
        unimplemented!()
    }

    async fn scan_items(
        &self,
        _table: DataTable<'_>,
        _params: &ScanParams<'_>,
    ) -> Result<Vec<(String, String, String)>, BackendError> {
        unimplemented!()
    }

    async fn count_items(&self, _table: DataTable<'_>) -> Result<i64, BackendError> {
        unimplemented!()
    }

    async fn count_index_rows(&self, _index: &IndexTable<'_>) -> Result<i64, BackendError> {
        unimplemented!()
    }

    async fn item_count_and_size(&self, _table: DataTable<'_>) -> Result<(i64, i64), BackendError> {
        unimplemented!()
    }

    async fn gsi_item_count_and_size(
        &self,
        _table: DataTable<'_>,
        _index: &IndexTable<'_>,
        _whole_items: bool,
    ) -> Result<(i64, i64), BackendError> {
        unimplemented!()
    }

    async fn lsi_item_count_and_size(
        &self,
        _table: DataTable<'_>,
        _index: &IndexTable<'_>,
        _whole_items: bool,
    ) -> Result<(i64, i64), BackendError> {
        unimplemented!()
    }

    async fn vector_item_count_and_size(
        &self,
        _index: &IndexTable<'_>,
    ) -> Result<(i64, i64), BackendError> {
        unimplemented!()
    }

    async fn set_item_sizes(
        &self,
        _table: DataTable<'_>,
        _sizes: &[(String, String, usize)],
    ) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn fill_hash_prefixes(
        &self,
        _table: DataTable<'_>,
        _fill: &[(String, String, String)],
        _after: Option<i64>,
        _limit: usize,
    ) -> Result<Vec<(i64, String, String)>, BackendError> {
        unimplemented!()
    }

    async fn begin_index_rekey(
        &self,
        _index: &IndexTable<'_>,
        _kind: IndexKind,
    ) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn create_scan_order_index(&self, _table: DataTable<'_>) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn scan_items_by_digest(
        &self,
        _table: DataTable<'_>,
        _params: &ScanParams<'_>,
    ) -> Result<Vec<super::ScannedRow>, BackendError> {
        unimplemented!()
    }

    async fn rewrite_key_digests(
        &self,
        _table: DataTable<'_>,
        _digests: &[(i64, String)],
        _after: Option<i64>,
        _limit: usize,
    ) -> Result<Vec<(i64, String, String)>, BackendError> {
        unimplemented!()
    }

    async fn rekey_index_rows(
        &self,
        _index: &IndexTable<'_>,
        _kind: IndexKind,
        _digests: &[(i64, String, String)],
        _after: Option<i64>,
        _limit: usize,
    ) -> Result<Vec<crate::storage_backend::IndexRowKeys>, BackendError> {
        unimplemented!()
    }

    async fn finish_index_rekey(
        &self,
        _index: &IndexTable<'_>,
        _kind: IndexKind,
    ) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn page_cache_size(&self) -> Result<i64, BackendError> {
        unimplemented!()
    }

    async fn set_page_cache_size(&self, _size: i64) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn truncate_log(&self) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn db_size_bytes(&self) -> Result<u64, BackendError> {
        unimplemented!()
    }

    async fn table_count(&self) -> Result<usize, BackendError> {
        unimplemented!()
    }

    async fn table_stats(&self) -> Result<Vec<TableStats>, BackendError> {
        unimplemented!()
    }

    async fn database_info(&self) -> Result<DatabaseInfo, BackendError> {
        unimplemented!()
    }

    async fn vacuum(&self) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn enable_stream(
        &self,
        _table_name: &str,
        _view_type: &str,
        _label: &str,
    ) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn disable_stream(&self, _table_name: &str) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn close_stream(&self, _table_name: &str) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn insert_stream_record(
        &self,
        _table_name: &str,
        _event_name: &str,
        _keys_json: &str,
        _new_image: Option<&str>,
        _old_image: Option<&str>,
        _sequence_number: &str,
        _shard_id: &str,
        _created_at: i64,
    ) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn insert_stream_record_with_identity(
        &self,
        _table_name: &str,
        _event_name: &str,
        _keys_json: &str,
        _new_image: Option<&str>,
        _old_image: Option<&str>,
        _sequence_number: &str,
        _shard_id: &str,
        _created_at: i64,
        _user_identity: Option<&str>,
    ) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn insert_stream_record_at_ms(
        &self,
        _table_name: &str,
        _event_name: &str,
        _keys_json: &str,
        _new_image: Option<&str>,
        _old_image: Option<&str>,
        _sequence_number: &str,
        _shard_id: &str,
        _created_at_ms: i64,
        _user_identity: Option<&str>,
    ) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn next_stream_sequence_number(&self, _table_name: &str) -> Result<i64, BackendError> {
        unimplemented!()
    }

    async fn stream_for_write(
        &self,
        _meta: &TableMetadata,
    ) -> Result<Option<(String, i64)>, BackendError> {
        unimplemented!()
    }

    async fn get_stream_records(
        &self,
        _table_name: &str,
        _shard_id: &str,
        _after_sequence: i64,
        _limit: usize,
    ) -> Result<Vec<StreamRecord>, BackendError> {
        unimplemented!()
    }

    async fn get_stream_records_with_event_ids(
        &self,
        _table_name: &str,
        _shard_id: &str,
        _after_sequence: i64,
        _limit: usize,
    ) -> Result<Vec<(StreamRecord, Option<String>)>, BackendError> {
        unimplemented!()
    }

    async fn list_stream_enabled_tables(&self) -> Result<Vec<TableMetadata>, BackendError> {
        unimplemented!()
    }

    async fn table_streams(&self, _table_name: &str) -> Result<Vec<TableStream>, BackendError> {
        unimplemented!()
    }

    async fn all_streams(&self) -> Result<Vec<TableStream>, BackendError> {
        unimplemented!()
    }

    async fn get_stream_records_between(
        &self,
        _table_name: &str,
        _shard_id: &str,
        _after_sequence: i64,
        _up_to: Option<i64>,
        _limit: usize,
    ) -> Result<Vec<(StreamRecord, Option<String>)>, BackendError> {
        unimplemented!()
    }

    async fn set_stream_tags(
        &self,
        _table_name: &str,
        _label: &str,
        _new_tags: &[Tag],
    ) -> Result<bool, BackendError> {
        unimplemented!()
    }

    async fn remove_stream_tags(
        &self,
        _table_name: &str,
        _label: &str,
        _keys: &[String],
    ) -> Result<bool, BackendError> {
        unimplemented!()
    }

    async fn streams_to_record(&self) -> Result<usize, BackendError> {
        unimplemented!()
    }

    async fn record_stream_history(&self) -> Result<usize, BackendError> {
        unimplemented!()
    }

    async fn recreate_restore_journal(&self) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn index_stream_records(&self) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn update_ttl_config(
        &self,
        _table_name: &str,
        _attribute_name: Option<&str>,
        _enabled: bool,
    ) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn list_ttl_enabled_tables(&self) -> Result<Vec<TableMetadata>, BackendError> {
        unimplemented!()
    }

    async fn get_shard_sequence_range(
        &self,
        _table_name: &str,
        _shard_id: &str,
    ) -> Result<(Option<String>, Option<String>), BackendError> {
        unimplemented!()
    }

    async fn stream_position_at(
        &self,
        _table_name: &str,
        _shard_id: &str,
        _after: i64,
        _up_to: Option<i64>,
        _at_ms: i64,
        _with_ms_column: bool,
    ) -> Result<(Option<i64>, Option<i64>), BackendError> {
        unimplemented!()
    }

    async fn touch_cached_at(
        &self,
        _table: DataTable<'_>,
        _pk: &str,
        _sk: &str,
        _timestamp: f64,
    ) -> Result<(), BackendError> {
        unimplemented!()
    }

    async fn get_lru_items(
        &self,
        _table: DataTable<'_>,
        _limit: usize,
    ) -> Result<Vec<(String, String, i64)>, BackendError> {
        unimplemented!()
    }
}

#[test]
fn trait_is_satisfiable_natively() {
    // No assertion: the test passes by the file compiling. If a method's
    // signature drifts between the trait and TestBackend, this test fails to
    // compile and the regression is caught.
    let _backend = TestBackend;
}
