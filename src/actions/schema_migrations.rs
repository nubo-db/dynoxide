//! The migrations a database needs when it is opened, run the same way on
//! both backends.

use std::future::Future;

use std::collections::{BTreeMap, HashSet};

use super::helpers::with_write_transaction;
use crate::errors::{DynoxideError, Result};
use crate::storage::TableMetadata;
use crate::storage_backend::schema::{self, OpenMigrations};
use crate::storage_backend::sql_builders::{self, IndexKind};
use crate::storage_backend::{BackendError, DataTable, IndexTable, StorageBackend};

/// Bring a database an earlier build wrote up to date, as `plan` says: rebuild
/// its multi-attribute GSIs, recompute the stored sizes of its vector tables,
/// fill in the hash prefixes its oldest items lack, give each table and index
/// whose name SQLite could confuse with another's a name of its own, record
/// each table's stream in the stream history, give the rows of its index
/// tables their tie digest and the digest of their partition key, then write
/// each item's whole key digest. A database a newer build wrote is refused.
///
/// Each step but the last two is one write transaction that records the
/// step's version as it commits, so an open that fails part way leaves the
/// database as the last finished step left it, and the next open carries on
/// from there. The index step commits once for each index table (see
/// [`rekey_indexes_for_tie_order`]), and the key digest step once for each
/// table, recording its version in a transaction of its own after the last
/// (see [`rewrite_key_digests`]).
///
/// An open that has something to change in a database with tables in it
/// says so on stderr before it starts, and again once it is done: the steps
/// can take minutes on a large database, and until then the database
/// answers nothing. The first line comes before any step runs and before the
/// index rows are counted, so a launcher waiting for the ready line learns
/// of the upgrade as soon as it can.
pub(crate) async fn run_open_migrations<S: StorageBackend>(
    storage: &S,
    plan: OpenMigrations,
) -> Result<()> {
    // Both opens refuse such a file before they write to it; this keeps a
    // caller that skipped that check from running on it.
    if let Some(version) = plan.newer_than_this_build {
        return Err(DynoxideError::InternalServerError(
            schema::newer_than_this_build(version),
        ));
    }
    // When the upgrade began, once it has been said on stderr.
    let mut upgrading = None;
    let steps_by_version = plan.rebuild_multi_attribute_gsis
        || plan.recompute_vector_sizes
        || plan.fill_hash_prefixes
        || plan.record_physical_names
        || plan.record_stream_history
        || plan.rewrite_key_digests
        // Indexing the stream records reads each one, so it is said when a
        // table has or had a stream. Below the stream history's version,
        // recording that history is said already, and there is no history
        // yet to look in.
        || (plan.index_stream_records
            && !plan.record_stream_history
            && !plan.read_only
            && any_streams(storage.all_streams().await)?);
    // A new database, which the wasm open records no version for, has no
    // tables and nothing to upgrade.
    if !plan.read_only && steps_by_version && !storage.list_table_names().await?.is_empty() {
        upgrading = Some(announce_upgrade());
    }
    if plan.rebuild_multi_attribute_gsis {
        migrate_step(storage, schema::MULTI_ATTRIBUTE_KEYS, || async {
            super::gsi::rebuild_multi_attribute_gsis(storage)
                .await
                .map(|_| ())
        })
        .await?;
    }
    if plan.recompute_vector_sizes {
        migrate_step(storage, schema::VECTOR_BILLED_SIZES, || async {
            super::vector_index::recompute_vector_table_sizes(storage)
                .await
                .map(|_| ())
        })
        .await?;
    }
    if plan.fill_hash_prefixes {
        if plan.read_only {
            // Recording the version is a write, so a read-only open with
            // nothing to fill leaves the file as it is; a later writable open
            // records it. One with rows to fill is refused, as the earlier
            // steps refuse a read-only file.
            if fill_hash_prefixes(storage, false).await? > 0 {
                return Err(DynoxideError::InternalServerError(
                    schema::read_only_needs_hash_prefixes(),
                ));
            }
        } else {
            migrate_step(storage, schema::HASH_PREFIXES, || async {
                fill_hash_prefixes(storage, true).await.map(|_| ())
            })
            .await?;
        }
    }
    if plan.record_physical_names {
        if plan.read_only {
            // As for the hash prefixes: a read-only file with nothing to change
            // is read as it is, with NULL for the columns it lacks, and one
            // with something to change is refused.
            if record_physical_names(storage, false)
                .await?
                .changes_anything()
            {
                return Err(DynoxideError::InternalServerError(
                    schema::read_only_needs_physical_names(),
                ));
            }
        } else {
            migrate_step(storage, schema::PHYSICAL_NAMES, || async {
                record_physical_names(storage, true).await.map(|_| ())
            })
            .await?;
            // Only once the step has committed, by this open or another, are
            // the columns there to select.
            storage.reload_metadata_columns().await?;
        }
    }
    if plan.record_stream_history {
        if plan.read_only {
            // A read-only file with no stream anywhere is read as it is,
            // without the history table: it has no stream to describe. One
            // with a stream is refused, since recording it is a write.
            if storage.streams_to_record().await? > 0 {
                return Err(DynoxideError::InternalServerError(
                    schema::read_only_needs_stream_history(),
                ));
            }
        } else {
            migrate_step(storage, schema::STREAM_HISTORY, || async {
                storage.record_stream_history().await?;
                Ok(())
            })
            .await?;
        }
    }
    // Whatever version is recorded, the index tables are looked at: the
    // version is recorded as the first table is copied, so an open stopped
    // part way leaves a file at this version with tables still to copy. They
    // are told by their shape, so no table's metadata is read unless one is
    // found.
    let old_tables = old_layout_index_tables(storage).await?;
    let mut found = IndexTablesFound::default();
    if !old_tables.is_empty() {
        found = index_tables_before_tie_order(storage, &old_tables).await?;
    }
    // As for the hash prefixes: with no index table to change a read-only
    // file is left as it is, and with one the open is refused, naming the
    // tables whose indexes need the copy. An index table a writable open
    // would pass over is no reason to refuse, since opening the file
    // writable would not change it.
    if plan.read_only {
        if !found.old.is_empty() {
            let mut tables: Vec<String> = Vec::new();
            for old in &found.old {
                if !tables.contains(&old.table_name) {
                    tables.push(old.table_name.clone());
                }
            }
            return Err(DynoxideError::InternalServerError(
                schema::read_only_needs_index_tie_order(&tables),
            ));
        }
        // As for the index tables: a file whose items all hold their whole
        // key digest, as an open stopped after the last table can leave, is
        // read as it is, and one with an item to rewrite is refused.
        if plan.rewrite_key_digests {
            let tables = tables_without_full_key_digests(storage).await?;
            if !tables.is_empty() {
                return Err(DynoxideError::InternalServerError(
                    schema::read_only_needs_key_digests(&tables),
                ));
            }
        }
        return Ok(());
    }
    // A table whose indexes the upgrade passes over is named at each open
    // that finds it, since the tables left in the old layout bring every
    // open back here.
    for line in &found.passed_over {
        crate::stderr_line(format_args!("{line}"));
    }
    let mut copied = None;
    if !found.old.is_empty() {
        upgrading.get_or_insert_with(announce_upgrade);
        copied = Some(rekey_indexes_for_tie_order(storage, &found.old).await?);
    } else if plan.record_index_tie_order {
        // Nothing to copy, so only the version is left to record.
        migrate_step(storage, schema::INDEX_TIE_ORDER, || async { Ok(()) }).await?;
    }
    let mut items = 0;
    if plan.rewrite_key_digests {
        items = rewrite_key_digests(storage).await?;
    }
    // Quick, so it says nothing on stderr of its own: an empty table and its
    // index. A read-only file below this version returned above, and opens
    // without it.
    if plan.create_restore_journal {
        migrate_step(storage, schema::RESTORE_JOURNAL, || async {
            storage.recreate_restore_journal().await?;
            Ok(())
        })
        .await?;
        // Best effort, as after the index copy, which cut the log back before
        // this step wrote to it.
        let _ = storage.truncate_log().await;
    }
    // The stream records' millisecond column and their index. Adding the
    // column rewrites no row; building the index reads every record once. A
    // read-only file below this version returned above, and opens without
    // either: the index changes only how fast a read is, and a record without
    // the column is read as one written at the last millisecond of its second.
    if plan.index_stream_records {
        migrate_step(storage, schema::STREAM_RECORD_ORDER, || async {
            storage.index_stream_records().await?;
            Ok(())
        })
        .await?;
        let _ = storage.truncate_log().await;
    }
    if let Some(started) = upgrading {
        let (tables, rows) = match &copied {
            Some(copy) => (copy.tables, copy.rows),
            None => (0, 0),
        };
        let finished = web_time::Instant::now();
        crate::stderr_line(format_args!(
            "{}",
            schema::upgraded_line(tables, rows, items, (finished - started).as_secs_f64())
        ));
    }
    Ok(())
}

/// What [`rekey_indexes_for_tie_order`] copied.
struct Copied {
    tables: usize,
    rows: i64,
}

/// Say on stderr that the open is upgrading the database, and return when it
/// began.
fn announce_upgrade() -> web_time::Instant {
    crate::stderr_line(format_args!("{}", schema::upgrading_line()));
    web_time::Instant::now()
}

/// Whether a table has or had a stream, from the backend's list of streams. A
/// backend without streams, as the browser build is, has none.
fn any_streams(
    found: std::result::Result<Vec<crate::storage::TableStream>, BackendError>,
) -> Result<bool> {
    match found {
        Ok(streams) => Ok(!streams.is_empty()),
        Err(BackendError::Unsupported { .. }) => Ok(false),
        Err(e) => Err(e.into()),
    }
}

/// An index table an earlier build made, with what working out its rows'
/// digests needs.
struct OldIndexTable {
    table_name: String,
    /// The table's key attributes: partition key, then sort key.
    partition_key: String,
    sort_key: Option<String>,
    def: super::gsi::IndexDef,
    kind: IndexKind,
    /// The SQLite table the index's rows are in.
    index_table: IndexTable<'static>,
}

/// What [`index_tables_before_tie_order`] found.
#[derive(Default)]
struct IndexTablesFound {
    /// The index tables without the tie digest, in the order they are copied.
    old: Vec<OldIndexTable>,
    /// A line for each index a table's metadata lists that has no table in
    /// the database under the name looked for, and for each table whose
    /// metadata can't be read.
    passed_over: Vec<String>,
}

/// The name of every GSI and LSI table in the database that an earlier build
/// made, without the column for the tie digest. Reads no table's metadata:
/// the tables are told by their names (see
/// [`secondary_index_table_named`](crate::storage_backend::names::secondary_index_table_named)),
/// and costs one small query for each index table.
async fn old_layout_index_tables<S: StorageBackend>(storage: &S) -> Result<HashSet<String>> {
    let mut old = HashSet::new();
    for name in storage.sqlite_table_names().await? {
        if let Some(index_table) = crate::storage_backend::names::secondary_index_table_named(&name)
            && lacks_tie_digest(storage, &index_table).await?
        {
            old.insert(name);
        }
    }
    Ok(old)
}

/// A GSI or LSI a table's metadata records, with the SQLite table it is
/// stored in.
type SecondaryIndex = (super::gsi::IndexDef, IndexKind, IndexTable<'static>);

/// The key attributes and the GSIs and LSIs `meta` records, or `None` for a
/// table with neither. An error when the metadata can't be read.
fn secondary_indexes(
    meta: &TableMetadata,
) -> Result<Option<(super::helpers::KeySchema, Vec<SecondaryIndex>)>> {
    let gsis = super::gsi::parse_gsi_defs(meta)?;
    let lsis = super::lsi::parse_lsi_defs(meta)?;
    if gsis.is_empty() && lsis.is_empty() {
        return Ok(None);
    }
    let key_schema = super::helpers::parse_key_schema(meta)?;
    let indexes = gsis
        .into_iter()
        .map(|def| (def, IndexKind::Gsi))
        .chain(lsis.into_iter().map(|def| (def, IndexKind::Lsi)))
        .map(|(def, kind)| {
            let index_table = meta.index_table(kind, &def.index_name)?.into_owned();
            Ok((def, kind, index_table))
        })
        .collect::<Result<_>>()?;
    Ok(Some((key_schema, indexes)))
}

/// Whether `index_table`, which SQLite holds, was made without the tie
/// digest or without the digest of its partition key. Only builds that were
/// never released wrote the one without the other, and the copy gives a
/// table both.
async fn lacks_tie_digest<S: StorageBackend>(
    storage: &S,
    index_table: &IndexTable<'_>,
) -> Result<bool> {
    use crate::storage_backend::sql_builders::{
        INDEX_PARTITION_HASH_COLUMN, INDEX_TIE_HASH_COLUMN,
    };
    for column in [INDEX_TIE_HASH_COLUMN, INDEX_PARTITION_HASH_COLUMN] {
        if !storage.table_has_column(index_table, column).await? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Match the index tables in `old_tables`, which an earlier build made (see
/// [`old_layout_index_tables`]), to the tables and indexes whose metadata
/// records them, with what working out their rows' digests needs. Reads only.
///
/// A database can hold index tables of both layouts: the step to schema
/// version 10 remakes a multi-attribute GSI's table before this runs, and an
/// open stopped part way through the copy leaves the tables it had not
/// reached.
///
/// Two things are passed over, each with a line in `passed_over` naming the
/// table, and the rest of the database is upgraded. A table whose metadata
/// can't be read keeps its indexes as they are: requests to it fail as they
/// did before. An index table that is missing, as an interrupted CreateTable
/// or DeleteTable can leave, is not made: the name looked for is worked out
/// here, and were index tables ever stored under another name, every one
/// would be missing and none copied, and nothing else would say so.
async fn index_tables_before_tie_order<S: StorageBackend>(
    storage: &S,
    old_tables: &HashSet<String>,
) -> Result<IndexTablesFound> {
    let mut found = IndexTablesFound::default();
    let sqlite_tables: HashSet<String> = storage.sqlite_table_names().await?.into_iter().collect();
    for table_name in storage.list_table_names().await? {
        let Some(meta) = storage.get_table_metadata(&table_name).await? else {
            continue;
        };
        let (key_schema, indexes) = match secondary_indexes(&meta) {
            Ok(Some(read)) => read,
            Ok(None) => continue,
            Err(err) => {
                found
                    .passed_over
                    .push(schema::index_metadata_unreadable_line(
                        &table_name,
                        &err.to_string(),
                    ));
                continue;
            }
        };
        for (def, kind, index_table) in indexes {
            if !sqlite_tables.contains(index_table.name()) {
                found.passed_over.push(schema::index_table_missing_line(
                    &table_name,
                    &def.index_name,
                    index_table.name(),
                ));
            } else if old_tables.contains(index_table.name()) {
                found.old.push(OldIndexTable {
                    table_name: table_name.clone(),
                    partition_key: key_schema.partition_key.clone(),
                    sort_key: key_schema.sort_key.clone(),
                    def,
                    kind,
                    index_table,
                });
            }
        }
    }
    Ok(found)
}

/// Give the rows of each index table in `old` the digest that orders rows
/// sharing an index key, and record [`schema::INDEX_TIE_ORDER`]. Returns how
/// many tables were copied and how many rows they held.
///
/// Each table is copied in its own write transaction (see
/// [`rekey_index_table`]), so an open that is stopped loses the work on one
/// table at most, and the next open copies the tables that are left. The
/// version is recorded in the first of those transactions and not after the
/// last. Dynoxide 1.3.0 to 1.8.x have no column for the digest in the rows
/// they write, so on a file with even one table copied their writes to that
/// index would fail; recording the version with the first copy keeps that
/// file from them, as they refuse any file a newer build wrote. The steps to
/// versions 13 and 14 have been recorded before this runs, so they refuse the
/// file before the first copy too. The one gap is a file stopped after the
/// step to version 10, which remakes a multi-attribute GSI in this layout,
/// and before the step to version 13: those releases open it, and fail every
/// write that puts an entry into that index.
///
/// The page cache is made larger for the copy and put back after it. The
/// write-ahead log, which holds a whole table by the time its copy commits,
/// is then written into the database file and cut back to nothing, whether
/// the copy finished or failed. That needs room in the database file, so a
/// copy that failed for want of space can leave the log as it is, for the
/// next open to write back. The cut back is best effort and doesn't wait for
/// another connection reading the file (see `StorageBackend::truncate_log`).
async fn rekey_indexes_for_tie_order<S: StorageBackend>(
    storage: &S,
    old: &[OldIndexTable],
) -> Result<Copied> {
    use crate::storage_backend::sql_builders::COPY_CACHE_SIZE;

    // Counted before the write lock is taken, so another process can have
    // dropped a table with its index since it was found. Its copy finds it
    // gone and passes over it, so it counts as empty.
    let mut counts = Vec::with_capacity(old.len());
    for table in old {
        counts.push(match storage.count_index_rows(&table.index_table).await {
            Err(crate::storage_backend::BackendError::MissingTable(_)) => 0,
            counted => counted?,
        });
    }
    let rows: i64 = counts.iter().sum();

    let cache_size = storage.page_cache_size().await?;
    storage.set_page_cache_size(COPY_CACHE_SIZE).await?;
    let mut copied = Ok(());
    for (table, &rows) in old.iter().zip(&counts) {
        if let Err(err) = rekey_index_table(storage, table).await {
            let database_bytes = storage.db_size_bytes().await.ok();
            copied = Err(DynoxideError::InternalServerError(
                schema::index_copy_failed(
                    &table.table_name,
                    &table.def.index_name,
                    rows,
                    database_bytes,
                    &err.to_string(),
                ),
            ));
            break;
        }
    }
    let restored = storage.set_page_cache_size(cache_size).await;
    // Best effort: another connection reading the file can hold the log
    // open, and that is no reason to fail an open whose copy is committed.
    let _ = storage.truncate_log().await;
    copied?;
    restored?;
    Ok(Copied {
        tables: old.len(),
        rows,
    })
}

/// Copy one index table an earlier build made into a table made as this
/// build makes one, each row with the digest a write of its item stores now,
/// and drop the old table, in one write transaction. A failure anywhere
/// leaves the old table as it was, under its own name, so at no point are
/// the rows in neither table.
///
/// Only a row's key columns leave SQLite, to have the digest worked out, a
/// page at a time; the digests go into a temporary table, and one statement
/// then copies every row with its digest and every other column as it is, so
/// the copy never parses an item. The base-key index is made once the rows
/// are in, which is quicker than keeping it up to date row by row. The base
/// table is not touched.
///
/// The recorded version is read again once the transaction holds the write
/// lock, as [`migrate_step`] reads it: a version a newer build recorded in
/// the meantime is refused, and a table another process copied in the
/// meantime is left alone. [`schema::INDEX_TIE_ORDER`] is recorded here when
/// the recorded version is below it (see [`rekey_indexes_for_tie_order`]).
async fn rekey_index_table<S: StorageBackend>(storage: &S, old: &OldIndexTable) -> Result<()> {
    const BATCH_SIZE: usize = 1000;
    let (index_table, kind) = (&old.index_table, old.kind);
    with_write_transaction(storage, async {
        let recorded = storage.recorded_schema_version().await?;
        schema::refuse_newer_mid_migration(recorded).map_err(DynoxideError::InternalServerError)?;
        // Another process may have copied the table, or dropped it with its
        // table, while this open waited for the write lock.
        if storage
            .sqlite_table_names()
            .await?
            .iter()
            .any(|name| name == index_table.name())
            && lacks_tie_digest(storage, index_table).await?
        {
            storage.begin_index_rekey(index_table, kind).await?;
            // Each call stores the digests worked out from the last page,
            // then reads the next page of the old table's keys past it, in
            // rowid order, as the hash prefix fill walks a table. A row gets
            // its tie digest and the digest of its index partition key, which
            // a Scan of the index orders and places it by.
            let mut digests: Vec<(i64, String, String)> = Vec::new();
            let mut after: Option<i64> = None;
            loop {
                let keys = storage
                    .rekey_index_rows(index_table, kind, &digests, after, BATCH_SIZE)
                    .await?;
                digests = keys
                    .iter()
                    .map(|(rowid, base_pk, base_sk, index_pk)| {
                        let tie_hash = old.def.tie_hash(
                            &old.partition_key,
                            old.sort_key.as_deref(),
                            base_pk,
                            base_sk,
                        );
                        (*rowid, tie_hash, old.def.partition_hash(index_pk))
                    })
                    .collect();
                let rowids: Vec<i64> = keys.iter().map(|key| key.0).collect();
                match next_page_after(index_table.name(), after, &rowids, BATCH_SIZE)? {
                    Some(next) => after = Some(next),
                    None => break,
                }
            }
            if !digests.is_empty() {
                storage
                    .rekey_index_rows(index_table, kind, &digests, None, 0)
                    .await?;
            }
            storage.finish_index_rekey(index_table, kind).await?;
        }
        if recorded.is_none_or(|recorded| recorded < schema::INDEX_TIE_ORDER) {
            storage
                .record_schema_version(schema::INDEX_TIE_ORDER)
                .await?;
        }
        Ok(())
    })
    .await
}

/// Give every item without a stored hash prefix the prefix a write of its key
/// stores now, or, when `write` is false, only look for one that needs it.
/// Returns how many items were given a prefix; without `write`, 1 when any
/// item needs one and 0 when none does.
///
/// Items written before schema version 6 were left with an empty
/// `hash_prefix`. A parallel scan picks each segment's items by that prefix,
/// and an empty one falls below every segment, so a parallel scan over the
/// whole table missed them. Only the rows with an empty prefix are read, and
/// only their keys, so a table with none costs one query. Only data tables
/// carry the column; index tables are left alone. A row whose stored `pk` does
/// not read back as a key keeps its empty prefix rather than failing the open,
/// and no other column of any row is touched.
async fn fill_hash_prefixes<S: StorageBackend>(storage: &S, write: bool) -> Result<usize> {
    const BATCH_SIZE: usize = 1000;
    let mut filled = 0;
    for table_name in storage.list_table_names().await? {
        // A row named like one of Dynoxide's own tables, or a name SQLite
        // keeps for itself, was left by a CreateTable before 1.8.1 that failed
        // part way, and the SQLite table of its name isn't its own. Step 13
        // gives it tables of its own.
        if sql_builders::is_reserved_table_name(&table_name) {
            continue;
        }
        // A listed table without its data table, as an interrupted CreateTable
        // or DeleteTable can leave, has no items to fill in.
        // Only a file below schema version 6 runs this step, and such a file
        // stores every table under its own name.
        let data = DataTable::pre_19(&table_name);
        if !storage.data_table_exists(data).await? {
            continue;
        }
        // Each call writes the prefixes worked out from the last page, then
        // reads the next page of rows past it, in rowid order: the table's
        // own, so the walk is one pass over it. Giving a row its prefix
        // doesn't change its rowid, so a row filled behind the cursor can't
        // move it. The cursor is the last rowid the page returned, not the
        // last one filled, so a row whose key doesn't read back is passed
        // over rather than read again.
        let mut fill: Vec<(String, String, String)> = Vec::new();
        let mut after: Option<i64> = None;
        loop {
            let keys = storage
                .fill_hash_prefixes(data, &fill, after, BATCH_SIZE)
                .await?;
            fill = keys
                .iter()
                .filter_map(|(_, pk, sk)| {
                    let key = crate::types::key_value_from_key_string(pk)?;
                    let prefix = crate::storage::compute_hash_prefix(&key);
                    Some((pk.clone(), sk.clone(), prefix))
                })
                .collect();
            if !write && !fill.is_empty() {
                return Ok(1);
            }
            filled += fill.len();
            let rowids: Vec<i64> = keys.iter().map(|key| key.0).collect();
            match next_page_after(&table_name, after, &rowids, BATCH_SIZE)? {
                Some(next) => after = Some(next),
                None => break,
            }
        }
        if !fill.is_empty() {
            storage.fill_hash_prefixes(data, &fill, None, 0).await?;
        }
    }
    Ok(filled)
}

/// The metadata of each table `_tables` lists whose data table, under the
/// name its row records, is there: one may be missing, as an interrupted
/// CreateTable or DeleteTable can leave.
async fn tables_with_data<S: StorageBackend>(storage: &S) -> Result<Vec<TableMetadata>> {
    let mut tables = Vec::new();
    for table_name in storage.list_table_names().await? {
        let Some(meta) = storage.get_table_metadata(&table_name).await? else {
            continue;
        };
        if storage.data_table_exists(meta.data_table()).await? {
            tables.push(meta);
        }
    }
    Ok(tables)
}

/// The tables holding an item whose stored key digest a writable open would
/// write again, in name order.
async fn tables_without_full_key_digests<S: StorageBackend>(storage: &S) -> Result<Vec<String>> {
    let mut tables = Vec::new();
    for meta in tables_with_data(storage).await? {
        if key_digests_of_table(storage, &meta.table_name, meta.data_table(), false).await? > 0 {
            tables.push(meta.table_name);
        }
    }
    Ok(tables)
}

/// Give every item the whole digest of its partition key, one table at a
/// time, each in its own write transaction, then record
/// [`schema::FULL_KEY_DIGESTS`], and return how many items were given one.
///
/// A database below [`schema::FULL_KEY_DIGESTS`] stores the first 6 hex
/// characters of the digest, or none for an item written before schema
/// version 6. Each table's pass reads only the rows not holding 32
/// characters, so a table an earlier open finished costs one query and the
/// version, recorded once every table is done, is the only thing an open
/// stopped part way leaves to do again. A row whose stored `pk` does not
/// read back as a key gets an empty digest, as a write of it would store.
///
/// The write-ahead log is cut back once the version is recorded, or once a
/// table has failed, as after the index copy (see
/// [`rekey_indexes_for_tie_order`]).
async fn rewrite_key_digests<S: StorageBackend>(storage: &S) -> Result<u64> {
    let mut items = 0;
    let mut rewritten = Ok(());
    for meta in tables_with_data(storage).await? {
        match key_digests_of_table(storage, &meta.table_name, meta.data_table(), true).await {
            Ok(count) => items += count,
            Err(err) => {
                let database_bytes = storage.db_size_bytes().await.ok();
                rewritten = Err(DynoxideError::InternalServerError(
                    schema::key_digests_failed(&meta.table_name, database_bytes, &err.to_string()),
                ));
                break;
            }
        }
    }
    if rewritten.is_ok() {
        // Every table is done, so the version can be recorded.
        rewritten = migrate_step(storage, schema::FULL_KEY_DIGESTS, || async { Ok(()) }).await;
    }
    // Best effort, as after the index copy.
    let _ = storage.truncate_log().await;
    rewritten?;
    Ok(items)
}

/// Write the whole key digest of every item of `data` that lacks it, and
/// make the index a Scan reads the table by, in one write transaction, and
/// return how many items were given a digest; or, when `write` is false, only
/// look, and return 1 when an item would change and 0 when none would.
///
/// The recorded version is read again once the transaction holds the write
/// lock, as [`migrate_step`] reads it: a version a newer build recorded in
/// the meantime is refused, and a table another open finished in the
/// meantime has no rows left to read.
async fn key_digests_of_table<S: StorageBackend>(
    storage: &S,
    table_name: &str,
    data: DataTable<'_>,
    write: bool,
) -> Result<u64> {
    const BATCH_SIZE: usize = 1000;
    let walk = async {
        if write {
            let recorded = storage.recorded_schema_version().await?;
            schema::refuse_newer_mid_migration(recorded)
                .map_err(DynoxideError::InternalServerError)?;
            // Another process may have dropped the table while this open
            // waited for the write lock. One that finished the step left
            // nothing here to write, so the walk below finds nothing.
            if !storage.data_table_exists(data).await? {
                return Ok(0);
            }
        }
        let mut items = 0;
        // Each call writes the digests worked out from the last page, then
        // reads the next page of rows past it in rowid order, as the hash
        // prefix fill walks a table. A row whose digest would not change is
        // not written.
        let mut digests: Vec<(i64, String)> = Vec::new();
        let mut after: Option<i64> = None;
        loop {
            let rows = storage
                .rewrite_key_digests(data, &digests, after, BATCH_SIZE)
                .await?;
            digests = rows
                .iter()
                .filter_map(|(rowid, pk, stored)| {
                    let digest = crate::storage::base_row_digest(pk);
                    (digest != *stored).then_some((*rowid, digest))
                })
                .collect();
            if !write && !digests.is_empty() {
                return Ok(1);
            }
            items += digests
                .iter()
                .filter(|(_, digest)| !digest.is_empty())
                .count() as u64;
            let rowids: Vec<i64> = rows.iter().map(|row| row.0).collect();
            match next_page_after(table_name, after, &rowids, BATCH_SIZE)? {
                Some(next) => after = Some(next),
                None => break,
            }
        }
        if !digests.is_empty() {
            storage.rewrite_key_digests(data, &digests, None, 0).await?;
        }
        // Made once the rows hold their digests, which is quicker than
        // keeping it up to date row by row. A table an earlier open finished
        // has it already.
        if write {
            storage.create_scan_order_index(data).await?;
        }
        Ok(items)
    };
    if write {
        with_write_transaction(storage, walk).await
    } else {
        walk.await
    }
}

/// The rowid the page after a page of rows with the rowids `rowids` starts
/// past, or `None` when it is the last page: one shorter than `batch_size`.
///
/// A full page whose last rowid is not past `after` is refused rather than
/// read again. Each backend returns rows in rowid order past `after`, so this
/// can only happen when a backend reads a rowid back wrongly; the next page
/// would then repeat this one, and the open would never finish.
fn next_page_after(
    table_name: &str,
    after: Option<i64>,
    rowids: &[i64],
    batch_size: usize,
) -> Result<Option<i64>> {
    let Some(&last) = rowids.last().filter(|_| rowids.len() == batch_size) else {
        return Ok(None);
    };
    if let Some(after) = after.filter(|&after| last <= after) {
        return Err(DynoxideError::InternalServerError(format!(
            "bringing table {table_name} up to date: a page of rows \
             did not move past rowid {after}, so the same rows would be read again"
        )));
    }
    Ok(Some(last))
}

/// What giving each table and index a name of its own found and did.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PhysicalNames {
    /// `_tables` rows looked at.
    pub rows_checked: usize,
    /// Rows left stored under their own name (`physical_name` NULL).
    pub rows_kept: usize,
    /// Rows given an encoded name, with empty data and index tables.
    pub rows_given_names: usize,
    /// Indexes of kept rows given an encoded name and rebuilt from the base
    /// table.
    pub indexes_given_names: usize,
    /// SQLite tables created, data and index tables together.
    pub tables_created: usize,
    /// Index tables two indexes whose names differ only in case shared,
    /// dropped once each index has a table of its own.
    pub tables_dropped: usize,
}

impl PhysicalNames {
    /// Whether the step would change the file: a row or an index to give a
    /// name of its own.
    pub fn changes_anything(&self) -> bool {
        self.rows_given_names > 0 || self.indexes_given_names > 0
    }
}

/// What one `_tables` row needs for every name it resolves to be a table of
/// its own.
struct RowChange {
    meta: TableMetadata,
    /// The encoded data table the row is given, when its own name isn't a
    /// table of its own. Every index of such a row is given an encoded name.
    physical_name: Option<String>,
    /// The indexes given an encoded name.
    mapped: Vec<(IndexKind, String)>,
    /// The tables before schema version 13 named after an index that two
    /// indexes whose names differ only in case shared, to drop once each has
    /// a table of its own.
    shared: Vec<(IndexKind, String)>,
}

/// The name of every index `meta` defines, by kind.
fn index_names(meta: &TableMetadata) -> Result<Vec<(IndexKind, String)>> {
    let mut names = Vec::new();
    for def in super::gsi::parse_gsi_defs(meta)? {
        names.push((IndexKind::Gsi, def.index_name));
    }
    for def in super::lsi::parse_lsi_defs(meta)? {
        names.push((IndexKind::Lsi, def.index_name));
    }
    for def in super::vector_index::parse_vector_defs(meta)? {
        names.push((IndexKind::Vector, def.index_name));
    }
    Ok(names)
}

/// Decide what `meta`'s row needs, given the names of the tables SQLite holds.
///
/// A row keeps its own name only when SQLite holds a table of exactly that
/// name (compared with case, as `tables` holds them) and the name is neither
/// one of Dynoxide's own tables nor a `sqlite_` name. Otherwise the table it
/// appears to own is another's, as a CreateTable before 1.8.1 that failed part
/// way could leave, and the row is given an encoded name of its own.
///
/// An index of a row that keeps its name keeps its old name only when SQLite
/// holds a table of exactly that name and no other index of the same kind on
/// the row has a name equal to it ignoring case. Otherwise it is given an
/// encoded name and rebuilt from the base table. A table two such indexes
/// shared holds both indexes' entries mixed together, and is dropped.
fn plan_row(meta: TableMetadata, tables: &HashSet<String>) -> Result<RowChange> {
    let mut change = RowChange {
        meta,
        physical_name: None,
        mapped: Vec::new(),
        shared: Vec::new(),
    };
    if change.meta.physical_name.is_some() {
        // Already given its names; left as it is.
        return Ok(change);
    }
    let name = change.meta.table_name.as_str();
    let indexes = index_names(&change.meta)?;
    if sql_builders::is_reserved_table_name(name) || !tables.contains(name) {
        change.physical_name = Some(sql_builders::encoded_table_name(name));
        change.mapped = indexes;
        return Ok(change);
    }
    for (kind, index) in &indexes {
        let shares = indexes.iter().any(|(other_kind, other)| {
            other_kind == kind && other != index && other.eq_ignore_ascii_case(index)
        });
        let exact = tables.contains(IndexTable::pre_19(name, *kind, index).name());
        if exact && !shares {
            continue;
        }
        change.mapped.push((*kind, index.clone()));
        if exact {
            change.shared.push((*kind, index.clone()));
        }
    }
    Ok(change)
}

/// Give every table and index whose name SQLite could confuse with another's
/// a name of its own, recording it in `_tables`, or, when `write` is false,
/// only work out what that would do. Returns what was, or would be, done.
///
/// A healthy file, whose every table and index has a table of exactly its own
/// name, changes only by the two columns added to `_tables`, whatever its
/// size: every row keeps NULL in both. The rows and indexes given names are
/// those [`plan_row`] picks. With `write`, the caller holds the write
/// transaction the whole step runs in; nothing here opens one.
pub(crate) async fn record_physical_names<S: StorageBackend>(
    storage: &S,
    write: bool,
) -> Result<PhysicalNames> {
    if write {
        storage.add_physical_name_columns().await?;
    }
    let tables: HashSet<String> = storage.sqlite_table_names().await?.into_iter().collect();
    let mut report = PhysicalNames::default();
    for table_name in storage.list_table_names().await? {
        let Some(meta) = storage.get_table_metadata(&table_name).await? else {
            continue;
        };
        let change = plan_row(meta, &tables)?;
        report.rows_checked += 1;
        match &change.physical_name {
            Some(_) => {
                report.rows_given_names += 1;
                report.tables_created += 1 + change.mapped.len();
            }
            None => {
                report.rows_kept += 1;
                report.indexes_given_names += change.mapped.len();
                report.tables_created += change.mapped.len();
                report.tables_dropped += change.shared.len();
            }
        }
        if write && (change.physical_name.is_some() || !change.mapped.is_empty()) {
            apply_row_change(storage, &change).await?;
        }
    }
    Ok(report)
}

/// Create the tables `change` gives its row, fill those of a row that keeps
/// its name from its base table, drop the tables its indexes shared, and
/// record the names in `_tables`.
async fn apply_row_change<S: StorageBackend>(storage: &S, change: &RowChange) -> Result<()> {
    let old = &change.meta;
    let name = old.table_name.as_str();
    let mut index_tables = BTreeMap::new();
    for (kind, index) in &change.mapped {
        index_tables.insert(
            sql_builders::index_tables_key(*kind, index),
            sql_builders::encoded_index_name(name, *kind, index),
        );
    }
    let index_tables = serde_json::to_string(&index_tables)
        .map_err(|e| DynoxideError::InternalServerError(e.to_string()))?;
    // The row as it reads once the names are recorded, which every table
    // below is named from.
    let mut meta = old.clone();
    meta.physical_name = change.physical_name.clone();
    meta.index_tables = Some(index_tables);
    let meta = &meta;
    if change.physical_name.is_some() {
        storage.create_data_table(meta.data_table()).await?;
    }
    // Filled only for a row that keeps its name: a row given a data table of
    // its own has no items yet.
    let fill = change.physical_name.is_none();
    let from = meta.data_table();
    let key_schema = super::helpers::parse_key_schema(meta)?;
    let gsis = super::gsi::parse_gsi_defs(meta)?;
    let lsis = super::lsi::parse_lsi_defs(meta)?;
    let vectors = super::vector_index::parse_vector_defs(meta)?;
    let attr_defs = super::vector_index::parse_attr_defs(meta)?;
    for (kind, index) in &change.mapped {
        let into = meta.index_table(*kind, index)?;
        let missing = || {
            DynoxideError::InternalServerError(format!(
                "table {name} has no {} index {index}",
                kind.as_str()
            ))
        };
        match kind {
            IndexKind::Gsi => {
                storage.create_gsi_table(&into).await?;
                if fill {
                    let def = gsis
                        .iter()
                        .find(|d| &d.index_name == index)
                        .ok_or_else(missing)?;
                    super::gsi::backfill_gsi_into(storage, from, &key_schema, def, &into).await?;
                }
            }
            IndexKind::Lsi => {
                storage.create_lsi_table(&into).await?;
                if fill {
                    let def = lsis
                        .iter()
                        .find(|d| &d.index_name == index)
                        .ok_or_else(missing)?;
                    super::lsi::backfill_lsi_into(storage, from, &key_schema, def, &into).await?;
                }
            }
            IndexKind::Vector => {
                storage.create_vector_table(&into).await?;
                if fill {
                    let def = vectors
                        .iter()
                        .find(|d| &d.index_name == index)
                        .ok_or_else(missing)?;
                    super::update_table::backfill_vector_index(
                        storage,
                        from,
                        &key_schema,
                        def,
                        &attr_defs,
                        &into,
                    )
                    .await?;
                }
            }
        }
    }
    // Each table here is stored under the name builds before 1.9.0 gave one of
    // this row's indexes, exactly, so the drop can't reach another table's.
    for (kind, index) in &change.shared {
        let shared = IndexTable::pre_19(name, *kind, index);
        match kind {
            IndexKind::Gsi => storage.drop_gsi_table(&shared).await?,
            IndexKind::Lsi => storage.drop_lsi_table(&shared).await?,
            IndexKind::Vector => storage.drop_vector_table(&shared).await?,
        }
    }
    storage
        .set_physical_names(
            name,
            meta.physical_name.as_deref(),
            meta.index_tables.as_deref(),
        )
        .await?;
    Ok(())
}

/// Run `step` and record `version`, in one write transaction.
///
/// The recorded version is read again once the transaction holds the write
/// lock (`BEGIN IMMEDIATE` on both backends), so a second process opening the
/// same file can't run the step alongside this one: it waits for the lock, or
/// fails to get it, and then finds the step done. A version a newer build
/// recorded in the meantime is refused, not taken as the step being done. A
/// failure part way through rolls back the step and leaves the old version
/// recorded, so the next open runs it again from the start.
///
/// From [`schema::RESTORE_JOURNAL`] on, a data table can carry the restore
/// journal's triggers. A step that copies a data table into a new one and
/// drops the old one drops them with it, and one that renames a data table
/// leaves them on it under the old name. So every step after that version
/// makes the triggers afresh for each table with recovery on before its
/// version is recorded, in the step's own transaction (see
/// [`put_back_journal_triggers`]). A later step that writes in transactions
/// of its own outside this function, as the key digest step does, must call
/// `put_back_journal_triggers` in each one that copies or renames a data
/// table.
async fn migrate_step<S, F, Fut>(storage: &S, version: u32, step: F) -> Result<()>
where
    S: StorageBackend,
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<()>>,
{
    with_write_transaction(storage, async {
        let recorded = storage.recorded_schema_version().await?;
        schema::refuse_newer_mid_migration(recorded).map_err(DynoxideError::InternalServerError)?;
        if recorded.is_some_and(|recorded| recorded >= version) {
            return Ok(());
        }
        step().await?;
        if version > schema::RESTORE_JOURNAL {
            put_back_journal_triggers(storage).await?;
        }
        storage.record_schema_version(version).await?;
        Ok(())
    })
    .await
}

/// Drop every journal trigger and create them again on the data table of
/// each table with point-in-time recovery on, inside the caller's write
/// transaction, and return how many tables have them. Starting from none
/// means a trigger a step left behind, such as one SQLite kept under its old
/// name when it renamed the table, can't journal a write a second time. A
/// record left by an earlier table of the same name, or by a table whose row
/// is gone, is passed over.
pub(crate) async fn put_back_journal_triggers<S: StorageBackend>(storage: &S) -> Result<usize> {
    storage.drop_every_journal_trigger().await?;
    let mut put_back = 0;
    let listed = super::table_records::list::<super::continuous_backups::Recovery, _>(
        storage,
        super::table_records::Kind::ContinuousBackups,
    )
    .await?;
    for on in listed {
        let Some(meta) = storage.get_table_metadata(&on.table_name).await? else {
            continue;
        };
        if super::table_id_of(&meta) != on.table_id {
            continue;
        }
        storage
            .create_journal_triggers(meta.data_table(), &on.table_id)
            .await?;
        put_back += 1;
    }
    Ok(put_back)
}

#[cfg(test)]
mod tests {
    use crate::Database;
    use crate::storage_backend::schema;
    use crate::storage_backend::sql_builders::{self, SCHEMA_VERSION};
    use crate::storage_backend::{IndexKind, IndexTable};
    use crate::types::Item;
    use rusqlite::Connection;
    use rusqlite::types::Value;
    use serde_json::json;
    use std::collections::BTreeMap;

    /// The data tables the fixture creates: string, number and binary
    /// partition keys, a table with a sort key and a GSI, and a table holding
    /// one number partition key written in several forms.
    const TABLES: [&str; 5] = ["Str", "Num", "Bin", "Sorted", "NumForms"];

    /// The segment counts each table is scanned with.
    const TOTALS: [u32; 4] = [1, 3, 4, 16];

    /// The recorded versions an aged fixture is opened from: none, as the
    /// browser build wrote from Dynoxide 0.10 to 0.13, then one from each
    /// stretch of native and shared steps.
    const STARTING_VERSIONS: [Option<u32>; 5] = [None, Some(5), Some(9), Some(10), Some(11)];

    /// Every item of every parallel scan of every table, by table, then total,
    /// then segment, in the order the scan returned them.
    type Segments = Vec<Vec<Vec<Item>>>;

    /// The browser build has no streams, and says so as an unsupported
    /// capability. An open there of a file between schema versions 14 and 17
    /// asks whether a table has a stream, and has to hear "no" rather than
    /// fail.
    #[test]
    fn a_backend_without_streams_has_none_to_index() {
        use crate::storage_backend::BackendError;
        let unsupported = Err(BackendError::Unsupported {
            capability: "streams",
        });
        assert!(!super::any_streams(unsupported).unwrap());
        assert!(!super::any_streams(Ok(Vec::new())).unwrap());
        assert!(super::any_streams(Err(BackendError::Other("disk I/O error".into()))).is_err());
    }

    /// Every row of every SQLite table but `_config`, by table name, in key
    /// order: what the file holds, column for column.
    type Rows = Vec<(String, Vec<Vec<Value>>)>;

    fn request<T: serde::de::DeserializeOwned>(value: serde_json::Value) -> T {
        serde_json::from_value(value).unwrap()
    }

    /// Create the fixture tables at `path` with this build, so every row holds
    /// the prefix a fresh write of its key stores, then move them to the names
    /// an older build stored them under.
    fn write_fixture(path: &str) {
        let db = Database::new(path).unwrap();
        for (table, kind) in [("Str", "S"), ("Num", "N"), ("Bin", "B")] {
            db.create_table(request(json!({
                "TableName": table,
                "BillingMode": "PAY_PER_REQUEST",
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": kind}],
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}]
            })))
            .unwrap();
        }
        db.create_table(request(json!({
            "TableName": "Sorted",
            "BillingMode": "PAY_PER_REQUEST",
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "N"},
                {"AttributeName": "g", "AttributeType": "S"}
            ],
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"}
            ],
            "GlobalSecondaryIndexes": [{
                "IndexName": "byG",
                "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            }]
        })))
        .unwrap();
        db.create_table(request(json!({
            "TableName": "NumForms",
            "BillingMode": "PAY_PER_REQUEST",
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "N"},
                {"AttributeName": "sk", "AttributeType": "S"}
            ],
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"}
            ]
        })))
        .unwrap();

        let mut items = Vec::new();
        for i in 0..24 {
            items.push((
                "Str",
                json!({"pk": {"S": format!("item-{i:04}")}, "n": {"N": i.to_string()}}),
            ));
            let number = format!("{}.{}", i * 37 - 400, i % 7);
            items.push(("Num", json!({"pk": {"N": number}, "s": {"S": "x"}})));
            let bytes: Vec<u8> = (0..=i as u8).map(|b| b.wrapping_mul(31)).collect();
            items.push((
                "Bin",
                json!({"pk": {"B": base64_encode(&bytes)}, "l": {"L": [{"BOOL": true}]}}),
            ));
        }
        // Characters that mean something to SQL, to LIKE, or to the stored
        // key string, which starts with the key's type and a colon.
        for key in [
            "it's",
            "say \"hi\"",
            "100%",
            "a_b",
            "a:b",
            "S:x",
            "N:1",
            "B:AA==",
            "nul\u{0}inside",
            "back\\slash",
            "é ü 😀",
        ] {
            items.push(("Str", json!({"pk": {"S": key}})));
        }
        for p in 0..6 {
            for s in 0..4 {
                items.push((
                    "Sorted",
                    json!({
                        "pk": {"S": format!("p{p}")},
                        "sk": {"N": (s * 10 - 15).to_string()},
                        "g": {"S": format!("g{}", (p + s) % 3)},
                        "m": {"M": {"a": {"SS": ["x", "y"]}}}
                    }),
                ));
            }
        }
        // One number written in several forms is one partition key: each item
        // stores the key as its own form gave it.
        for form in [
            "1",
            "1.0",
            "1e0",
            "10E-1",
            "0.1e1",
            "1.00",
            "-0.50",
            "-5e-1",
            "123.4560",
            "1.23456E2",
        ] {
            items.push(("NumForms", json!({"pk": {"N": form}, "sk": {"S": form}})));
        }
        for (table, item) in items {
            db.put_item(request(json!({"TableName": table, "Item": item})))
                .unwrap();
        }
        drop(db);
        crate::actions::pre_19_files::store_under_old_names(&Connection::open(path).unwrap());
    }

    fn base64_encode(bytes: &[u8]) -> String {
        use base64::Engine;
        base64::engine::general_purpose::STANDARD.encode(bytes)
    }

    /// Every parallel scan of every fixture table, through `db`.
    fn segments(db: &Database) -> Segments {
        TABLES
            .iter()
            .map(|table| {
                TOTALS
                    .iter()
                    .flat_map(|&total| (0..total).map(move |segment| (total, segment)))
                    .map(|(total, segment)| {
                        let mut items = Vec::new();
                        let mut start: Option<Item> = None;
                        loop {
                            let mut scan = json!({
                                "TableName": table,
                                "Segment": segment,
                                "TotalSegments": total
                            });
                            if let Some(start) = &start {
                                scan["ExclusiveStartKey"] = serde_json::to_value(start).unwrap();
                            }
                            let response = db.scan(request(scan)).unwrap();
                            items.extend(response.items.unwrap_or_default());
                            match response.last_evaluated_key {
                                Some(key) => start = Some(key),
                                None => break,
                            }
                        }
                        items
                    })
                    .collect()
            })
            .collect()
    }

    fn rows(path: &str) -> Rows {
        let conn = Connection::open(path).unwrap();
        let mut names: Vec<String> = conn
            .prepare("SELECT name FROM sqlite_master WHERE type = 'table' AND name <> '_config'")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        names.sort();
        names
            .into_iter()
            .map(|name| {
                let mut stmt = conn.prepare(&format!("SELECT * FROM \"{name}\"")).unwrap();
                let width = stmt.column_count();
                let mut table: Vec<Vec<Value>> = stmt
                    .query_map([], |r| (0..width).map(|i| r.get::<_, Value>(i)).collect())
                    .unwrap()
                    .collect::<rusqlite::Result<_>>()
                    .unwrap();
                table.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
                (name, table)
            })
            .collect()
    }

    /// Put the file back the way a build before schema version 6 left its
    /// items, with no hash prefix, and record `version`.
    fn age(path: &str, version: Option<u32>) {
        let conn = Connection::open(path).unwrap();
        for table in TABLES {
            conn.execute(&format!("UPDATE \"{table}\" SET hash_prefix = ''"), [])
                .unwrap();
        }
        match version {
            Some(version) => set_version(&conn, version),
            None => {
                conn.execute("DELETE FROM _config WHERE key = 'schema_version'", [])
                    .unwrap();
            }
        }
    }

    fn set_version(conn: &Connection, version: u32) {
        conn.execute(
            "UPDATE _config SET value = ?1 WHERE key = 'schema_version'",
            [version.to_string()],
        )
        .unwrap();
    }

    /// The SQLite tables holding a `hash_prefix` column, which only data
    /// tables have, in name order.
    pub(super) fn tables_with_key_digests(conn: &Connection) -> Vec<String> {
        conn.prepare(
            "SELECT m.name FROM sqlite_master AS m WHERE m.type = 'table' AND EXISTS \
             (SELECT 1 FROM pragma_table_info(m.name) WHERE name = 'hash_prefix') \
             ORDER BY m.name",
        )
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
    }

    /// Put every item of every data table in the file back the way a build
    /// before the whole key digest stored it, with the first 6 characters.
    pub(super) fn age_key_digests(path: &str) {
        let conn = Connection::open(path).unwrap();
        for table in tables_with_key_digests(&conn) {
            conn.execute_batch(&sql_builders::key_digests_before_full(
                crate::storage_backend::DataTable::named(&table),
            ))
            .unwrap();
        }
    }

    /// How many items of the file's data tables hold a key digest of each
    /// length.
    pub(super) fn key_digest_lengths(path: &str) -> BTreeMap<i64, i64> {
        let conn = Connection::open(path).unwrap();
        let mut lengths = BTreeMap::new();
        for table in tables_with_key_digests(&conn) {
            let mut stmt = conn
                .prepare(&format!(
                    "SELECT length(hash_prefix), COUNT(*) FROM \"{}\" GROUP BY 1",
                    table.replace('"', "\"\"")
                ))
                .unwrap();
            let counts = stmt
                .query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)))
                .unwrap();
            for count in counts {
                let (length, items) = count.unwrap();
                *lengths.entry(length).or_insert(0) += items;
            }
        }
        lengths
    }

    /// Check that every item of every data table in the file holds the whole
    /// digest of its partition key, or none for a key that does not read
    /// back, and return how many items were checked.
    pub(super) fn assert_full_key_digests(path: &str) -> usize {
        let conn = Connection::open(path).unwrap();
        let mut checked = 0;
        for table in tables_with_key_digests(&conn) {
            let rows: Vec<(String, String)> = conn
                .prepare(&format!(
                    "SELECT pk, hash_prefix FROM \"{}\"",
                    table.replace('"', "\"\"")
                ))
                .unwrap()
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap();
            for (pk, digest) in rows {
                assert_eq!(
                    digest,
                    crate::storage::base_row_digest(&pk),
                    "{table}: {pk}"
                );
                checked += 1;
            }
        }
        checked
    }

    /// How many items the fixture tables hold, and how many of them have an
    /// empty hash prefix.
    fn items_and_empty_prefixes(path: &str) -> (usize, usize) {
        let conn = Connection::open(path).unwrap();
        let count =
            |sql: String| conn.query_row(&sql, [], |r| r.get::<_, i64>(0)).unwrap() as usize;
        TABLES.iter().fold((0, 0), |(items, empty), table| {
            (
                items + count(format!("SELECT COUNT(*) FROM \"{table}\"")),
                empty
                    + count(format!(
                        "SELECT COUNT(*) FROM \"{table}\" WHERE hash_prefix = ''"
                    )),
            )
        })
    }

    fn empty_prefixes(path: &str) -> usize {
        items_and_empty_prefixes(path).1
    }

    /// The stored hash prefix of the `Str` item whose `pk` column is `pk`.
    fn prefix_of(path: &str, pk: &str) -> String {
        Connection::open(path)
            .unwrap()
            .query_row("SELECT hash_prefix FROM \"Str\" WHERE pk = ?1", [pk], |r| {
                r.get(0)
            })
            .unwrap()
    }

    fn recorded(path: &str) -> Option<String> {
        Connection::open(path)
            .unwrap()
            .query_row(
                "SELECT value FROM _config WHERE key = 'schema_version'",
                [],
                |r| r.get(0),
            )
            .ok()
    }

    fn current() -> Option<String> {
        Some(SCHEMA_VERSION.to_string())
    }

    fn fresh_fixture() -> (tempfile::NamedTempFile, String, Segments, Rows) {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let path = tmp.path().to_str().unwrap().to_string();
        write_fixture(&path);
        let fresh = segments(&Database::new(&path).unwrap());
        let rows = rows(&path);
        (tmp, path, fresh, rows)
    }

    #[cfg(unix)]
    fn set_mode(path: &str, mode: u32) {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    }

    /// Make the database file writable, and with `sidecars` its `-wal` and
    /// `-shm` files too, where they exist.
    #[cfg(unix)]
    fn make_writable(path: &str, sidecars: bool) {
        set_mode(path, 0o644);
        if sidecars {
            for suffix in ["-wal", "-shm"] {
                let sidecar = format!("{path}{suffix}");
                if std::path::Path::new(&sidecar).exists() {
                    set_mode(&sidecar, 0o644);
                }
            }
        }
    }

    /// Make the file writable again and remove the `-wal` and `-shm` files a
    /// read-only connection leaves beside it.
    #[cfg(unix)]
    fn tidy_read_only(path: &str) {
        set_mode(path, 0o644);
        for suffix in ["-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{path}{suffix}"));
        }
    }

    #[test]
    fn old_items_scan_in_the_segments_a_fresh_write_gets() {
        for version in STARTING_VERSIONS {
            let (_tmp, path, fresh, _) = fresh_fixture();
            age(&path, version);
            let (items, empty) = items_and_empty_prefixes(&path);
            assert_eq!(empty, items, "the fixture is aged");

            let db = Database::new(&path).unwrap();
            let opened = segments(&db);
            for (t, table) in TABLES.iter().enumerate() {
                let count = db.scan(request(json!({"TableName": table}))).unwrap().count;
                assert!(count > 0, "{table}");
                let mut at = 0;
                for &total in &TOTALS {
                    let all: usize = opened[t][at..at + total as usize]
                        .iter()
                        .map(Vec::len)
                        .sum();
                    assert_eq!(
                        all, count,
                        "{table}: {total} segments return every item, from {version:?}"
                    );
                    at += total as usize;
                }
                assert_eq!(
                    opened[t], fresh[t],
                    "{table}: each segment, in order, from {version:?}"
                );
            }
            assert_eq!(empty_prefixes(&path), 0);
            assert_eq!(recorded(&path), current());
        }
    }

    #[test]
    fn filling_prefixes_loses_no_row_and_changes_no_other_column() {
        for version in STARTING_VERSIONS {
            let (_tmp, path, _, fresh) = fresh_fixture();
            age(&path, version);
            assert_ne!(rows(&path), fresh, "the fixture is aged");

            drop(Database::new(&path).unwrap());
            assert_eq!(rows(&path), fresh, "from {version:?}");
            // Every item written before schema version 6 ends with the whole
            // digest of its key.
            let items = key_digest_lengths(&path);
            assert_eq!(items.keys().collect::<Vec<_>>(), [&32], "from {version:?}");
            assert_eq!(assert_full_key_digests(&path), items[&32] as usize);
        }
    }

    #[test]
    fn items_with_the_start_of_their_key_digest_get_all_of_it() {
        let (_tmp, path, _, fresh) = fresh_fixture();
        age_key_digests(&path);
        let aged = key_digest_lengths(&path);
        assert_eq!(aged.keys().collect::<Vec<_>>(), [&6], "the fixture is aged");
        set_version(&Connection::open(&path).unwrap(), schema::INDEX_TIE_ORDER);

        drop(Database::new(&path).unwrap());
        assert_eq!(rows(&path), fresh);
        assert_eq!(key_digest_lengths(&path), BTreeMap::from([(32, aged[&6])]));
        assert_eq!(recorded(&path), current());
    }

    /// A table another process dropped while this open waited for the write
    /// lock is passed over, rather than failing the open on a table that is
    /// no longer there.
    #[test]
    fn a_table_dropped_before_its_key_digests_are_written_is_passed_over() {
        let (_tmp, path, _, _) = fresh_fixture();
        age_key_digests(&path);
        set_version(&Connection::open(&path).unwrap(), schema::INDEX_TIE_ORDER);
        let storage = crate::storage::Storage::unmigrated(&path).unwrap();
        let written = pollster::block_on(super::key_digests_of_table(
            &storage,
            "Gone",
            super::DataTable::named("Gone"),
            true,
        ))
        .unwrap();
        assert_eq!(written, 0);
        let written = pollster::block_on(super::key_digests_of_table(
            &storage,
            "Num",
            super::DataTable::named("Num"),
            true,
        ))
        .unwrap();
        assert!(written > 0, "a table that is there is written");
    }

    /// An open stopped part way through the key digests keeps the tables it
    /// finished, and records no version until the next open has done the rest.
    #[test]
    fn an_open_stopped_between_tables_is_finished_by_the_next() {
        let (_tmp, path, _, fresh) = fresh_fixture();
        age_key_digests(&path);
        let conn = Connection::open(&path).unwrap();
        set_version(&conn, schema::INDEX_TIE_ORDER);
        // The tables are done in name order: Bin, then Num.
        conn.execute_batch(
            "CREATE TRIGGER stop BEFORE UPDATE OF hash_prefix ON \"Num\"
                BEGIN SELECT RAISE(ABORT, 'stopped here'); END",
        )
        .unwrap();
        drop(conn);

        let message = match Database::new(&path) {
            Ok(_) => panic!("the open went past the stopped table"),
            Err(e) => e.to_string(),
        };
        assert!(
            message.contains(&schema::key_digests_failed("Num", None, "stopped here")[..60]),
            "{message}"
        );
        assert_eq!(
            recorded(&path),
            Some(schema::INDEX_TIE_ORDER.to_string()),
            "no version until every table is done"
        );
        let lengths = |table: &str| -> Vec<i64> {
            Connection::open(&path)
                .unwrap()
                .prepare(&format!(
                    "SELECT DISTINCT length(hash_prefix) FROM \"{table}\""
                ))
                .unwrap()
                .query_map([], |r| r.get(0))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap()
        };
        assert_eq!(lengths("Bin"), [32], "the first table is kept");
        assert_eq!(lengths("Num"), [6], "the stopped table is as it was");
        assert_eq!(lengths("Str"), [6], "a later table is as it was");

        Connection::open(&path)
            .unwrap()
            .execute_batch("DROP TRIGGER stop")
            .unwrap();
        drop(Database::new(&path).unwrap());
        assert_eq!(recorded(&path), current());
        assert_eq!(rows(&path), fresh);
        assert_eq!(key_digest_lengths(&path).keys().collect::<Vec<_>>(), [&32]);
    }

    /// An open below the version whose items all hold their whole digest, as
    /// an open stopped after the last table leaves, writes no item: not even
    /// one whose key does not read back, which keeps its empty digest.
    #[test]
    fn an_open_with_every_key_digest_written_writes_no_item() {
        let (_tmp, path, _, _) = fresh_fixture();
        let conn = Connection::open(&path).unwrap();
        set_version(&conn, schema::INDEX_TIE_ORDER);
        conn.execute(
            "INSERT INTO \"Str\" (pk, sk, item_json, item_size, hash_prefix)
                VALUES ('X:unreadable', '', '{}', 1, '')",
            [],
        )
        .unwrap();
        drop(conn);
        let fresh = rows(&path);
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch("CREATE TABLE probe (n INTEGER)")
            .unwrap();
        for table in TABLES {
            conn.execute_batch(&format!(
                "CREATE TRIGGER \"probe {table}\" AFTER UPDATE ON \"{table}\"
                    BEGIN INSERT INTO probe VALUES (1); END"
            ))
            .unwrap();
        }
        drop(conn);

        drop(Database::new(&path).unwrap());
        assert_eq!(recorded(&path), current());
        let writes: i64 = Connection::open(&path)
            .unwrap()
            .query_row("SELECT COUNT(*) FROM probe", [], |r| r.get(0))
            .unwrap();
        assert_eq!(writes, 0);
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch("DROP TABLE probe").unwrap();
        for table in TABLES {
            conn.execute_batch(&format!("DROP TRIGGER \"probe {table}\""))
                .unwrap();
        }
        drop(conn);
        assert_eq!(rows(&path), fresh);
    }

    #[cfg(unix)]
    #[test]
    fn a_read_only_file_with_items_to_rewrite_is_refused_as_it_is() {
        let (_tmp, path, _, _) = fresh_fixture();
        age_key_digests(&path);
        set_version(&Connection::open(&path).unwrap(), schema::INDEX_TIE_ORDER);
        set_mode(&path, 0o444);
        let before = std::fs::read(&path).unwrap();

        let message = match Database::new(&path) {
            Ok(_) => panic!("a read-only file with items to rewrite opened"),
            Err(e) => e.to_string(),
        };
        let tables: Vec<String> = ["Bin", "Num", "NumForms", "Sorted", "Str"]
            .iter()
            .map(|t| t.to_string())
            .collect();
        assert!(
            message.contains(&schema::read_only_needs_key_digests(&tables)),
            "{message}"
        );
        assert_eq!(std::fs::read(&path).unwrap(), before);
        tidy_read_only(&path);
        assert_eq!(recorded(&path), Some(schema::INDEX_TIE_ORDER.to_string()));
    }

    #[test]
    fn a_stored_prefix_is_written_in_full_and_a_second_run_changes_nothing() {
        let (_tmp, path, _, fresh) = fresh_fixture();
        age(&path, Some(11));
        Connection::open(&path)
            .unwrap()
            .execute(
                "UPDATE \"Str\" SET hash_prefix = 'abcdef' WHERE pk = 'S:item-0003'",
                [],
            )
            .unwrap();

        drop(Database::new(&path).unwrap());
        let once = rows(&path);
        // The fill leaves the stored prefix as it is, and the whole digest is
        // then written over it.
        assert_eq!(
            prefix_of(&path, "S:item-0003"),
            crate::storage::base_row_digest("S:item-0003")
        );
        assert_eq!(once, fresh);
        assert_eq!(empty_prefixes(&path), 0);

        set_version(&Connection::open(&path).unwrap(), 11);
        drop(Database::new(&path).unwrap());
        assert_eq!(rows(&path), once);
        assert_eq!(recorded(&path), current());
    }

    #[test]
    fn a_key_that_does_not_read_back_keeps_its_empty_prefix() {
        let (_tmp, path, _, _) = fresh_fixture();
        age(&path, Some(11));
        Connection::open(&path)
            .unwrap()
            .execute(
                "UPDATE \"Str\" SET pk = 'X:unreadable' WHERE pk = 'S:item-0003'",
                [],
            )
            .unwrap();

        drop(Database::new(&path).unwrap());
        assert_eq!(prefix_of(&path, "X:unreadable"), "");
        assert_eq!(empty_prefixes(&path), 1);
        assert_eq!(recorded(&path), current());
    }

    #[test]
    fn a_table_larger_than_one_batch_is_filled_throughout() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let path = tmp.path().to_str().unwrap().to_string();
        {
            let db = Database::new(&path).unwrap();
            db.create_table(request(json!({
                "TableName": "Str",
                "BillingMode": "PAY_PER_REQUEST",
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}]
            })))
            .unwrap();
            for i in 0..2500 {
                db.put_item(request(json!({
                    "TableName": "Str",
                    "Item": {"pk": {"S": format!("k{i:05}")}}
                })))
                .unwrap();
            }
        }
        crate::actions::pre_19_files::store_under_old_names(&Connection::open(&path).unwrap());
        let fresh = rows(&path);
        let conn = Connection::open(&path).unwrap();
        conn.execute("UPDATE \"Str\" SET hash_prefix = ''", [])
            .unwrap();
        // Rows whose key doesn't read back, spread through the table and
        // across the batch boundaries, keep their empty prefix and must not
        // stop the pages after them being filled.
        conn.execute(
            "INSERT INTO \"Str\" (pk, sk, item_json, item_size)
                SELECT 'S:' || substr(pk, 3) || '!', sk, item_json, item_size
                FROM \"Str\" WHERE pk LIKE 'S:k__0__'",
            [],
        )
        .unwrap();
        conn.execute("UPDATE \"Str\" SET pk = 'X:' || pk WHERE pk LIKE '%!'", [])
            .unwrap();
        set_version(&conn, 11);
        drop(conn);

        drop(Database::new(&path).unwrap());
        let conn = Connection::open(&path).unwrap();
        conn.execute("DELETE FROM \"Str\" WHERE pk LIKE 'X:%'", [])
            .unwrap();
        drop(conn);
        assert_eq!(rows(&path), fresh);
    }

    #[test]
    fn a_current_file_with_nothing_to_fill_is_not_rewritten() {
        let (_tmp, path, _, fresh) = fresh_fixture();
        let conn = Connection::open(&path).unwrap();
        set_version(&conn, 11);
        // Count every row update, including one that writes a row's values
        // back unchanged.
        conn.execute_batch("CREATE TABLE probe (n INTEGER)")
            .unwrap();
        for table in TABLES {
            conn.execute_batch(&format!(
                "CREATE TRIGGER \"probe {table}\" AFTER UPDATE ON \"{table}\"
                    BEGIN INSERT INTO probe VALUES (1); END"
            ))
            .unwrap();
        }
        drop(conn);

        drop(Database::new(&path).unwrap());
        let conn = Connection::open(&path).unwrap();
        let updates: i64 = conn
            .query_row("SELECT COUNT(*) FROM probe", [], |r| r.get(0))
            .unwrap();
        assert_eq!(updates, 0);
        conn.execute_batch("DROP TABLE probe").unwrap();
        drop(conn);
        assert_eq!(rows(&path), fresh);
        assert_eq!(recorded(&path), current(), "the version is still recorded");
    }

    #[cfg(unix)]
    #[test]
    fn a_read_only_file_with_nothing_to_fill_opens_as_it_is() {
        let (_tmp, path, fresh, _) = fresh_fixture();
        set_version(&Connection::open(&path).unwrap(), 11);
        set_mode(&path, 0o444);
        let before = std::fs::read(&path).unwrap();

        {
            let db = Database::new(&path).unwrap();
            assert_eq!(segments(&db), fresh);
        }
        assert_eq!(open_in_child(&path), Ok(()));
        assert_eq!(std::fs::read(&path).unwrap(), before);
        assert_eq!(recorded(&path), Some("11".to_string()));

        // A later writable open records the version, once the database and
        // the -wal and -shm files the read-only opens left read-only are
        // writable again.
        make_writable(&path, true);
        assert_eq!(open_in_child(&path), Ok(()));
        assert_eq!(recorded(&path), current());
        tidy_read_only(&path);
    }

    #[cfg(unix)]
    #[test]
    fn a_read_only_file_with_items_to_fill_is_refused_as_it_is() {
        let (_tmp, path, _, _) = fresh_fixture();
        age(&path, Some(11));
        set_mode(&path, 0o444);
        let before = std::fs::read(&path).unwrap();

        let message = match Database::new(&path) {
            Ok(_) => panic!("a read-only file with items to fill opened"),
            Err(e) => e.to_string(),
        };
        assert!(
            message.contains(&schema::read_only_needs_hash_prefixes()),
            "{message}"
        );
        assert!(message.contains("-wal and -shm"), "{message}");
        assert_eq!(std::fs::read(&path).unwrap(), before);
        assert_eq!(recorded(&path), Some("11".to_string()));
        let (items, empty) = items_and_empty_prefixes(&path);
        assert_eq!(empty, items);
        tidy_read_only(&path);
    }

    /// The steps before this one record their version even when they have
    /// nothing to change, so a read-only file below version 11 is refused, as
    /// it was before the hash prefix fill.
    #[cfg(unix)]
    #[test]
    fn a_read_only_file_before_vector_billed_sizes_is_refused_as_before() {
        let (_tmp, path, _, _) = fresh_fixture();
        set_version(&Connection::open(&path).unwrap(), 10);
        set_mode(&path, 0o444);
        let before = std::fs::read(&path).unwrap();

        let message = match Database::new(&path) {
            Ok(_) => panic!("a read-only file at version 10 opened"),
            Err(e) => e.to_string(),
        };
        assert!(
            message.contains(&schema::read_only_needs_upgrade()),
            "{message}"
        );
        assert_eq!(std::fs::read(&path).unwrap(), before);
        assert_eq!(recorded(&path), Some("10".to_string()));
        tidy_read_only(&path);
    }

    /// A file from before stream records kept an event id of their own has
    /// a column to gain whatever it holds, so a read-only open refuses it in
    /// the same words, and the file is left as it was.
    #[cfg(unix)]
    #[test]
    fn a_read_only_file_whose_stream_records_lack_the_event_id_is_refused() {
        let (_tmp, path, _, _) = fresh_fixture();
        {
            let conn = Connection::open(&path).unwrap();
            set_version(&conn, 11);
            conn.execute_batch("ALTER TABLE _stream_records DROP COLUMN event_id")
                .unwrap();
        }
        set_mode(&path, 0o444);
        let before = std::fs::read(&path).unwrap();

        let message = match Database::new(&path) {
            Ok(_) => panic!("a read-only file without the event id column opened"),
            Err(e) => e.to_string(),
        };
        assert!(
            message.contains(&schema::read_only_needs_upgrade()),
            "{message}"
        );
        assert_eq!(std::fs::read(&path).unwrap(), before);
        assert_eq!(recorded(&path), Some("11".to_string()));
        tidy_read_only(&path);
    }

    /// A writable file opened read-only, as `mcp --read-only` opens it, is
    /// refused in words that name `--read-only`, since the file's permissions
    /// are not what stops the write.
    #[cfg(unix)]
    #[test]
    fn a_writable_file_opened_read_only_is_refused_naming_read_only() {
        let (_tmp, path, _, _) = fresh_fixture();
        age(&path, Some(11));
        let before = std::fs::read(&path).unwrap();

        let message = match Database::new(&format!("file:{path}?mode=ro")) {
            Ok(_) => panic!("a read-only open of a file with items to fill opened"),
            Err(e) => e.to_string(),
        };
        assert!(message.contains("--read-only"), "{message}");
        assert!(
            !message.contains("Make the database file writable"),
            "{message}"
        );
        assert_eq!(std::fs::read(&path).unwrap(), before);
        tidy_read_only(&path);
    }

    /// A read-only file with items to fill is refused, and doing what the
    /// refusal says, each open in a process of its own as a user's would be,
    /// brings it up to date.
    #[cfg(unix)]
    #[test]
    fn following_the_read_only_refusal_brings_the_file_up_to_date() {
        let (_tmp, path, _, fresh) = fresh_fixture();
        age(&path, Some(11));
        set_mode(&path, 0o444);

        let message = open_in_child(&path).unwrap_err();
        assert!(
            message.contains(&schema::read_only_needs_hash_prefixes()),
            "{message}"
        );
        // Make writable what the message names, and nothing else.
        make_writable(&path, message.contains("-wal and -shm"));
        assert_eq!(open_in_child(&path), Ok(()));
        assert_eq!(recorded(&path), current());
        assert_eq!(empty_prefixes(&path), 0);
        assert_eq!(rows(&path), fresh);
        tidy_read_only(&path);
    }

    /// Open the database named by `DYNOXIDE_TEST_CHILD_OPEN` and say what
    /// happened, for [`open_in_child`]. Without that variable it does nothing.
    /// With `DYNOXIDE_TEST_CHILD_SCAN` naming a table, it then says how many
    /// items a Scan of that table returns.
    #[test]
    fn child_open() {
        let Ok(path) = std::env::var("DYNOXIDE_TEST_CHILD_OPEN") else {
            return;
        };
        match Database::new(&path) {
            Ok(db) => {
                if let Ok(table) = std::env::var("DYNOXIDE_TEST_CHILD_SCAN") {
                    let count = db
                        .scan(serde_json::from_value(json!({"TableName": table})).unwrap())
                        .map(|r| r.count.to_string())
                        .unwrap_or_else(|e| format!("{e}"));
                    println!("\nCHILD-SCANNED: {count}");
                }
                println!("\nCHILD-OPENED");
            }
            Err(e) => println!("\nCHILD-REFUSED: {e}"),
        }
    }

    /// Open the database at `path` in a new process running this test binary,
    /// as a later run would, so nothing this process's SQLite still holds for
    /// the file can affect it.
    fn open_in_child(path: &str) -> Result<(), String> {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "actions::schema_migrations::tests::child_open",
                "--nocapture",
                "--test-threads=1",
            ])
            .env("DYNOXIDE_TEST_CHILD_OPEN", path)
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        if stdout.lines().any(|line| line == "CHILD-OPENED") {
            return Ok(());
        }
        match stdout
            .lines()
            .find_map(|line| line.strip_prefix("CHILD-REFUSED: "))
        {
            Some(message) => Err(message.to_string()),
            None => panic!(
                "the child open said neither: {stdout}\n{}",
                String::from_utf8_lossy(&output.stderr)
            ),
        }
    }

    fn page(rowids: std::ops::Range<i64>) -> Vec<i64> {
        rowids.collect()
    }

    #[test]
    fn a_page_shorter_than_a_batch_is_the_last() {
        assert_eq!(
            super::next_page_after("T", Some(1), &page(2..5), 4).unwrap(),
            None
        );
        assert_eq!(super::next_page_after("T", None, &[], 4).unwrap(), None);
    }

    #[test]
    fn a_full_page_moves_the_cursor_to_its_last_rowid() {
        assert_eq!(
            super::next_page_after("T", None, &page(1..5), 4).unwrap(),
            Some(4)
        );
        assert_eq!(
            super::next_page_after("T", Some(4), &page(5..9), 4).unwrap(),
            Some(8)
        );
    }

    /// A backend that read every rowid of a full page back wrongly could hand
    /// the same page back for ever; the walk stops instead.
    #[test]
    fn a_full_page_that_does_not_move_the_cursor_is_refused() {
        let zeroes = vec![0; 4];
        let after = super::next_page_after("T", None, &zeroes, 4)
            .unwrap()
            .unwrap();
        let message = super::next_page_after("T", Some(after), &zeroes, 4)
            .unwrap_err()
            .to_string();
        assert!(
            message.contains("a page of rows did not move past rowid 0"),
            "{message}"
        );
        assert!(super::next_page_after("T", Some(9), &page(5..9), 4).is_err());
    }

    /// A whole page of rows whose keys don't read back fills nothing, and the
    /// walk must still move past it, to the rows after it, rather than read it
    /// again or stop there.
    #[test]
    fn a_full_page_of_keys_that_do_not_read_back_is_passed_over() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let path = tmp.path().to_str().unwrap().to_string();
        {
            let db = Database::new(&path).unwrap();
            db.create_table(request(json!({
                "TableName": "Str",
                "BillingMode": "PAY_PER_REQUEST",
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}]
            })))
            .unwrap();
            for i in 0..1500 {
                db.put_item(request(json!({
                    "TableName": "Str",
                    "Item": {"pk": {"S": format!("k{i:05}")}}
                })))
                .unwrap();
            }
        }
        let conn = Connection::open(&path).unwrap();
        crate::actions::pre_19_files::store_under_old_names(&conn);
        conn.execute("UPDATE \"Str\" SET hash_prefix = ''", [])
            .unwrap();
        // The first 1000 rows in rowid order, exactly one page, get keys that
        // don't read back. Changing a row's key in place keeps its rowid.
        let first_page: Vec<i64> = conn
            .prepare("SELECT rowid FROM \"Str\" ORDER BY rowid LIMIT 1000")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(first_page.len(), 1000);
        conn.execute(
            "UPDATE \"Str\" SET pk = 'X:' || pk WHERE rowid <= ?1",
            [first_page[999]],
        )
        .unwrap();
        set_version(&conn, 11);
        drop(conn);

        drop(Database::new(&path).unwrap());
        let conn = Connection::open(&path).unwrap();
        let unfilled: Vec<String> = conn
            .prepare("SELECT pk FROM \"Str\" WHERE hash_prefix = ''")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(unfilled.len(), 1000);
        assert!(
            unfilled.iter().all(|pk| pk.starts_with("X:")),
            "{unfilled:?}"
        );
        drop(conn);
        assert_eq!(recorded(&path), current());
    }

    // --- The digest that orders rows sharing an index key

    /// The order a local index on `(pk, l)` and a global index on `(g, l)`
    /// return the six rows of table partition `tie`, by table sort key, all
    /// six sharing one key in each index. Recorded on DynamoDB by Query in
    /// eu-west-2 and us-east-1 and in a second account in eu-west-2 on
    /// 5 November 2026.
    const LOCAL_ORDER: [&str; 6] = ["row-b", "row-a", "row-c", "row-f", "row-d", "row-e"];
    const GLOBAL_ORDER: [&str; 6] = ["row-a", "row-f", "row-b", "row-e", "row-d", "row-c"];

    /// The index tables of the tie fixture.
    const TIE_INDEXES: [(&str, &str, IndexKind); 3] = [
        ("Ties", "l-all", IndexKind::Lsi),
        ("Ties", "g-all", IndexKind::Gsi),
        ("Flat", "by-g", IndexKind::Gsi),
    ];

    /// The versions a file with index tables from before the tie digest is
    /// opened from: [`STARTING_VERSIONS`], and every version after them before
    /// the tie digest. Below schema version 13 the fixture's tables are stored
    /// under the names an earlier build gave them, and from it under the names
    /// `_tables` records.
    const VERSIONS_BEFORE_TIE_ORDER: [Option<u32>; 8] = [
        None,
        Some(5),
        Some(9),
        Some(schema::MULTI_ATTRIBUTE_KEYS),
        Some(schema::VECTOR_BILLED_SIZES),
        Some(schema::HASH_PREFIXES),
        Some(schema::PHYSICAL_NAMES),
        Some(BEFORE),
    ];

    /// The version of a file that needs only the tie digests.
    const BEFORE: u32 = schema::BEFORE_INDEX_TIE_ORDER;

    /// Create, with this build, a table with a local and a global index
    /// whose rows share index keys, a table with no sort key and a global
    /// index, and a table with no index.
    fn write_tie_fixture(path: &str) {
        let db = Database::new(path).unwrap();
        db.create_table(request(json!({
            "TableName": "Ties",
            "BillingMode": "PAY_PER_REQUEST",
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"},
                {"AttributeName": "l", "AttributeType": "S"},
                {"AttributeName": "g", "AttributeType": "S"}
            ],
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"}
            ],
            "LocalSecondaryIndexes": [{
                "IndexName": "l-all",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "l", "KeyType": "RANGE"}
                ],
                "Projection": {"ProjectionType": "ALL"}
            }],
            "GlobalSecondaryIndexes": [{
                "IndexName": "g-all",
                "KeySchema": [
                    {"AttributeName": "g", "KeyType": "HASH"},
                    {"AttributeName": "l", "KeyType": "RANGE"}
                ],
                "Projection": {"ProjectionType": "KEYS_ONLY"}
            }]
        })))
        .unwrap();
        db.create_table(request(json!({
            "TableName": "Flat",
            "BillingMode": "PAY_PER_REQUEST",
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "N"},
                {"AttributeName": "g", "AttributeType": "S"}
            ],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "GlobalSecondaryIndexes": [{
                "IndexName": "by-g",
                "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            }]
        })))
        .unwrap();
        db.create_table(request(json!({
            "TableName": "Bare",
            "BillingMode": "PAY_PER_REQUEST",
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}]
        })))
        .unwrap();

        let mut items = Vec::new();
        for sk in ["row-d", "row-f", "row-a", "row-c", "row-e", "row-b"] {
            items.push((
                "Ties",
                json!({
                    "pk": {"S": "tie"}, "sk": {"S": sk}, "l": {"S": "t"}, "g": {"S": "tie"},
                    "m": {"M": {"z": {"N": "1"}, "a": {"SS": ["y", "x"]}}}
                }),
            ));
        }
        for (sk, l) in [
            ("row-3", "b"),
            ("row-1", "a"),
            ("row-4", "c"),
            ("row-2", "b"),
        ] {
            items.push((
                "Ties",
                json!({"pk": {"S": "k"}, "sk": {"S": sk}, "l": {"S": l}, "g": {"S": "k"}}),
            ));
        }
        // In neither index.
        items.push(("Ties", json!({"pk": {"S": "k"}, "sk": {"S": "row-9"}})));
        for i in 0..9 {
            items.push((
                "Flat",
                json!({"pk": {"N": (i * 7 - 20).to_string()}, "g": {"S": "x"}, "n": {"N": "1.50"}}),
            ));
        }
        items.push(("Bare", json!({"pk": {"S": "only"}})));
        for (table, item) in items {
            db.put_item(request(json!({"TableName": table, "Item": item})))
                .unwrap();
        }
    }

    /// The SQLite table `_tables` records for `table`'s `kind` index `index`
    /// in the file at `path`.
    fn tie_index_table(
        path: &str,
        table: &str,
        index: &str,
        kind: IndexKind,
    ) -> IndexTable<'static> {
        let (physical, mapped): (Option<String>, Option<String>) = Connection::open(path)
            .unwrap()
            .query_row(
                "SELECT physical_name, index_tables FROM _tables WHERE table_name = ?1",
                [table],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        crate::storage_backend::names::index_table(
            table,
            physical.as_deref(),
            mapped.as_deref(),
            kind,
            index,
        )
        .unwrap()
        .into_owned()
    }

    /// Put the tie fixture's index tables back the way a build before the
    /// tie digest made them, keeping their rows, and its items the way such a
    /// build stored them, with the start of their key digest, and record
    /// `version`.
    fn before_tie_order(path: &str, version: Option<u32>) {
        age_key_digests(path);
        let tables: Vec<_> = TIE_INDEXES
            .iter()
            .map(|(table, index, kind)| (tie_index_table(path, table, index, *kind), *kind))
            .collect();
        let conn = Connection::open(path).unwrap();
        for (index_table, kind) in &tables {
            conn.execute_batch(&sql_builders::index_table_before_tie_order(
                index_table,
                *kind,
            ))
            .unwrap();
        }
        match version {
            Some(version) => set_version(&conn, version),
            None => {
                conn.execute("DELETE FROM _config WHERE key = 'schema_version'", [])
                    .unwrap();
            }
        }
    }

    /// How many of the tie fixture's index tables hold the tie digest.
    fn tables_with_tie_digest(path: &str) -> usize {
        let conn = Connection::open(path).unwrap();
        TIE_INDEXES
            .iter()
            .filter(|(table, index, kind)| {
                conn.query_row(
                    sql_builders::TABLE_HAS_COLUMN,
                    [
                        tie_index_table(path, table, index, *kind).name(),
                        sql_builders::INDEX_TIE_HASH_COLUMN,
                    ],
                    |r| r.get::<_, bool>(0),
                )
                .unwrap()
            })
            .count()
    }

    /// Every table and index the file holds, with the statement that made
    /// it, in name order.
    fn schema_objects(path: &str) -> Vec<(String, String, String, Option<String>)> {
        Connection::open(path)
            .unwrap()
            .prepare("SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY type, name")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }

    /// The table sort keys of the rows a Query of an index of `Ties` returns
    /// for the `tie` rows, every page of `limit` rows put together.
    fn tied(db: &Database, index: &str, forward: bool, limit: usize) -> Vec<String> {
        let condition = if index == "l-all" {
            "pk = :k AND l = :l"
        } else {
            "g = :k AND l = :l"
        };
        let mut out = Vec::new();
        let mut start: Option<serde_json::Value> = None;
        loop {
            let mut query = json!({
                "TableName": "Ties",
                "IndexName": index,
                "KeyConditionExpression": condition,
                "ExpressionAttributeValues": {":k": {"S": "tie"}, ":l": {"S": "t"}},
                "ScanIndexForward": forward,
                "Limit": limit
            });
            if let Some(start) = &start {
                query["ExclusiveStartKey"] = start.clone();
            }
            let page = db.query(request(query)).unwrap();
            for item in page.items.unwrap_or_default() {
                let item = serde_json::to_value(&item).unwrap();
                out.push(item["sk"]["S"].as_str().unwrap().to_string());
            }
            match page.last_evaluated_key {
                Some(key) => start = Some(serde_json::to_value(key).unwrap()),
                None => return out,
            }
        }
    }

    fn assert_recorded_order(db: &Database) {
        for limit in [100, 1, 4] {
            assert_eq!(
                tied(db, "l-all", true, limit),
                LOCAL_ORDER,
                "{limit} a page"
            );
            assert_eq!(
                tied(db, "g-all", true, limit),
                GLOBAL_ORDER,
                "{limit} a page"
            );
            let mut backwards = LOCAL_ORDER.to_vec();
            backwards.reverse();
            assert_eq!(tied(db, "l-all", false, limit), backwards, "{limit} a page");
            let mut backwards = GLOBAL_ORDER.to_vec();
            backwards.reverse();
            assert_eq!(tied(db, "g-all", false, limit), backwards, "{limit} a page");
        }
    }

    /// The tie fixture, stored as a file at `version` stores it: under the
    /// names an earlier build gave its tables below schema version 13. Its
    /// rows are read once that is done.
    fn fresh_tie_fixture(version: Option<u32>) -> (tempfile::NamedTempFile, String, Rows) {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let path = tmp.path().to_str().unwrap().to_string();
        write_tie_fixture(&path);
        if version.is_none_or(|version| version < schema::PHYSICAL_NAMES) {
            crate::actions::pre_19_files::store_under_old_names(&Connection::open(&path).unwrap());
        }
        let rows = rows(&path);
        (tmp, path, rows)
    }

    #[test]
    fn index_rows_from_before_the_tie_digest_gain_it_and_come_back_in_the_recorded_order() {
        for version in VERSIONS_BEFORE_TIE_ORDER {
            let (_tmp, path, fresh) = fresh_tie_fixture(version);
            let fresh_schema = schema_objects(&path);
            assert_eq!(tables_with_tie_digest(&path), TIE_INDEXES.len());
            before_tie_order(&path, version);
            assert_eq!(tables_with_tie_digest(&path), 0, "the fixture is aged");
            assert_ne!(rows(&path), fresh, "the fixture is aged");
            assert_ne!(schema_objects(&path), fresh_schema, "the fixture is aged");

            {
                let db = Database::new(&path).unwrap();
                assert_recorded_order(&db);
            }
            assert_eq!(recorded(&path), current(), "from {version:?}");
            assert_eq!(tables_with_tie_digest(&path), TIE_INDEXES.len());
            // Every row of every index table is there with the digest a
            // fresh write of its item stores, every other column as it was,
            // and the base tables are as they were.
            assert_eq!(rows(&path), fresh, "from {version:?}");
            // The tables and indexes are the ones a fresh file has, made by
            // the same statements, with nothing left over.
            assert_eq!(schema_objects(&path), fresh_schema, "from {version:?}");
        }
    }

    /// Every row of an index table, as `(partition_hash, item_json)`.
    fn index_partition_hashes(path: &str, index_table: &IndexTable<'_>) -> Vec<(String, Item)> {
        Connection::open(path)
            .unwrap()
            .prepare(&format!(
                "SELECT partition_hash, item_json FROM \"{}\"",
                index_table.escaped()
            ))
            .unwrap()
            .query_map([], |r| {
                let json: String = r.get(1)?;
                Ok((r.get(0)?, serde_json::from_str(&json).unwrap()))
            })
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }

    #[test]
    fn index_rows_an_earlier_release_wrote_gain_the_digest_of_their_partition_key() {
        use crate::actions::pre_19_files::{OldTable, request, write_pre_19_file};
        use crate::types::AttributeValue;
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let path = tmp.path().to_str().unwrap().to_string();
        let items: Vec<serde_json::Value> = (0..12)
            .map(|i| {
                let h1 = ["a", "b", "c"][i % 3];
                json!({
                    "pk": {"S": format!("p{i:02}")},
                    "sk": {"S": format!("s{}", i % 3)},
                    "g": {"S": format!("g{}", i % 2)},
                    "h1": {"S": h1},
                    "h2": {"N": (i % 4).to_string()},
                    "l": {"S": format!("l{i}")}
                })
            })
            .collect();
        let table = OldTable::new(
            request(
                "Keys",
                json!({
                    "AttributeDefinitions": [
                        {"AttributeName": "pk", "AttributeType": "S"},
                        {"AttributeName": "sk", "AttributeType": "S"},
                        {"AttributeName": "g", "AttributeType": "S"},
                        {"AttributeName": "h1", "AttributeType": "S"},
                        {"AttributeName": "h2", "AttributeType": "N"},
                        {"AttributeName": "l", "AttributeType": "S"}
                    ],
                    "KeySchema": [
                        {"AttributeName": "pk", "KeyType": "HASH"},
                        {"AttributeName": "sk", "KeyType": "RANGE"}
                    ],
                    "GlobalSecondaryIndexes": [
                        {
                            "IndexName": "by-g",
                            "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                            "Projection": {"ProjectionType": "ALL"}
                        },
                        {
                            "IndexName": "by-h",
                            "KeySchema": [
                                {"AttributeName": "h1", "KeyType": "HASH"},
                                {"AttributeName": "h2", "KeyType": "HASH"}
                            ],
                            "Projection": {"ProjectionType": "ALL"}
                        }
                    ],
                    "LocalSecondaryIndexes": [{
                        "IndexName": "by-l",
                        "KeySchema": [
                            {"AttributeName": "pk", "KeyType": "HASH"},
                            {"AttributeName": "l", "KeyType": "RANGE"}
                        ],
                        "Projection": {"ProjectionType": "ALL"}
                    }]
                }),
            ),
            items,
        );
        write_pre_19_file(&path, schema::HASH_PREFIXES, &[table]);
        drop(Database::new(&path).unwrap());

        // Each index's partition key attributes, in key schema order.
        let indexes: [(&str, IndexKind, &[&str]); 3] = [
            ("by-g", IndexKind::Gsi, &["g"]),
            ("by-h", IndexKind::Gsi, &["h1", "h2"]),
            ("by-l", IndexKind::Lsi, &["pk"]),
        ];
        let mut checked = 0;
        for (index, kind, attrs) in indexes {
            let rows = index_partition_hashes(&path, &tie_index_table(&path, "Keys", index, kind));
            assert_eq!(rows.len(), 12, "{index}");
            for (partition_hash, item) in rows {
                let values: Vec<&AttributeValue> = attrs.iter().map(|a| &item[*a]).collect();
                assert_eq!(
                    partition_hash,
                    crate::storage::partition_key_digest(&values),
                    "{index}: {item:?}"
                );
                checked += 1;
            }
        }
        assert_eq!(checked, 36);
    }

    #[test]
    fn index_tables_with_the_tie_digest_and_not_the_partition_digest_are_copied_again() {
        let (_tmp, path, fresh) = fresh_tie_fixture(Some(schema::INDEX_TIE_ORDER));
        let fresh_schema = schema_objects(&path);
        let conn = Connection::open(&path).unwrap();
        for (table, index, kind) in TIE_INDEXES {
            let index_table = tie_index_table(&path, table, index, kind);
            // The index a Scan reads the table by is made again without the
            // column, so the copy must drop it and make it anew.
            conn.execute_batch(&format!(
                "DROP INDEX \"{0}::scan_order\";
                 ALTER TABLE \"{0}\" DROP COLUMN partition_hash;
                 CREATE INDEX \"{0}::scan_order\" ON \"{0}\" (tie_hash);",
                index_table.escaped()
            ))
            .unwrap();
        }
        set_version(&conn, schema::INDEX_TIE_ORDER);
        drop(conn);
        assert_ne!(rows(&path), fresh, "the fixture is aged");
        assert_ne!(schema_objects(&path), fresh_schema, "the fixture is aged");
        {
            let db = Database::new(&path).unwrap();
            assert_recorded_order(&db);
        }
        assert_eq!(rows(&path), fresh);
        assert_eq!(schema_objects(&path), fresh_schema);
    }

    #[test]
    fn a_second_open_after_the_tie_digest_step_changes_nothing() {
        let (_tmp, path, _) = fresh_tie_fixture(Some(BEFORE));
        before_tie_order(&path, Some(BEFORE));
        drop(Database::new(&path).unwrap());
        let once = rows(&path);
        let schema_once = schema_objects(&path);

        // Count every row written to or removed from an index table, and run
        // the step again: it finds every table already holding the digest.
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch("CREATE TABLE probe (n INTEGER)")
            .unwrap();
        for (table, index, kind) in TIE_INDEXES {
            let index_table = tie_index_table(&path, table, index, kind);
            let index_table = index_table.name();
            for event in ["INSERT", "UPDATE", "DELETE"] {
                conn.execute_batch(&format!(
                    "CREATE TRIGGER \"probe {event} {index_table}\" AFTER {event} ON \"{index_table}\"
                        BEGIN INSERT INTO probe VALUES (1); END"
                ))
                .unwrap();
            }
        }
        set_version(&conn, BEFORE);
        drop(conn);

        {
            let db = Database::new(&path).unwrap();
            assert_recorded_order(&db);
        }
        assert_eq!(recorded(&path), current());
        let conn = Connection::open(&path).unwrap();
        let writes: i64 = conn
            .query_row("SELECT COUNT(*) FROM probe", [], |r| r.get(0))
            .unwrap();
        assert_eq!(writes, 0);
        // Dropping the probe table drops nothing else: a rebuilt index table
        // would have lost its triggers, and the count above would be of
        // nothing.
        let triggers: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'trigger'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(triggers, 9);
        conn.execute_batch(
            &TIE_INDEXES
                .iter()
                .flat_map(|(table, index, kind)| {
                    let index_table = tie_index_table(&path, table, index, *kind);
                    let index_table = index_table.name();
                    ["INSERT", "UPDATE", "DELETE"]
                        .map(|event| format!("DROP TRIGGER \"probe {event} {index_table}\";"))
                })
                .collect::<String>(),
        )
        .unwrap();
        conn.execute_batch("DROP TABLE probe").unwrap();
        drop(conn);
        assert_eq!(rows(&path), once);
        assert_eq!(schema_objects(&path), schema_once);

        // An open at the current version looks too, and finds nothing.
        drop(Database::new(&path).unwrap());
        assert_eq!(rows(&path), once);
    }

    /// The version is recorded as the first index table is copied, so an open
    /// that is stopped leaves a file at this build's version with index
    /// tables still to copy. The next open copies them: which tables need it
    /// is told from the tables, not from the version.
    #[test]
    fn index_tables_left_by_a_stopped_open_are_copied_by_the_next() {
        let (_tmp, path, fresh) = fresh_tie_fixture(Some(schema::INDEX_TIE_ORDER));
        let fresh_schema = schema_objects(&path);
        let conn = Connection::open(&path).unwrap();
        for (table, index, kind) in &TIE_INDEXES[1..] {
            conn.execute_batch(&sql_builders::index_table_before_tie_order(
                &tie_index_table(&path, table, index, *kind),
                *kind,
            ))
            .unwrap();
        }
        drop(conn);
        assert_eq!(recorded(&path), current());
        assert_eq!(tables_with_tie_digest(&path), 1);

        {
            let db = Database::new(&path).unwrap();
            assert_recorded_order(&db);
        }
        assert_eq!(recorded(&path), current());
        assert_eq!(tables_with_tie_digest(&path), TIE_INDEXES.len());
        assert_eq!(rows(&path), fresh);
        assert_eq!(schema_objects(&path), fresh_schema);
    }

    /// Such a file open read-only is refused as one from before the digest
    /// is, and left as it is.
    #[cfg(unix)]
    #[test]
    fn a_read_only_file_left_by_a_stopped_open_is_refused_as_it_is() {
        let (_tmp, path, _) = fresh_tie_fixture(Some(schema::INDEX_TIE_ORDER));
        Connection::open(&path)
            .unwrap()
            .execute_batch(&sql_builders::index_table_before_tie_order(
                &tie_index_table(&path, "Flat", "by-g", IndexKind::Gsi),
                IndexKind::Gsi,
            ))
            .unwrap();
        set_mode(&path, 0o444);
        let before = std::fs::read(&path).unwrap();

        let message = match Database::new(&path) {
            Ok(_) => panic!("a read-only file with an index to change opened"),
            Err(e) => e.to_string(),
        };
        assert!(
            message.contains(&schema::read_only_needs_index_tie_order(&[
                "Flat".to_string()
            ])),
            "{message}"
        );
        assert_eq!(std::fs::read(&path).unwrap(), before);
        assert_eq!(recorded(&path), current());
        assert_eq!(tables_with_tie_digest(&path), 2);
        tidy_read_only(&path);
    }

    /// The step to schema version 10 remakes a multi-attribute GSI's table as
    /// this build makes one, so a file can hold index tables of both kinds.
    /// Only the ones without the digest are touched.
    #[test]
    fn only_the_index_tables_without_the_tie_digest_are_changed() {
        let (_tmp, path, fresh) = fresh_tie_fixture(Some(12));
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(&sql_builders::index_table_before_tie_order(
            &IndexTable::pre_19("Ties", IndexKind::Lsi, "l-all"),
            IndexKind::Lsi,
        ))
        .unwrap();
        conn.execute_batch(
            "CREATE TABLE probe (n INTEGER);
             CREATE TRIGGER \"probe g-all\" AFTER INSERT ON \"Ties::gsi::g-all\"
                BEGIN INSERT INTO probe VALUES (1); END;",
        )
        .unwrap();
        set_version(&conn, BEFORE);
        drop(conn);
        assert_eq!(tables_with_tie_digest(&path), 2);

        {
            let db = Database::new(&path).unwrap();
            assert_recorded_order(&db);
        }
        assert_eq!(tables_with_tie_digest(&path), 3);
        let conn = Connection::open(&path).unwrap();
        let writes: i64 = conn
            .query_row("SELECT COUNT(*) FROM probe", [], |r| r.get(0))
            .unwrap();
        assert_eq!(writes, 0, "the global index already held the digest");
        conn.execute_batch("DROP TRIGGER \"probe g-all\"; DROP TABLE probe")
            .unwrap();
        drop(conn);
        assert_eq!(rows(&path), fresh);
    }

    /// CreateTable lists an index before making its table and DeleteTable
    /// drops the table before unlisting it, neither in a transaction, so a
    /// file can list an index whose table is gone. The step leaves it gone.
    /// From a file below schema version 13, the step to it makes the index
    /// again from the base table, so the file here is at schema version 14.
    #[test]
    fn an_index_table_that_is_missing_is_not_made() {
        let version = Some(BEFORE);
        let (_tmp, path, _) = fresh_tie_fixture(version);
        let missing = tie_index_table(&path, "Ties", "g-all", IndexKind::Gsi);
        let flat: String = Connection::open(&path)
            .unwrap()
            .query_row(
                "SELECT physical_name FROM _tables WHERE table_name = 'Flat'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        before_tie_order(&path, version);
        Connection::open(&path)
            .unwrap()
            .execute_batch(&format!(
                "DROP TABLE \"{}\"; DROP TABLE \"{flat}\"",
                missing.name()
            ))
            .unwrap();

        {
            let db = Database::new(&path).unwrap();
            assert_eq!(tied(&db, "l-all", true, 100), LOCAL_ORDER);
        }
        assert_eq!(recorded(&path), current());
        // The local index, and the index of the table whose own data table
        // is gone: its rows need only their own key columns.
        assert_eq!(tables_with_tie_digest(&path), 2);
        let names: Vec<String> = schema_objects(&path)
            .into_iter()
            .map(|(_, name, _, _)| name)
            .collect();
        assert!(
            !names.iter().any(|n| n.starts_with(missing.name())),
            "{names:?}"
        );
        assert!(
            !names.iter().any(|n| n.contains("before_tie_order")),
            "{names:?}"
        );
    }

    /// The five columns an index table had before the digest, for every row,
    /// in base key order.
    fn index_rows(path: &str, table: &str, index: &str, kind: IndexKind) -> Vec<[String; 5]> {
        let (columns, order) = match kind {
            IndexKind::Gsi => (
                "gsi_pk, gsi_sk, table_pk, table_sk, item_json",
                "table_pk, table_sk",
            ),
            IndexKind::Lsi => ("pk, sk, base_pk, base_sk, item_json", "base_pk, base_sk"),
            IndexKind::Vector => unreachable!("a vector index has no tie digest"),
        };
        let index_table = tie_index_table(path, table, index, kind);
        let index_table = index_table.name();
        Connection::open(path)
            .unwrap()
            .prepare(&format!(
                "SELECT {columns} FROM \"{index_table}\" ORDER BY {order}"
            ))
            .unwrap()
            .query_map([], |r| {
                Ok([r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?])
            })
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }

    /// The copy reads an index table 1,000 rows at a time. Every row of a
    /// table several pages long is carried over, a row whose base key doesn't
    /// read back among them, and each gets the digest a fresh write stores.
    #[test]
    fn an_index_table_larger_than_one_batch_is_carried_over_whole() {
        for (count, kind) in [
            (2_500, IndexKind::Lsi),
            (2_000, IndexKind::Gsi),
            (1_000, IndexKind::Lsi),
        ] {
            let tmp = tempfile::NamedTempFile::new().unwrap();
            let path = tmp.path().to_str().unwrap().to_string();
            write_tie_fixture(&path);
            {
                let db = Database::new(&path).unwrap();
                for i in 0..count - 6 {
                    db.put_item(request(json!({
                        "TableName": "Ties",
                        "Item": {
                            "pk": {"S": "tie"}, "sk": {"S": format!("more-{i:05}")},
                            "l": {"S": "t"}, "g": {"S": "tie"}
                        }
                    })))
                    .unwrap();
                }
            }
            crate::actions::pre_19_files::store_under_old_names(&Connection::open(&path).unwrap());
            let fresh = rows(&path);
            let index = if kind == IndexKind::Lsi {
                "l-all"
            } else {
                "g-all"
            };
            let before_rows = index_rows(&path, "Ties", index, kind);
            let tied = before_rows.iter().filter(|row| row[2] == "S:tie").count();
            assert_eq!(tied, count, "the table's size is the one under test");
            before_tie_order(&path, Some(BEFORE));
            // Rows whose base key doesn't read back, at the start, across a
            // page boundary and at the end of the old table.
            let conn = Connection::open(&path).unwrap();
            let base_sk = match kind {
                IndexKind::Gsi => "table_sk",
                IndexKind::Lsi => "base_sk",
                IndexKind::Vector => unreachable!("a vector index has no tie digest"),
            };
            let index_table = IndexTable::pre_19("Ties", kind, index);
            let index_table = index_table.name();
            conn.execute(
                &format!(
                    "UPDATE \"{index_table}\" SET {base_sk} = 'X:' || {base_sk}
                        WHERE rowid IN (1, 999, 1000, 1001, (SELECT MAX(rowid) FROM \"{index_table}\"))"
                ),
                [],
            )
            .unwrap();
            drop(conn);
            let aged = index_rows(&path, "Ties", index, kind);
            assert_eq!(
                aged.iter().filter(|row| row[3].starts_with("X:")).count(),
                5
            );

            drop(Database::new(&path).unwrap());
            assert_eq!(recorded(&path), current());
            assert_eq!(
                index_rows(&path, "Ties", index, kind),
                aged,
                "{count} rows of a {kind:?}: every row, every column it had"
            );
            // With the unreadable keys put back, the file is the fresh one
            // but for those five rows' digests.
            let conn = Connection::open(&path).unwrap();
            conn.execute(
                &format!(
                    "UPDATE \"{index_table}\" SET {base_sk} = substr({base_sk}, 3)
                        WHERE {base_sk} LIKE 'X:%'"
                ),
                [],
            )
            .unwrap();
            drop(conn);
            let now = rows(&path);
            let differing: usize = now
                .iter()
                .zip(&fresh)
                .map(|((_, now), (_, fresh))| now.iter().filter(|row| !fresh.contains(row)).count())
                .sum();
            assert_eq!(now.len(), fresh.len());
            assert_eq!(differing, 5, "{count} rows of a {kind:?}");
        }
    }

    /// Write `key_schema` for `table` straight into `_tables`, as damage to
    /// the file would.
    fn damage_key_schema(path: &str, table: &str) {
        let changed = Connection::open(path)
            .unwrap()
            .execute(
                "UPDATE _tables SET key_schema = 'x' WHERE table_name = ?1",
                [table],
            )
            .unwrap();
        assert_eq!(changed, 1);
    }

    /// An open with no index table to copy reads no table's metadata, so
    /// metadata it can't read leaves the rest of the file to be used.
    #[test]
    fn an_up_to_date_file_with_one_unreadable_table_opens() {
        let (_tmp, path, _) = fresh_tie_fixture(Some(schema::INDEX_TIE_ORDER));
        assert_eq!(recorded(&path), current());
        damage_key_schema(&path, "Flat");

        let db = Database::new(&path).unwrap();
        assert_recorded_order(&db);
    }

    /// An open that copies index tables passes over a table whose metadata
    /// it can't read, leaving its indexes as they are, and copies the rest.
    #[test]
    fn a_table_whose_metadata_cannot_be_read_is_passed_over_by_the_upgrade() {
        let (_tmp, path, _) = fresh_tie_fixture(Some(BEFORE));
        before_tie_order(&path, Some(BEFORE));
        damage_key_schema(&path, "Flat");

        {
            let db = Database::new(&path).unwrap();
            assert_recorded_order(&db);
        }
        assert_eq!(recorded(&path), current());
        let flat = tie_index_table(&path, "Flat", "by-g", IndexKind::Gsi);
        let old: bool = Connection::open(&path)
            .unwrap()
            .query_row(
                sql_builders::TABLE_HAS_COLUMN,
                [flat.name(), sql_builders::INDEX_TIE_HASH_COLUMN],
                |r| r.get::<_, bool>(0).map(|has| !has),
            )
            .unwrap();
        assert!(old, "the unreadable table's index is left as it was");
        assert_eq!(tables_with_tie_digest(&path), TIE_INDEXES.len() - 1);

        // Once the metadata reads again, the next open copies that index too.
        Connection::open(&path)
            .unwrap()
            .execute(
                "UPDATE _tables SET key_schema = ?1 WHERE table_name = 'Flat'",
                [r#"[{"AttributeName":"pk","KeyType":"HASH"}]"#],
            )
            .unwrap();
        drop(Database::new(&path).unwrap());
        assert_eq!(tables_with_tie_digest(&path), TIE_INDEXES.len());
        assert_eq!(recorded(&path), current());
    }

    /// A read-only open refuses a file only for an index a writable open
    /// would copy: one whose table's metadata can't be read is left as it is
    /// by both, so the file opens.
    #[cfg(unix)]
    #[test]
    fn a_read_only_file_whose_only_old_index_would_be_passed_over_opens() {
        let (_tmp, path, _) = fresh_tie_fixture(Some(schema::INDEX_TIE_ORDER));
        Connection::open(&path)
            .unwrap()
            .execute_batch(&sql_builders::index_table_before_tie_order(
                &tie_index_table(&path, "Flat", "by-g", IndexKind::Gsi),
                IndexKind::Gsi,
            ))
            .unwrap();
        damage_key_schema(&path, "Flat");
        set_mode(&path, 0o444);
        let before = std::fs::read(&path).unwrap();

        {
            let db = Database::new(&path).unwrap();
            assert_recorded_order(&db);
        }
        assert_eq!(std::fs::read(&path).unwrap(), before);
        tidy_read_only(&path);
    }

    #[cfg(unix)]
    #[test]
    fn a_read_only_file_with_an_index_before_the_tie_digest_is_refused_as_it_is() {
        let (_tmp, path, _) = fresh_tie_fixture(Some(BEFORE));
        before_tie_order(&path, Some(BEFORE));
        set_mode(&path, 0o444);
        let before = std::fs::read(&path).unwrap();

        let message = match Database::new(&path) {
            Ok(_) => panic!("a read-only file with an index to change opened"),
            Err(e) => e.to_string(),
        };
        assert!(
            message.contains(&schema::read_only_needs_index_tie_order(&[
                "Flat".to_string(),
                "Ties".to_string()
            ])),
            "{message}"
        );
        assert_eq!(std::fs::read(&path).unwrap(), before);
        assert_eq!(recorded(&path), Some(BEFORE.to_string()));
        assert_eq!(tables_with_tie_digest(&path), 0);

        // Doing what the refusal says brings the file up to date.
        let message = open_in_child(&path).unwrap_err();
        make_writable(&path, message.contains("-wal and -shm"));
        assert_eq!(open_in_child(&path), Ok(()));
        assert_eq!(recorded(&path), current());
        assert_eq!(tables_with_tie_digest(&path), TIE_INDEXES.len());
        tidy_read_only(&path);
    }

    /// A read-only file from before the digest with no index table to change, because
    /// it has none or because each already holds the digest, opens as it is.
    #[cfg(unix)]
    #[test]
    fn a_read_only_file_with_no_index_to_change_opens_as_it_is() {
        let (_tmp, path, _) = fresh_tie_fixture(Some(BEFORE));
        set_version(&Connection::open(&path).unwrap(), BEFORE);
        set_mode(&path, 0o444);
        let before = std::fs::read(&path).unwrap();

        {
            let db = Database::new(&path).unwrap();
            assert_recorded_order(&db);
        }
        assert_eq!(std::fs::read(&path).unwrap(), before);
        assert_eq!(recorded(&path), Some(BEFORE.to_string()));
        tidy_read_only(&path);

        let tmp = tempfile::NamedTempFile::new().unwrap();
        let path = tmp.path().to_str().unwrap().to_string();
        {
            let db = Database::new(&path).unwrap();
            db.create_table(request(json!({
                "TableName": "Bare",
                "BillingMode": "PAY_PER_REQUEST",
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}]
            })))
            .unwrap();
        }
        set_version(&Connection::open(&path).unwrap(), BEFORE);
        set_mode(&path, 0o444);
        let before = std::fs::read(&path).unwrap();
        drop(Database::new(&path).unwrap());
        assert_eq!(std::fs::read(&path).unwrap(), before);
        assert_eq!(recorded(&path), Some(BEFORE.to_string()));
        tidy_read_only(&path);
    }
}

#[cfg(test)]
mod physical_name_tests {
    use super::PhysicalNames;
    use crate::Database;
    use crate::actions::pre_19_files::pre_19_index_name;
    use crate::actions::pre_19_files::{
        OldTable, assert_physical_names_hold, contents, index_tables, recorded, request,
        schema_without_tables, sqlite_tables, stored_names, table_rows, tables_before_13,
        write_pre_19_file,
    };
    use crate::storage::Storage;
    use crate::storage_backend::schema;
    use crate::storage_backend::sql_builders::{
        IndexKind, SCHEMA_VERSION, encoded_index_name, encoded_table_name,
    };
    use rusqlite::Connection;
    use serde_json::{Value, json};

    const FIXTURE_DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures");

    fn temp_path() -> (tempfile::TempDir, String) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db").to_str().unwrap().to_string();
        (dir, path)
    }

    fn current() -> Option<String> {
        Some(SCHEMA_VERSION.to_string())
    }

    fn get(db: &Database, table: &str, key: Value) -> Option<Value> {
        let response = db
            .get_item(serde_json::from_value(json!({"TableName": table, "Key": key})).unwrap())
            .unwrap();
        serde_json::to_value(response).unwrap().get("Item").cloned()
    }

    /// What the physical name step would do to the file at `path`, looked at
    /// without writing, as an open finds it.
    fn dry_run(path: &str) -> PhysicalNames {
        let storage = Storage::unmigrated(path).unwrap();
        pollster::block_on(super::record_physical_names(&storage, false)).unwrap()
    }

    /// A table with a sort key, a GSI, an LSI and a vector index, and items in
    /// all of them.
    fn indexed_table(name: &str) -> OldTable {
        let request = json!({
            "TableName": name,
            "BillingMode": "PAY_PER_REQUEST",
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"},
                {"AttributeName": "g", "AttributeType": "S"},
                {"AttributeName": "l", "AttributeType": "S"}
            ],
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"}
            ],
            "GlobalSecondaryIndexes": [{
                "IndexName": "byG",
                "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            }],
            "LocalSecondaryIndexes": [{
                "IndexName": "byL",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "l", "KeyType": "RANGE"}
                ],
                "Projection": {"ProjectionType": "KEYS_ONLY"}
            }],
            "VectorIndexes": [{
                "IndexName": "vix",
                "VectorAttribute": {"AttributeName": "embedding"},
                "Dimensions": 3,
                "DistanceFunction": "COSINE",
                "Projection": {"ProjectionType": "ALL"}
            }]
        });
        let items = (0..12)
            .map(|i| {
                json!({
                    "pk": {"S": format!("p{}", i % 3)},
                    "sk": {"S": format!("s{i:02}")},
                    "g": {"S": format!("g{}", i % 4)},
                    "l": {"S": format!("l{}", 11 - i)},
                    "embedding": {"L": [{"N": "1"}, {"N": i.to_string()}, {"N": "0"}]}
                })
            })
            .collect();
        OldTable::new(request, items)
    }

    /// A table with only a partition key, and `count` items.
    fn plain_table(name: &str, count: usize) -> OldTable {
        let items = (0..count)
            .map(|i| json!({"pk": {"S": format!("k{i}")}, "v": {"S": format!("{name} {i}")}}))
            .collect();
        OldTable::new(request(name, json!({})), items)
    }

    /// A table with a GSI on `g` named `index`, and items in it.
    fn gsi_table(name: &str, index: &str) -> OldTable {
        let request = request(
            name,
            json!({
                "AttributeDefinitions": [
                    {"AttributeName": "pk", "AttributeType": "S"},
                    {"AttributeName": "g", "AttributeType": "S"}
                ],
                "GlobalSecondaryIndexes": [{
                    "IndexName": index,
                    "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                    "Projection": {"ProjectionType": "ALL"}
                }]
            }),
        );
        let items = (0..6)
            .map(|i| json!({"pk": {"S": format!("k{i}")}, "g": {"S": format!("g{}", i % 2)}}))
            .collect();
        OldTable::new(request, items)
    }

    fn row_count(path: &str, table: &str) -> usize {
        table_rows(&Connection::open(path).unwrap(), table).len()
    }

    #[test]
    fn the_schema_6_fixture_reaches_13_and_reads_back() {
        let (_dir, path) = temp_path();
        std::fs::copy(format!("{FIXTURE_DIR}/option-a-unencrypted.db"), &path).unwrap();
        assert_eq!(recorded(&path).as_deref(), Some("6"));

        let db = Database::new(&path).unwrap();
        let item = get(&db, "Users", json!({"pk": {"S": "user#1"}})).unwrap();
        assert_eq!(item["name"]["S"], "Alice");
        drop(db);
        assert_eq!(recorded(&path), current());
        assert_eq!(stored_names(&path, "Users"), (None, None));
        assert_eq!(assert_physical_names_hold(&path), 1);
    }

    #[cfg(feature = "_has-encryption")]
    #[test]
    fn the_encrypted_schema_6_fixture_reaches_13_and_reads_back() {
        const KEY: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";
        let (_dir, path) = temp_path();
        std::fs::copy(format!("{FIXTURE_DIR}/option-a-encrypted.db"), &path).unwrap();

        let db = Database::new_encrypted(&path, KEY).unwrap();
        let item = get(&db, "Users", json!({"pk": {"S": "user#1"}})).unwrap();
        assert_eq!(item["name"]["S"], "Alice");
        drop(db);
        let conn = Connection::open(&path).unwrap();
        conn.pragma_update(None, "key", format!("x'{KEY}'"))
            .unwrap();
        let (version, physical): (String, Option<String>) = conn
            .query_row(
                "SELECT (SELECT value FROM _config WHERE key = 'schema_version'), \
                 (SELECT physical_name FROM _tables WHERE table_name = 'Users')",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(Some(version), current());
        assert_eq!(physical, None);
    }

    /// A file from before schema version 10 runs every step: the native ones,
    /// the GSI rebuild, the vector size recount and the hash prefix fill, all
    /// on its tables' own names, then reaches 13 with nothing renamed.
    #[test]
    fn a_file_below_10_runs_every_step_to_13() {
        for version in [5, 9] {
            let (_dir, path) = temp_path();
            let multi = OldTable::new(
                json!({
                    "TableName": "Multi",
                    "BillingMode": "PAY_PER_REQUEST",
                    "AttributeDefinitions": [
                        {"AttributeName": "pk", "AttributeType": "S"},
                        {"AttributeName": "h", "AttributeType": "S"},
                        {"AttributeName": "a", "AttributeType": "S"},
                        {"AttributeName": "b", "AttributeType": "S"}
                    ],
                    "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                    "GlobalSecondaryIndexes": [{
                        "IndexName": "gsi",
                        "KeySchema": [
                            {"AttributeName": "h", "KeyType": "HASH"},
                            {"AttributeName": "a", "KeyType": "RANGE"},
                            {"AttributeName": "b", "KeyType": "RANGE"}
                        ],
                        "Projection": {"ProjectionType": "ALL"}
                    }]
                }),
                (0..8)
                    .map(|i| {
                        json!({
                            "pk": {"S": format!("k{i}")},
                            "h": {"S": "h"},
                            "a": {"S": format!("a{}", i % 2)},
                            "b": {"S": format!("b{i}")}
                        })
                    })
                    .collect(),
            );
            write_pre_19_file(
                &path,
                version,
                &[multi, indexed_table("Vec"), plain_table("Plain", 5)],
            );
            let written = contents(&path);
            // Put back what an earlier build left: no hash prefixes, the
            // multi-attribute GSI keyed on its first attributes (here, empty),
            // and number-rule sizes for the vector table's items.
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                "UPDATE \"Multi\" SET hash_prefix = '';
                 UPDATE \"Plain\" SET hash_prefix = '';
                 UPDATE \"Vec\" SET hash_prefix = '', item_size = 1;
                 DELETE FROM \"Multi::gsi::gsi\";",
            )
            .unwrap();
            drop(conn);
            assert_ne!(contents(&path), written);

            drop(Database::new(&path).unwrap());
            assert_eq!(contents(&path), written, "from {version}");
            assert_eq!(recorded(&path), current(), "from {version}");
            for table in ["Multi", "Vec", "Plain"] {
                assert_eq!(stored_names(&path, table), (None, None), "{table}");
            }
            assert_eq!(assert_physical_names_hold(&path), 7);
        }
    }

    /// A healthy file at schema version 12 gains the two columns and nothing
    /// else: every table keeps its own name and every index its old one.
    #[test]
    fn a_healthy_schema_12_file_keeps_every_name_and_every_row() {
        let (_dir, path) = temp_path();
        let mut streamed = plain_table("Streamed", 4);
        streamed.request["StreamSpecification"] =
            json!({"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"});
        write_pre_19_file(
            &path,
            12,
            &[indexed_table("Indexed"), streamed, plain_table("Empty", 0)],
        );
        let conn = Connection::open(&path).unwrap();
        let shard = crate::streams::shard_id("Streamed");
        conn.execute_batch(&format!(
            "UPDATE _tables SET ttl_attribute = 'expires', ttl_enabled = 1, \
                 tags = '[{{\"Key\":\"team\",\"Value\":\"core\"}}]' \
                 WHERE table_name = 'Streamed';
             INSERT INTO _stream_records (table_name, event_name, keys_json, new_image, \
                 sequence_number, shard_id, created_at, event_id) VALUES \
                 ('Streamed', 'INSERT', '{{\"pk\":{{\"S\":\"k0\"}}}}', '{{\"pk\":{{\"S\":\"k0\"}}}}', \
                  '000000000000000000001', '{shard}', 1700000000, 'e1'), \
                 ('Streamed', 'INSERT', '{{\"pk\":{{\"S\":\"k1\"}}}}', '{{\"pk\":{{\"S\":\"k1\"}}}}', \
                  '000000000000000000002', '{shard}', 1700000001, 'e2');"
        ))
        .unwrap();
        drop(conn);
        let schema = schema_without_tables(&path);
        let rows = contents(&path);
        let tables = tables_before_13(&path);

        assert_eq!(
            dry_run(&path),
            PhysicalNames {
                rows_checked: 3,
                rows_kept: 3,
                ..PhysicalNames::default()
            }
        );

        let db = Database::new(&path).unwrap();
        assert_eq!(
            get(
                &db,
                "Indexed",
                json!({"pk": {"S": "p1"}, "sk": {"S": "s04"}})
            )
            .unwrap()["g"]["S"],
            "g0"
        );
        assert!(get(&db, "Streamed", json!({"pk": {"S": "k3"}})).is_some());
        let ttl = db
            .describe_time_to_live(
                serde_json::from_value(json!({"TableName": "Streamed"})).unwrap(),
            )
            .unwrap();
        assert_eq!(
            serde_json::to_value(ttl).unwrap()["TimeToLiveDescription"]["AttributeName"],
            "expires"
        );
        fn request<T: serde::de::DeserializeOwned>(value: Value) -> T {
            serde_json::from_value(value).unwrap()
        }
        let described = serde_json::to_value(
            db.describe_table(request(json!({"TableName": "Streamed"})))
                .unwrap(),
        )
        .unwrap();
        let tags = serde_json::to_value(
            db.list_tags_of_resource(request(
                json!({"ResourceArn": described["Table"]["TableArn"]}),
            ))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(tags["Tags"], json!([{"Key": "team", "Value": "core"}]));
        let stream_arn = described["Table"]["LatestStreamArn"].clone();
        let stream = serde_json::to_value(
            db.describe_stream(request(json!({"StreamArn": stream_arn})))
                .unwrap(),
        )
        .unwrap();
        let shard_id = stream["StreamDescription"]["Shards"][0]["ShardId"].clone();
        let iterator = serde_json::to_value(
            db.get_shard_iterator(request(json!({
                "StreamArn": stream_arn,
                "ShardId": shard_id,
                "ShardIteratorType": "TRIM_HORIZON"
            })))
            .unwrap(),
        )
        .unwrap()["ShardIterator"]
            .clone();
        // An iterator a build before 1.9.0 handed out for the same shard.
        let from_before =
            crate::actions::get_shard_iterator::encode_shard_iterator("Streamed", &shard, 0);
        for iterator in [iterator, json!(from_before)] {
            let records = serde_json::to_value(
                db.get_records(request(json!({"ShardIterator": iterator})))
                    .unwrap(),
            )
            .unwrap();
            let keys: Vec<_> = records["Records"]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| {
                    r["dynamodb"]["Keys"]["pk"]["S"]
                        .as_str()
                        .unwrap()
                        .to_string()
                })
                .collect();
            assert_eq!(keys, ["k0", "k1"]);
        }
        drop(db);

        assert_eq!(recorded(&path), current());
        assert_eq!(schema_without_tables(&path), schema);
        assert_eq!(contents(&path), rows);
        assert_eq!(tables_before_13(&path), tables);
        for table in ["Indexed", "Streamed", "Empty"] {
            assert_eq!(stored_names(&path, table), (None, None), "{table}");
        }
        assert_eq!(assert_physical_names_hold(&path), 6);
    }

    /// Rows a CreateTable before 1.8.1 left under the names of Dynoxide's own
    /// tables, or one SQLite keeps for itself, get names of their own and
    /// empty tables; the tables whose names they took are left as they were.
    #[test]
    fn rows_named_after_own_tables_get_tables_of_their_own() {
        own_table_rows_from(12);
    }

    /// The same from versions whose steps before 13 would otherwise reach
    /// Dynoxide's own tables through those rows: filling hash prefixes (below
    /// 12), rebuilding multi-attribute GSIs (below 10) and the native steps
    /// that add columns to every listed table (below 6, and below 2).
    #[test]
    fn rows_named_after_own_tables_are_left_alone_by_every_earlier_step() {
        for version in [11, 9, 5, 1] {
            own_table_rows_from(version);
        }
    }

    /// The column names and types of `table`.
    fn table_info(conn: &Connection, table: &str) -> Vec<(String, String)> {
        conn.prepare(&format!("PRAGMA table_info(\"{table}\")"))
            .unwrap()
            .query_map([], |r| Ok((r.get(1)?, r.get(2)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }

    fn own_table_rows_from(version: u32) {
        let (_dir, path) = temp_path();
        let mut real = plain_table("Real", 3);
        real.request["StreamSpecification"] = json!({"StreamEnabled": true});
        let ghosts = ["_config", "_stream_records", "sqlite_sequence"];
        let mut tables = vec![real];
        tables.extend(ghosts.iter().map(|name| {
            let mut ghost = plain_table(name, 0);
            // A multi-attribute GSI, which the step for files below 10
            // rebuilds from the table's items.
            ghost.request["AttributeDefinitions"] = json!([
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "a", "AttributeType": "S"},
                {"AttributeName": "b", "AttributeType": "S"}
            ]);
            ghost.request["GlobalSecondaryIndexes"] = json!([{
                "IndexName": "byTwo",
                "KeySchema": [
                    {"AttributeName": "a", "KeyType": "HASH"},
                    {"AttributeName": "b", "KeyType": "HASH"}
                ],
                "Projection": {"ProjectionType": "ALL"}
            }]);
            // A vector index, whose billed sizes the step for files below 11
            // recounts.
            ghost.request["VectorIndexes"] = json!([{
                "IndexName": "vix",
                "VectorAttribute": {"AttributeName": "embedding"},
                "Dimensions": 3,
                "DistanceFunction": "COSINE",
                "Projection": {"ProjectionType": "ALL"}
            }]);
            ghost
        }));
        write_pre_19_file(&path, version, &tables);
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            "INSERT INTO _stream_records (table_name, event_name, keys_json, sequence_number, \
                 shard_id, created_at) \
                 VALUES ('Real', 'INSERT', '{}', '000000000000000000001', 'shardId-1', 1)",
        )
        .unwrap();
        let config_before = table_rows(&conn, "_config");
        let shapes_before: Vec<_> = ghosts.iter().map(|t| table_info(&conn, t)).collect();
        drop(conn);
        let rows = contents(&path);

        if version == 12 {
            assert_eq!(
                dry_run(&path),
                PhysicalNames {
                    rows_checked: 4,
                    rows_kept: 1,
                    rows_given_names: 3,
                    tables_created: 9,
                    ..PhysicalNames::default()
                }
            );
        }

        let db = Database::new(&path).unwrap_or_else(|e| panic!("version {version}: {e}"));
        assert!(get(&db, "Real", json!({"pk": {"S": "k2"}})).is_some());
        for ghost in ghosts {
            let items = db
                .scan(serde_json::from_value(json!({"TableName": ghost})).unwrap())
                .unwrap()
                .items
                .unwrap_or_default();
            assert!(items.is_empty(), "version {version}: {ghost}");
        }
        drop(db);

        assert_eq!(recorded(&path), current());
        let conn = Connection::open(&path).unwrap();
        let shapes_after: Vec<_> = ghosts.iter().map(|t| table_info(&conn, t)).collect();
        // The step to schema version 18 adds one column to the stream
        // records, and changes nothing else in these tables.
        let mut shapes_expected = shapes_before.clone();
        shapes_expected[1].push(("created_at_ms".to_string(), "INTEGER".to_string()));
        assert_eq!(shapes_after, shapes_expected, "version {version}");
        let config_after: Vec<_> = table_rows(&conn, "_config");
        assert_eq!(config_after.len(), config_before.len(), "version {version}");
        assert_eq!(
            table_rows(&conn, "_stream_records"),
            rows_of(&rows, "_stream_records"),
            "version {version}"
        );
        assert_eq!(
            table_rows(&conn, "sqlite_sequence"),
            rows_of(&rows, "sqlite_sequence"),
            "version {version}"
        );
        drop(conn);
        assert_eq!(stored_names(&path, "Real"), (None, None));
        for ghost in ghosts {
            let physical = encoded_table_name(ghost);
            assert_eq!(stored_names(&path, ghost).0, Some(physical.clone()));
            assert_eq!(
                index_tables(&path, ghost),
                [
                    (
                        "gsi:byTwo".to_string(),
                        encoded_index_name(ghost, IndexKind::Gsi, "byTwo")
                    ),
                    (
                        "vector:vix".to_string(),
                        encoded_index_name(ghost, IndexKind::Vector, "vix")
                    )
                ]
                .into()
            );
            assert_eq!(row_count(&path, &physical), 0, "{ghost}");
        }
        assert_eq!(assert_physical_names_hold(&path), 10);
    }

    /// Two processes open the same schema 12 file at once, in rollback
    /// journal mode, so one takes the write lock for step 13 while the other
    /// waits for it or finds the step done. Both opens succeed, and the file
    /// ends at 13 with every row and name as one open alone leaves them.
    #[test]
    fn two_processes_opening_a_schema_12_file_at_once_both_succeed() {
        const TWINS: usize = 100;
        for round in 0..10 {
            let (_dir, path) = temp_path();
            // Enough case-only twins that step 13 takes long enough for the
            // second open to read the file before the first commits.
            let mut tables = vec![
                gsi_table("Users", "byG"),
                plain_table("users", 0),
                plain_table("Orders", 4),
            ];
            for i in 0..TWINS {
                tables.push(plain_table(&format!("Twin{i}"), 1));
                tables.push(plain_table(&format!("twin{i}"), 0));
            }
            write_pre_19_file(&path, 12, &tables);
            let conn = Connection::open(&path).unwrap();
            let mode: String = conn
                .query_row("PRAGMA journal_mode = DELETE", [], |r| r.get(0))
                .unwrap();
            assert_eq!(mode, "delete");
            drop(conn);
            let rows = contents(&path);

            let children: Vec<_> = (0..2)
                .map(|_| {
                    std::process::Command::new(std::env::current_exe().unwrap())
                        .args([
                            "--exact",
                            "actions::schema_migrations::tests::child_open",
                            "--nocapture",
                            "--test-threads=1",
                        ])
                        .env("DYNOXIDE_TEST_CHILD_OPEN", &path)
                        .env("DYNOXIDE_TEST_CHILD_SCAN", "users")
                        .stdout(std::process::Stdio::piped())
                        .stderr(std::process::Stdio::piped())
                        .spawn()
                        .unwrap()
                })
                .collect();
            for child in children {
                let output = child.wait_with_output().unwrap();
                let stdout = String::from_utf8_lossy(&output.stdout);
                assert!(
                    stdout.lines().any(|line| line == "CHILD-OPENED"),
                    "round {round}: {stdout}\n{}",
                    String::from_utf8_lossy(&output.stderr)
                );
                // `users` has no items of its own, whichever open ran the step.
                assert!(
                    stdout.lines().any(|line| line == "CHILD-SCANNED: 0"),
                    "round {round}: {stdout}"
                );
            }

            assert_eq!(recorded(&path), current(), "round {round}");
            let conn = Connection::open(&path).unwrap();
            for table in [
                "Users",
                "Orders",
                pre_19_index_name("Users", IndexKind::Gsi, "byG").as_str(),
            ] {
                assert_eq!(table_rows(&conn, table), rows_of(&rows, table), "{table}");
            }
            drop(conn);
            assert_eq!(
                stored_names(&path, "users").0,
                Some(encoded_table_name("users"))
            );
            assert_eq!(
                assert_physical_names_hold(&path),
                4 + 2 * TWINS,
                "round {round}"
            );
        }
    }

    /// The column names of `_tables`.
    fn tables_columns(path: &str) -> Vec<String> {
        Connection::open(path)
            .unwrap()
            .prepare("SELECT name FROM pragma_table_info('_tables')")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }

    /// Step 13 failing while it rebuilds an index leaves the file as schema
    /// version 12 left it: no new columns, the shared table still there, every
    /// row as it was. The handle it failed on reads metadata as before, and
    /// the next open finishes the step.
    #[test]
    fn step_13_failing_part_way_leaves_the_file_at_12() {
        let (_dir, path) = temp_path();
        // Two GSIs whose names differ only in case, sharing one table before
        // 1.9.0, so step 13 rebuilds both into tables of their own.
        let mut users = gsi_table("Users", "byG");
        users.request["GlobalSecondaryIndexes"]
            .as_array_mut()
            .unwrap()
            .push(json!({
                "IndexName": "BYG",
                "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "KEYS_ONLY"}
            }));
        write_pre_19_file(&path, 12, &[users, plain_table("Orders", 2)]);
        let shared = pre_19_index_name("Users", IndexKind::Gsi, "byG");
        let rows = contents(&path);
        let columns = tables_columns(&path);
        assert!(!columns.iter().any(|c| c == "physical_name"));

        let storage = Storage::unmigrated(&path).unwrap();
        storage.fail_gsi_insert_after(0);
        let plan = schema::open_migrations(Some(12));
        let error = pollster::block_on(super::run_open_migrations(&storage, plan)).unwrap_err();
        assert!(error.to_string().contains("injected"), "{error}");

        // The handle the step failed on still reads `_tables` as it is.
        let meta = storage.get_table_metadata("Users").unwrap().unwrap();
        assert_eq!(meta.physical_name, None);
        assert_eq!(meta.index_tables, None);
        drop(storage);

        assert_eq!(recorded(&path).as_deref(), Some("12"));
        assert_eq!(tables_columns(&path), columns);
        assert_eq!(contents(&path), rows);
        assert!(sqlite_tables(&path).contains(&shared));

        let db = Database::new(&path).unwrap();
        for index in ["byG", "BYG"] {
            let items = db
                .query(
                    serde_json::from_value(json!({
                        "TableName": "Users",
                        "IndexName": index,
                        "KeyConditionExpression": "g = :g",
                        "ExpressionAttributeValues": {":g": {"S": "g0"}}
                    }))
                    .unwrap(),
                )
                .unwrap()
                .items
                .unwrap();
            assert_eq!(items.len(), 3, "{index}");
        }
        drop(db);
        assert_eq!(recorded(&path), current());
        assert!(!sqlite_tables(&path).contains(&shared));
        assert_eq!(index_tables(&path, "Users").len(), 2);
        assert_eq!(assert_physical_names_hold(&path), 4);
    }

    fn rows_of(
        rows: &[(String, Vec<Vec<rusqlite::types::Value>>)],
        table: &str,
    ) -> Vec<Vec<rusqlite::types::Value>> {
        rows.iter()
            .find(|(name, _)| name == table)
            .map(|(_, rows)| rows.clone())
            .unwrap_or_else(|| panic!("no table {table}"))
    }

    /// A `users` row CreateTable left beside `Users` before 1.8.1, without a
    /// table of its own: `Users` keeps its name and every item, and `users`
    /// gets a name of its own, with empty data and index tables.
    #[test]
    fn a_half_created_row_beside_its_case_twin_gets_tables_of_its_own() {
        let (_dir, path) = temp_path();
        write_pre_19_file(
            &path,
            12,
            &[gsi_table("Users", "byG"), gsi_table("users", "byG")],
        );
        // The half-created table's writes went to `Users`, and are its now.
        let users = contents(&path);
        assert!(!sqlite_tables(&path).contains("users"));

        assert_eq!(
            dry_run(&path),
            PhysicalNames {
                rows_checked: 2,
                rows_kept: 1,
                rows_given_names: 1,
                tables_created: 2,
                ..PhysicalNames::default()
            }
        );
        drop(Database::new(&path).unwrap());

        assert_eq!(recorded(&path), current());
        assert_eq!(stored_names(&path, "Users"), (None, None));
        let physical = encoded_table_name("users");
        let index = encoded_index_name("users", IndexKind::Gsi, "byG");
        assert_eq!(
            stored_names(&path, "users").0.as_deref(),
            Some(physical.as_str())
        );
        assert_eq!(
            index_tables(&path, "users"),
            [("gsi:byG".to_string(), index.clone())].into()
        );
        assert_eq!(row_count(&path, &physical), 0);
        assert_eq!(row_count(&path, &index), 0);
        let conn = Connection::open(&path).unwrap();
        for table in ["Users", "Users::gsi::byG"] {
            assert_eq!(table_rows(&conn, table), rows_of(&users, table), "{table}");
        }
        drop(conn);
        assert_eq!(assert_physical_names_hold(&path), 4);
    }

    /// An index table that is missing while its base table holds items gets a
    /// name of its own and is rebuilt from the base table, for each kind.
    #[test]
    fn a_missing_index_table_is_rebuilt_under_a_name_of_its_own() {
        for kind in IndexKind::ALL {
            let (_dir, path) = temp_path();
            write_pre_19_file(&path, 12, &[indexed_table("Tbl")]);
            let index = match kind {
                IndexKind::Gsi => "byG",
                IndexKind::Lsi => "byL",
                IndexKind::Vector => "vix",
            };
            let old = pre_19_index_name("Tbl", kind, index);
            let conn = Connection::open(&path).unwrap();
            let entries = table_rows(&conn, &old);
            assert_eq!(entries.len(), 12, "{old}");
            conn.execute_batch(&format!("DROP TABLE \"{old}\""))
                .unwrap();
            drop(conn);

            assert_eq!(
                dry_run(&path),
                PhysicalNames {
                    rows_checked: 1,
                    rows_kept: 1,
                    indexes_given_names: 1,
                    tables_created: 1,
                    ..PhysicalNames::default()
                },
                "{old}"
            );
            drop(Database::new(&path).unwrap());

            let new = encoded_index_name("Tbl", kind, index);
            assert_eq!(stored_names(&path, "Tbl").0, None);
            assert_eq!(
                index_tables(&path, "Tbl"),
                [(format!("{}:{index}", kind.as_str()), new.clone())].into()
            );
            assert_eq!(
                table_rows(&Connection::open(&path).unwrap(), &new),
                entries,
                "{new}"
            );
            assert!(!sqlite_tables(&path).contains(&old));
            assert_eq!(assert_physical_names_hold(&path), 4);
        }
    }

    /// Two GSIs whose names differ only in case shared one table before
    /// 1.8.1, their entries mixed. Each gets a table of its own holding only
    /// its own entries, and the shared table goes.
    #[test]
    fn case_only_gsis_that_shared_a_table_each_get_their_own() {
        let definitions = |second: &str| {
            json!({
                "AttributeDefinitions": [
                    {"AttributeName": "pk", "AttributeType": "S"},
                    {"AttributeName": "g", "AttributeType": "S"},
                    {"AttributeName": "h", "AttributeType": "S"}
                ],
                "GlobalSecondaryIndexes": [
                    {
                        "IndexName": "byG",
                        "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                        "Projection": {"ProjectionType": "ALL"}
                    },
                    {
                        "IndexName": second,
                        "KeySchema": [{"AttributeName": "h", "KeyType": "HASH"}],
                        "Projection": {"ProjectionType": "KEYS_ONLY"}
                    }
                ]
            })
        };
        let items: Vec<Value> = (0..6)
            .map(|i| {
                json!({
                    "pk": {"S": format!("k{i}")},
                    "g": {"S": format!("g{}", i % 2)},
                    "h": {"S": format!("h{}", i % 3)}
                })
            })
            .collect();
        // What each index holds when the two have tables of their own.
        let (_apart_dir, apart) = temp_path();
        write_pre_19_file(
            &apart,
            12,
            &[OldTable::new(
                request("Tbl", definitions("other")),
                items.clone(),
            )],
        );
        let conn = Connection::open(&apart).unwrap();
        let by_g = table_rows(&conn, "Tbl::gsi::byG");
        let by_h = table_rows(&conn, "Tbl::gsi::other");
        drop(conn);

        let (_dir, path) = temp_path();
        write_pre_19_file(
            &path,
            12,
            &[OldTable::new(request("Tbl", definitions("BYG")), items)],
        );
        assert_eq!(row_count(&path, "Tbl::gsi::byG"), by_g.len() + by_h.len());

        assert_eq!(
            dry_run(&path),
            PhysicalNames {
                rows_checked: 1,
                rows_kept: 1,
                indexes_given_names: 2,
                tables_created: 2,
                tables_dropped: 1,
                ..PhysicalNames::default()
            }
        );
        drop(Database::new(&path).unwrap());

        let conn = Connection::open(&path).unwrap();
        assert_eq!(
            table_rows(&conn, &encoded_index_name("Tbl", IndexKind::Gsi, "byG")),
            by_g
        );
        assert_eq!(
            table_rows(&conn, &encoded_index_name("Tbl", IndexKind::Gsi, "BYG")),
            by_h
        );
        drop(conn);
        assert!(!sqlite_tables(&path).contains("Tbl::gsi::byG"));
        assert_eq!(index_tables(&path, "Tbl").len(), 2);
        assert_eq!(assert_physical_names_hold(&path), 3);
    }

    /// An SQLite table no `_tables` row owns is left as it was.
    #[test]
    fn an_orphan_table_is_left_as_it_was() {
        let (_dir, path) = temp_path();
        write_pre_19_file(&path, 12, &[plain_table("Kept", 2)]);
        Connection::open(&path)
            .unwrap()
            .execute_batch(
                "CREATE TABLE \"orphan\" (x TEXT); INSERT INTO \"orphan\" VALUES ('left');
                 CREATE TABLE \"Gone::gsi::byG\" (x TEXT); INSERT INTO \"Gone::gsi::byG\" VALUES ('left');",
            )
            .unwrap();
        let schema = schema_without_tables(&path);
        let rows = contents(&path);

        drop(Database::new(&path).unwrap());
        assert_eq!(recorded(&path), current());
        assert_eq!(schema_without_tables(&path), schema);
        assert_eq!(contents(&path), rows);
        assert_eq!(assert_physical_names_hold(&path), 1);
    }

    #[cfg(unix)]
    fn set_mode(path: &str, mode: u32) {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    }

    #[cfg(unix)]
    fn tidy_read_only(path: &str) {
        set_mode(path, 0o644);
        for suffix in ["-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{path}{suffix}"));
        }
    }

    /// A healthy file below 13 opened read-only is read as it is. Its index
    /// tables already hold the tie digest, since a read-only file whose
    /// index tables lack it is refused.
    #[cfg(unix)]
    #[test]
    fn a_read_only_healthy_file_below_13_opens_as_it_is() {
        let (_dir, path) = temp_path();
        crate::actions::pre_19_files::write_pre_19_file_with_tie_digests(
            &path,
            12,
            &[
                indexed_table("Indexed"),
                plain_table("Plain", 3),
                plain_table("Empty", 0),
            ],
        );
        set_mode(&path, 0o444);
        let before = std::fs::read(&path).unwrap();

        {
            let db = Database::new(&path).unwrap();
            assert!(
                get(
                    &db,
                    "Indexed",
                    json!({"pk": {"S": "p0"}, "sk": {"S": "s00"}})
                )
                .is_some()
            );
            assert!(get(&db, "Plain", json!({"pk": {"S": "k2"}})).is_some());
            for (table, count) in [("Indexed", 12), ("Plain", 3), ("Empty", 0)] {
                let scanned = db
                    .scan(serde_json::from_value(json!({"TableName": table})).unwrap())
                    .unwrap();
                assert_eq!(scanned.count, count, "{table}");
            }
            let queried = db
                .query(
                    serde_json::from_value(json!({
                        "TableName": "Indexed",
                        "IndexName": "byG",
                        "KeyConditionExpression": "g = :g",
                        "ExpressionAttributeValues": {":g": {"S": "g1"}}
                    }))
                    .unwrap(),
                )
                .unwrap();
            assert_eq!(queried.count, 3);
        }
        assert_eq!(std::fs::read(&path).unwrap(), before);
        assert_eq!(recorded(&path).as_deref(), Some("12"));
        tidy_read_only(&path);
    }

    /// A damaged file below 13 opened read-only is refused, and left as it is.
    #[cfg(unix)]
    #[test]
    fn a_read_only_damaged_file_below_13_is_refused_as_it_is() {
        let (_dir, path) = temp_path();
        write_pre_19_file(
            &path,
            12,
            &[plain_table("Users", 2), plain_table("users", 0)],
        );
        set_mode(&path, 0o444);
        let before = std::fs::read(&path).unwrap();

        let message = match Database::new(&path) {
            Ok(_) => panic!("a read-only damaged file opened"),
            Err(e) => e.to_string(),
        };
        assert!(
            message.contains(&schema::read_only_needs_physical_names()),
            "{message}"
        );
        assert_eq!(std::fs::read(&path).unwrap(), before);
        assert_eq!(recorded(&path).as_deref(), Some("12"));
        tidy_read_only(&path);
    }

    /// Builds from 1.3.0 to 1.8.x refuse a file recorded past 12, so they
    /// refuse a file this build has opened; a file recorded past this build's
    /// version is refused here the same way, and left as it was.
    #[test]
    fn a_file_recorded_past_this_build_is_refused_as_it_is() {
        const { assert!(schema::PHYSICAL_NAMES > schema::HASH_PREFIXES) };
        let (_dir, path) = temp_path();
        write_pre_19_file(&path, 12, &[plain_table("Users", 2)]);
        drop(Database::new(&path).unwrap());
        assert_eq!(recorded(&path), current());
        let newer = SCHEMA_VERSION + 1;
        Connection::open(&path)
            .unwrap()
            .execute(
                "UPDATE _config SET value = ?1 WHERE key = 'schema_version'",
                [newer.to_string()],
            )
            .unwrap();
        let before = std::fs::read(&path).unwrap();

        let message = match Database::new(&path) {
            Ok(_) => panic!("a newer file opened"),
            Err(e) => e.to_string(),
        };
        assert!(
            message.contains(&schema::newer_than_this_build(newer)),
            "{message}"
        );
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }

    /// How long the first open of the file at `path` by this build takes,
    /// printed, and checked against the npm launcher's 10 s start timeout
    /// with room to spare.
    fn open_well_inside_the_launcher_timeout(path: &str, what: &str) -> Database {
        let started = std::time::Instant::now();
        let db = Database::new(path).unwrap();
        let took = started.elapsed();
        println!("{what}: the first open took {took:?}");
        assert!(took < std::time::Duration::from_secs(3), "{what}: {took:?}");
        assert_eq!(recorded(path), current());
        db
    }

    /// A file with 2,000,000 items in a table with a GSI. Slow to write, so
    /// run by hand: `cargo test --release --lib -- --ignored --nocapture
    /// first_open_of`.
    #[test]
    #[ignore = "writes a large file; run by hand with --release"]
    fn first_open_of_a_file_with_two_million_items_is_quick() {
        const ITEMS: i64 = 2_000_000;
        let (_dir, path) = temp_path();
        let mut table = gsi_table("Big", "byG");
        table.items.truncate(1);
        write_pre_19_file(&path, 12, &[table]);
        {
            let conn = Connection::open(&path).unwrap();
            let gsi = pre_19_index_name("Big", IndexKind::Gsi, "byG");
            let (item_json, size, prefix): (String, i64, String) = conn
                .query_row(
                    "SELECT item_json, item_size, hash_prefix FROM \"Big\"",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .unwrap();
            conn.execute_batch("BEGIN").unwrap();
            conn.execute(
                "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ?1)
                 INSERT INTO \"Big\" (pk, sk, item_json, item_size, hash_prefix)
                 SELECT 'S:m' || i, '', ?2, ?3, ?4 FROM n",
                rusqlite::params![ITEMS - 1, item_json, size, prefix],
            )
            .unwrap();
            conn.execute(
                &format!(
                    "INSERT INTO \"{gsi}\" (gsi_pk, gsi_sk, table_pk, table_sk, item_json)
                     SELECT 'S:g0', '', pk, '', item_json FROM \"Big\" WHERE pk LIKE 'S:m%'"
                ),
                [],
            )
            .unwrap();
            conn.execute_batch("COMMIT").unwrap();
        }
        assert_eq!(row_count(&path, "Big"), ITEMS as usize);

        let db = open_well_inside_the_launcher_timeout(&path, "2,000,000 items");
        assert!(get(&db, "Big", json!({"pk": {"S": "k0"}})).is_some());
        assert_eq!(stored_names(&path, "Big"), (None, None));
    }

    /// A file with 2,000 tables, each with a GSI and items in it.
    #[test]
    #[ignore = "writes a large file; run by hand with --release"]
    fn first_open_of_a_file_with_two_thousand_tables_is_quick() {
        const TABLES: usize = 2_000;
        let (_dir, path) = temp_path();
        let tables: Vec<OldTable> = (0..TABLES)
            .map(|i| gsi_table(&format!("Table{i:04}"), "byG"))
            .collect();
        write_pre_19_file(&path, 12, &tables);

        let db = open_well_inside_the_launcher_timeout(&path, "2,000 tables");
        assert_eq!(
            db.list_tables(serde_json::from_value(json!({})).unwrap())
                .unwrap()
                .table_names
                .len(),
            100
        );
        assert!(get(&db, "Table1999", json!({"pk": {"S": "k5"}})).is_some());
        drop(db);
        assert_eq!(assert_physical_names_hold(&path), TABLES * 2);
    }
}

/// The rule for schema steps from the restore journal's version on: a step
/// that copies a data table into a new one and drops the old one leaves
/// every table with recovery on with its journal triggers.
#[cfg(all(test, any(feature = "native-sqlite", feature = "_has-encryption")))]
mod journal_trigger_tests {
    use super::*;
    use crate::Database;
    use crate::actions::continuous_backups;
    use crate::actions::helpers::with_write_transaction;
    use crate::storage::Storage;
    use crate::storage_backend::sql_builders::SCHEMA_VERSION;
    use pollster::block_on;
    use rusqlite::Connection;
    use serde_json::json;

    fn temp_path() -> (tempfile::TempDir, String) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("steps.db").to_str().unwrap().to_string();
        (dir, path)
    }

    /// Three tables, each with recovery on: one plain, one with a global and a
    /// local index, and one whose name another table's differs from only in
    /// case.
    const TABLES: [&str; 4] = ["Plain", "Indexed", "users", "Users"];

    fn make_tables(db: &Database) {
        for name in TABLES {
            let mut table = json!({
                "TableName": name,
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "sk", "KeyType": "RANGE"}
                ],
                "AttributeDefinitions": [
                    {"AttributeName": "pk", "AttributeType": "S"},
                    {"AttributeName": "sk", "AttributeType": "S"}
                ],
                "BillingMode": "PAY_PER_REQUEST"
            });
            if name == "Indexed" {
                table["AttributeDefinitions"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!({"AttributeName": "g", "AttributeType": "S"}));
                table["GlobalSecondaryIndexes"] = json!([{
                    "IndexName": "byG",
                    "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                    "Projection": {"ProjectionType": "ALL"}
                }]);
                table["LocalSecondaryIndexes"] = json!([{
                    "IndexName": "byL",
                    "KeySchema": [
                        {"AttributeName": "pk", "KeyType": "HASH"},
                        {"AttributeName": "g", "KeyType": "RANGE"}
                    ],
                    "Projection": {"ProjectionType": "KEYS_ONLY"}
                }]);
            }
            db.create_table(serde_json::from_value(table).unwrap())
                .unwrap();
            db.put_item(
                serde_json::from_value(json!({
                    "TableName": name,
                    "Item": {"pk": {"S": "a"}, "sk": {"S": "1"}, "g": {"S": "x"}}
                }))
                .unwrap(),
            )
            .unwrap();
        }
        db.with_storage(|side| {
            for name in TABLES {
                let meta = side.get_table_metadata(name)?.unwrap();
                block_on(with_write_transaction(side, async {
                    continuous_backups::turn_on(side, &meta, 35).await
                }))?;
            }
            Ok(())
        })
        .unwrap();
    }

    /// The tables of `TABLES` whose data table lacks either journal trigger.
    fn missing_triggers(side: &Storage) -> Vec<&'static str> {
        TABLES
            .into_iter()
            .filter(|name| {
                let meta = side.get_table_metadata(name).unwrap().unwrap();
                side.journal_triggers_on(meta.data_table()).unwrap() < 2
            })
            .collect()
    }

    fn journal_rows(side: &Storage) -> i64 {
        side.conn()
            .query_row(
                "SELECT COUNT(*) FROM \"_dynoxide::restore_journal\"",
                [],
                |r| r.get(0),
            )
            .unwrap()
    }

    /// Copy `table`'s data table into a new one and drop the old, keeping its
    /// name, as a schema step that rebuilds a data table would.
    fn copy_and_drop(side: &Storage, table: &str) {
        let data = side
            .get_table_metadata(table)
            .unwrap()
            .unwrap()
            .data_table()
            .escaped();
        side.conn()
            .execute_batch(&format!(
                "ALTER TABLE \"{data}\" RENAME TO \"{data}::old\";
                 CREATE TABLE \"{data}\" AS SELECT * FROM \"{data}::old\";
                 DROP TABLE \"{data}::old\";"
            ))
            .unwrap();
    }

    /// A step run as every step from the journal's version on is run puts
    /// back the triggers of a table it copied and dropped, before its version
    /// is recorded. The check this relies on sees the triggers go.
    #[test]
    fn a_step_that_copies_and_drops_a_data_table_puts_its_triggers_back() {
        let db = Database::memory().unwrap();
        make_tables(&db);
        db.with_storage(|side| {
            assert!(missing_triggers(side).is_empty());
            // What a step that forgets them would leave.
            side.begin_transaction()?;
            copy_and_drop(side, "Plain");
            assert_eq!(missing_triggers(side), ["Plain"]);
            side.rollback()?;

            block_on(migrate_step(side, SCHEMA_VERSION + 1, || async {
                copy_and_drop(side, "Plain");
                copy_and_drop(side, "Users");
                Ok(())
            }))?;
            assert!(
                missing_triggers(side).is_empty(),
                "{:?}",
                missing_triggers(side)
            );
            let before = journal_rows(side);
            let meta = side.get_table_metadata("Plain")?.unwrap();
            side.delete_item(meta.data_table(), "S:a", "S:1")?;
            assert_eq!(journal_rows(side), before + 1);
            Ok(())
        })
        .unwrap();
    }

    /// Every journal trigger in the database, by the table it is on.
    fn journal_triggers(side: &Storage) -> Vec<(String, String)> {
        let mut stmt = side
            .conn()
            .prepare(
                "SELECT tbl_name, name FROM sqlite_master WHERE type = 'trigger' \
                 AND name LIKE '%::journal::%' ORDER BY tbl_name, name",
            )
            .unwrap();
        stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .map(|row| row.unwrap())
            .collect()
    }

    /// A step that renames a data table, which keeps the triggers SQLite
    /// moves with it under their old names, leaves the table with its two
    /// triggers and no others once the step is done: one row a write, and
    /// none once recovery is turned off.
    #[test]
    fn a_step_that_renames_a_data_table_leaves_it_two_journal_triggers() {
        let db = Database::memory().unwrap();
        make_tables(&db);
        db.with_storage(|side| {
            let before = journal_triggers(side).len();
            assert_eq!(before, 2 * TABLES.len());
            block_on(migrate_step(side, SCHEMA_VERSION + 1, || async {
                let data = side
                    .get_table_metadata("Plain")?
                    .unwrap()
                    .data_table()
                    .name()
                    .to_string();
                let moved = format!("{data}::moved");
                side.conn()
                    .execute_batch(&format!("ALTER TABLE \"{data}\" RENAME TO \"{moved}\";"))?;
                side.conn().execute(
                    "UPDATE _tables SET physical_name = ?1 WHERE table_name = 'Plain'",
                    [&moved],
                )?;
                side.forget_metadata();
                Ok(())
            }))?;
            let meta = side.get_table_metadata("Plain")?.unwrap();
            assert!(meta.data_table().name().ends_with("::moved"));
            let triggers = journal_triggers(side);
            assert_eq!(triggers.len(), before, "{triggers:?}");
            assert_eq!(
                side.journal_triggers_on(meta.data_table())?,
                2,
                "{triggers:?}"
            );

            let rows = journal_rows(side);
            side.delete_item(meta.data_table(), "S:a", "S:1")?;
            assert_eq!(journal_rows(side), rows + 1);

            block_on(with_write_transaction(side, async {
                continuous_backups::turn_off(side, &meta).await
            }))?;
            side.put_item(meta.data_table(), "S:b", "S:1", "{}", 2)?;
            assert_eq!(journal_rows(side), 0);
            Ok(())
        })
        .unwrap();
    }

    /// Every step an open runs leaves every table with recovery on with its
    /// triggers: a file at this version with its recorded version set back to
    /// each earlier one opens with them all in place, and journals a write.
    #[test]
    fn every_open_step_leaves_the_journal_triggers_in_place() {
        let (_dir, path) = temp_path();
        make_tables(&Database::new(&path).unwrap());
        for version in 1..SCHEMA_VERSION {
            Connection::open(&path)
                .unwrap()
                .execute(
                    "UPDATE _config SET value = ?1 WHERE key = 'schema_version'",
                    [version.to_string()],
                )
                .unwrap();
            let db = Database::new(&path).unwrap();
            db.with_storage(|side| {
                assert_eq!(
                    side.recorded_schema_version()?,
                    Some(SCHEMA_VERSION),
                    "from {version}"
                );
                assert!(
                    missing_triggers(side).is_empty(),
                    "from {version}: {:?}",
                    missing_triggers(side)
                );
                let before = journal_rows(side);
                let meta = side.get_table_metadata("Indexed")?.unwrap();
                side.delete_item(meta.data_table(), "S:a", "S:1")?;
                assert_eq!(journal_rows(side), before + 1, "from {version}");
                Ok(())
            })
            .unwrap();
            db.put_item(
                serde_json::from_value(json!({
                    "TableName": "Indexed",
                    "Item": {"pk": {"S": "a"}, "sk": {"S": "1"}, "g": {"S": "x"}}
                }))
                .unwrap(),
            )
            .unwrap();
        }
    }
}
