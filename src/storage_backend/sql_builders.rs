//! Backend-neutral SQL builders: the single source of truth for the SQL that
//! every storage backend issues.
//!
//! Each builder returns the SQL string plus a `Vec<SqlParam>` of bound
//! parameters. The native rusqlite backend binds `SqlParam` through its
//! [`rusqlite::ToSql`] impl; the wasm SQLite backend converts each
//! `SqlParam` to a JS value for the bridge. Keeping the SQL here, rather than
//! inside a backend, guarantees both backends issue identical statements: a
//! query fixed on one is fixed for both, so the two backends cannot silently
//! drift apart.
//!
//! Builders interpolate table names directly (SQLite cannot bind an
//! identifier), taking each as the [`DataTable`] or [`IndexTable`] a table's
//! metadata names, and bind values positionally with `?N` placeholders.
//!
//! Internal API. This module is `pub` only so both backends can share it; it is
//! `#[doc(hidden)]` and carries no stability guarantee - treat it as a private
//! contract between the rusqlite and wasm backends, not a public surface.

use crate::storage::{CreateTableMetadata, QueryParams, ScanParams};
use std::borrow::Cow;

pub use super::names::{BackupTable, DataTable, IndexKind, IndexTable};

/// One bound SQL parameter, covering the SQLite value universe and nothing
/// more.
///
/// Text and blob values are held as [`Cow`], so the common case (binding a
/// `&str` that already lives in the caller, like an item's JSON) borrows with
/// no allocation, while builders that compute an owned value (a formatted hash
/// bucket, say) still store it inline. The native backend binds straight
/// through [`rusqlite::ToSql`]; the wasm backend copies into a JS value, which
/// it must do regardless.
#[derive(Debug, Clone, PartialEq)]
pub enum SqlParam<'a> {
    /// A UTF-8 text value, bound as SQLite `TEXT`.
    Text(Cow<'a, str>),
    /// A 64-bit signed integer, bound as SQLite `INTEGER`.
    Integer(i64),
    /// A double, bound as SQLite `REAL`.
    Real(f64),
    /// A byte string, bound as SQLite `BLOB`.
    Blob(Cow<'a, [u8]>),
    /// SQL `NULL`.
    Null,
}

impl<'a> SqlParam<'a> {
    /// Text parameter. A `&str` borrows; an owned `String` is taken as-is.
    pub fn text(s: impl Into<Cow<'a, str>>) -> Self {
        SqlParam::Text(s.into())
    }

    /// `TEXT` (borrowed) when `Some`, SQL `NULL` when `None`.
    pub fn opt_text(s: Option<&'a str>) -> Self {
        match s {
            Some(v) => SqlParam::Text(Cow::Borrowed(v)),
            None => SqlParam::Null,
        }
    }

    /// `REAL` when `Some`, SQL `NULL` when `None`.
    pub fn opt_real(v: Option<f64>) -> Self {
        match v {
            Some(v) => SqlParam::Real(v),
            None => SqlParam::Null,
        }
    }
}

/// Bind `SqlParam` directly to a rusqlite statement, so the native backend can
/// pass `rusqlite::params_from_iter(params.iter())` for any builder.
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
impl rusqlite::ToSql for SqlParam<'_> {
    fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
        use rusqlite::types::{ToSqlOutput, Value, ValueRef};
        Ok(match self {
            SqlParam::Text(s) => ToSqlOutput::Borrowed(ValueRef::Text(s.as_bytes())),
            SqlParam::Integer(i) => ToSqlOutput::Owned(Value::Integer(*i)),
            SqlParam::Real(f) => ToSqlOutput::Owned(Value::Real(*f)),
            SqlParam::Blob(b) => ToSqlOutput::Borrowed(ValueRef::Blob(b)),
            SqlParam::Null => ToSqlOutput::Owned(Value::Null),
        })
    }
}

/// The standard SELECT column list for `_tables` queries.
///
/// Both metadata row-mappers decode this positionally - native
/// `Storage::row_to_metadata` and the wasm `WasmBridgeBackend::row_to_metadata` -
/// so the column order is load-bearing and the two mappers must stay in lockstep
/// with it. Append new columns at the end only: an older binary then reads a
/// database written by a newer one by simply not selecting the trailing column.
pub(crate) const TABLE_METADATA_COLUMNS: &str = "table_name, key_schema, attribute_definitions, gsi_definitions, \
     lsi_definitions, stream_enabled, stream_view_type, stream_label, ttl_attribute, ttl_enabled, \
     created_at, table_status, billing_mode, provisioned_throughput, \
     sse_specification, table_class, deletion_protection_enabled, on_demand_throughput, table_id, \
     vector_index_definitions, physical_name, index_tables";

/// [`TABLE_METADATA_COLUMNS`] for a database recorded before
/// [`PHYSICAL_NAMES`](super::schema::PHYSICAL_NAMES), whose `_tables` has no
/// `physical_name` or `index_tables` column yet: NULL stands in for both, which
/// is what every row of such a database means.
pub(crate) const TABLE_METADATA_COLUMNS_BEFORE_PHYSICAL_NAMES: &str = "table_name, key_schema, attribute_definitions, gsi_definitions, \
     lsi_definitions, stream_enabled, stream_view_type, stream_label, ttl_attribute, ttl_enabled, \
     created_at, table_status, billing_mode, provisioned_throughput, \
     sse_specification, table_class, deletion_protection_enabled, on_demand_throughput, table_id, \
     vector_index_definitions, NULL AS physical_name, NULL AS index_tables";

/// The `_tables` column list to select: [`TABLE_METADATA_COLUMNS`] when the
/// table has the `physical_name` and `index_tables` columns, and
/// [`TABLE_METADATA_COLUMNS_BEFORE_PHYSICAL_NAMES`] when it doesn't. Each
/// backend asks [`PHYSICAL_NAME_COLUMNS_EXIST`] once at open, and again once
/// the step that adds them has committed.
pub(crate) fn table_metadata_columns(physical_names: bool) -> &'static str {
    if physical_names {
        TABLE_METADATA_COLUMNS
    } else {
        TABLE_METADATA_COLUMNS_BEFORE_PHYSICAL_NAMES
    }
}

/// Whether `_tables` has both the `physical_name` and `index_tables` columns,
/// as `0` or `1`.
pub const PHYSICAL_NAME_COLUMNS_EXIST: &str = "SELECT COUNT(*) = 2 FROM pragma_table_info('_tables') \
     WHERE name IN ('physical_name', 'index_tables')";

/// Add the `physical_name` column to `_tables`. Tolerated when it is already
/// there (see [`is_duplicate_column_error`]).
pub const ADD_PHYSICAL_NAME_COLUMN: &str = "ALTER TABLE _tables ADD COLUMN physical_name TEXT";

/// Add the `index_tables` column to `_tables`. Tolerated when it is already
/// there (see [`is_duplicate_column_error`]).
pub const ADD_INDEX_TABLES_COLUMN: &str = "ALTER TABLE _tables ADD COLUMN index_tables TEXT";

/// The name of every table SQLite holds, as stored, its own included.
pub const SQLITE_TABLE_NAMES: &str = "SELECT name FROM sqlite_master WHERE type = 'table'";

// --- Physical names -------------------------------------------------------
//
// A table created before schema version 13 is stored in an SQLite table of
// its own name, and each of its indexes in `{table}::{kind}::{index}`. SQLite
// compares table names ignoring case and keeps `sqlite_` names for itself, so
// those names can clash. A name given from schema version 13 on is encoded
// instead: `t::` and the lowercase hex of the table name's UTF-8 bytes, and for
// an index the same followed by `::{kind}::` and the hex of the index name.
// Hex is injective and never holds an upper-case letter, so two encoded names
// can't be equal ignoring case, and a DynamoDB name can't hold `:`, so an
// encoded name can't equal a name from before schema version 13 or one of
// Dynoxide's own tables.

/// Append the lowercase hex of `s`'s UTF-8 bytes.
fn push_hex(out: &mut String, s: &str) {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    for byte in s.bytes() {
        out.push(DIGITS[usize::from(byte >> 4)] as char);
        out.push(DIGITS[usize::from(byte & 0xf)] as char);
    }
}

/// The encoded name of `table`'s data table: `t::{hex(table)}`.
pub fn encoded_table_name(table: &str) -> String {
    let mut out = String::with_capacity(3 + table.len() * 2);
    out.push_str("t::");
    push_hex(&mut out, table);
    out
}

/// The encoded name of an index table:
/// `t::{hex(table)}::{kind}::{hex(index)}`.
pub fn encoded_index_name(table: &str, kind: IndexKind, index: &str) -> String {
    let mut out = encoded_table_name(table);
    out.reserve(4 + kind.as_str().len() + index.len() * 2);
    out.push_str("::");
    out.push_str(kind.as_str());
    out.push_str("::");
    push_hex(&mut out, index);
    out
}

/// The key an index's table name is stored under in `index_tables`:
/// `{kind}:{index}`.
pub fn index_tables_key(kind: IndexKind, index: &str) -> String {
    format!("{}:{index}", kind.as_str())
}

/// The schema version this build writes, shared by both backends: the version
/// its last migration records. Each backend reads the recorded version on
/// open and runs the migrations it calls for (see
/// `storage_backend::schema::open_migrations`), then records this one. Every
/// place that stamps or compares the current version uses this constant.
pub const SCHEMA_VERSION: u32 = super::schema::STREAM_RECORD_ORDER;

/// Add the `vector_index_definitions` column to `_tables`.
///
/// Fresh databases get the column from [`INIT_SCHEMA`]; this ALTER upgrades
/// databases created before schema version 9. Running it against an
/// already-upgraded database fails with SQLite's duplicate-column error,
/// which callers classify with [`is_duplicate_column_error`] and tolerate;
/// every other failure must propagate.
pub const ADD_VECTOR_INDEX_DEFINITIONS_COLUMN: &str =
    "ALTER TABLE _tables ADD COLUMN vector_index_definitions TEXT";

/// The column the ALTER above adds, for a caller checking whether it is needed.
pub const VECTOR_INDEX_DEFINITIONS_COLUMN: &str = "vector_index_definitions";

/// Column names of `_tables`, for deciding whether a legacy database still
/// needs the vector column added. `PRAGMA table_info` returns the name second,
/// so this selects it alone and keeps the caller's indexing obvious.
pub const TABLES_COLUMN_NAMES: &str = "SELECT name FROM pragma_table_info('_tables')";

/// Whether a SQLite error message reports the duplicate-column failure an
/// idempotent `ALTER TABLE ... ADD COLUMN` re-run produces. This is the only
/// failure the column-adding open/migration steps tolerate: anything else is
/// a real fault and must fail the open rather than leave the column silently
/// absent.
pub fn is_duplicate_column_error(message: &str) -> bool {
    message.contains("duplicate column name")
}

/// Record the schema version if none is recorded yet (`INSERT OR IGNORE`).
/// The native open records it only on a database it is creating; the wasm open
/// records it once its migrations have run. Never downgrades a version a newer
/// build has already stamped.
pub fn init_schema_version(version: u32) -> (String, Vec<SqlParam<'static>>) {
    (
        "INSERT OR IGNORE INTO _config (key, value) VALUES ('schema_version', ?1)".to_string(),
        vec![SqlParam::text(version.to_string())],
    )
}

/// Record `version` as the schema version, replacing any recorded one. A
/// migration stamps this once it has finished, so an interrupted one runs again.
pub fn set_schema_version(version: u32) -> (String, Vec<SqlParam<'static>>) {
    (
        "INSERT OR REPLACE INTO _config (key, value) VALUES ('schema_version', ?1)".to_string(),
        vec![SqlParam::text(version.to_string())],
    )
}

/// The recorded schema version, if any.
pub const GET_SCHEMA_VERSION: &str = "SELECT value FROM _config WHERE key = 'schema_version'";

// --- Records (`_config`) --------------------------------------------------
//
// What Dynoxide keeps about a table beyond its schema (when its settings last
// changed, its contributor insights status, its resource policy, the backup
// it was restored from) is kept as one JSON value per table and kind of
// record in `_config`, under a key made from the kind and the table's name.
// The backup catalogue is kept there too, one row per backup. Every database
// has had that table since its first schema version, so a record needs no
// column and no migration: a file written before the records existed simply
// has no rows, and a read-only one opens untouched.

/// The `_config` key for `name`'s record of `kind`. A kind is a fixed word
/// with no colon, and a table name holds no colon, so no two keys collide,
/// and none collides with `schema_version`.
pub fn record_key(kind: &str, name: &str) -> String {
    debug_assert!(!kind.contains(':'), "a record kind holds no colon");
    format!("{kind}:{name}")
}

/// The stored record under `key`, if there is one. Only a text value is a
/// record: a row holding anything else, such as a BLOB put there by another
/// tool, selects nothing, so both backends read it as no record rather than
/// failing to read the column.
pub fn get_record(key: &str) -> (String, Vec<SqlParam<'static>>) {
    (
        "SELECT value FROM _config WHERE key = ?1 AND typeof(value) = 'text'".to_string(),
        vec![SqlParam::text(key.to_string())],
    )
}

/// Store a record under `key`, replacing any there.
pub fn set_record<'a>(key: &str, value: &'a str) -> (String, Vec<SqlParam<'a>>) {
    (
        "INSERT OR REPLACE INTO _config (key, value) VALUES (?1, ?2)".to_string(),
        vec![SqlParam::text(key.to_string()), SqlParam::text(value)],
    )
}

/// Remove the records under each of `keys`. Keys with no record are passed
/// over.
pub fn delete_records(keys: &[String]) -> (String, Vec<SqlParam<'static>>) {
    let marks = (1..=keys.len())
        .map(|i| format!("?{i}"))
        .collect::<Vec<_>>()
        .join(", ");
    (
        format!("DELETE FROM _config WHERE key IN ({marks})"),
        keys.iter().map(|k| SqlParam::text(k.clone())).collect(),
    )
}

/// Every record of `kind`, as `(key, value)` in key order. The keys of a
/// kind run from `kind:` up to `kind;` (the character after the colon), so
/// the listing reads a range of the key's index rather than matching a
/// pattern, and a `%` or `_` in a name means nothing to it.
pub fn list_records(kind: &str) -> (String, Vec<SqlParam<'static>>) {
    debug_assert!(!kind.contains(':'), "a record kind holds no colon");
    (
        "SELECT key, value FROM _config WHERE key >= ?1 AND key < ?2 \
         AND typeof(value) = 'text' ORDER BY key"
            .to_string(),
        vec![
            SqlParam::text(format!("{kind}:")),
            SqlParam::text(format!("{kind};")),
        ],
    )
}

// --- Backups --------------------------------------------------------------
//
// An on-demand backup keeps a copy of its table's items in an SQLite table of
// its own (see `names::BackupTable`): each item's keys and JSON as stored,
// and its size. Not its digest or its index entries: a restore writes the
// items as a write does, which works both out again.

/// Copy every item of `from` into the new backup table `backup`, in the
/// order the source stores them.
pub fn copy_into_backup(
    backup: &BackupTable,
    from: DataTable<'_>,
) -> (String, Vec<SqlParam<'static>>) {
    (
        format!(
            "CREATE TABLE \"{}\" AS SELECT pk, sk, item_json, item_size FROM \"{}\" ORDER BY rowid",
            backup.escaped(),
            from.escaped()
        ),
        Vec::new(),
    )
}

/// How many items a backup holds, and their total size.
pub fn backup_count_and_size(backup: &BackupTable) -> (String, Vec<SqlParam<'static>>) {
    (
        format!(
            "SELECT COUNT(*), COALESCE(SUM(item_size), 0) FROM \"{}\"",
            backup.escaped()
        ),
        Vec::new(),
    )
}

/// Up to `limit` of a backup's items after row `after`, in row order.
pub fn backup_items_page(
    backup: &BackupTable,
    after: i64,
    limit: usize,
) -> (String, Vec<SqlParam<'static>>) {
    (
        format!(
            "SELECT rowid, pk, sk, item_json, item_size FROM \"{}\" WHERE rowid > ?1 \
             ORDER BY rowid LIMIT ?2",
            backup.escaped()
        ),
        vec![SqlParam::Integer(after), SqlParam::Integer(limit as i64)],
    )
}

/// Drop a backup's table.
pub fn drop_backup_table(backup: &BackupTable) -> (String, Vec<SqlParam<'static>>) {
    (
        format!("DROP TABLE IF EXISTS \"{}\"", backup.escaped()),
        Vec::new(),
    )
}

/// The restore journal and its index, as [`INIT_SCHEMA`] creates them and as
/// the open that brings a file to schema version 17 creates them (see
/// [`RECREATE_RESTORE_JOURNAL`] and [`RESTORE_JOURNAL_TABLE`]).
///
/// `seq` is the row id. It is declared `INTEGER PRIMARY KEY` without
/// `AUTOINCREMENT`, so SQLite gives a new row one more than the highest row
/// id the table holds. Every row is then numbered above every row that still
/// exists, which is all the journal needs: a restore and a trim compare
/// sequence numbers only among rows they read in the same transaction, and no
/// sequence number is stored anywhere else. A number freed when the newest
/// rows are removed can be given again, which `AUTOINCREMENT` would prevent
/// at the cost of a write to `sqlite_sequence` on every row.
macro_rules! restore_journal_schema {
    () => {
        "CREATE TABLE IF NOT EXISTS \"_dynoxide::restore_journal\" (
                seq INTEGER PRIMARY KEY,
                table_id TEXT NOT NULL,
                at_ms INTEGER NOT NULL,
                pk TEXT NOT NULL,
                sk TEXT NOT NULL,
                previous TEXT,
                previous_size INTEGER
            );

            CREATE INDEX IF NOT EXISTS \"_dynoxide::restore_journal::by_table\"
                ON \"_dynoxide::restore_journal\" (table_id, seq);"
    };
}

// --- The restore journal ---------------------------------------------------
//
// With point-in-time recovery on, every insert into and delete from a table's
// data table is journalled by two triggers on it, each row holding the item's
// key, the time of the write and the item as it was before, so that a restore
// can put back the table as it was at an earlier time. The triggers sit below
// every write route, so none can miss them, and every connection sees them
// inside its write transaction, since they are part of the schema.
//
// The time comes from the SQL function `dynoxide_journal_ms()`, which both
// backends register on every connection that can write (see
// `storage_backend::journal_time`). A connection without it fails a write to
// a table with recovery on, and writes nothing, rather than going
// unjournalled.
//
// A data table is only ever written by `INSERT OR REPLACE` and `DELETE`, and
// by `UPDATE`s of its stored size and digests, which the journal doesn't
// need. A replace fires the insert trigger only: SQLite fires no delete
// trigger for the row a replace removes while `recursive_triggers` is off,
// which it is on every connection Dynoxide opens.
//
// A schema step that copies a data table into a new one and drops the old
// one drops its triggers with it. Such a step creates them again on the new
// table in its own transaction, for every table with recovery on (see
// `schema_migrations::put_back_journal_triggers`).

/// The restore journal's name. It has `::` in it, which no table name a
/// caller gives can have.
pub const RESTORE_JOURNAL_TABLE: &str = "_dynoxide::restore_journal";

/// Drop any restore journal and create it afresh. Only the step to schema
/// version 17 runs this. No released build wrote the table before that
/// version, so on a file below it the table is either the empty one an open
/// has just created or one an unreleased build left, and either is replaced.
pub const RECREATE_RESTORE_JOURNAL: &str = concat!(
    "DROP TABLE IF EXISTS \"_dynoxide::restore_journal\";\n\n",
    restore_journal_schema!()
);

/// The names of `table`'s two journal triggers, escaped: the insert trigger's,
/// then the delete trigger's.
fn journal_trigger_names(table: DataTable<'_>) -> [String; 2] {
    ["insert", "delete"]
        .map(|event| super::names::escape(&format!("{}::journal::{event}", table.name())))
}

/// Create `table`'s two journal triggers afresh, journalling its writes as
/// those of the table with the id `table_id`.
pub fn create_journal_triggers(
    table: DataTable<'_>,
    table_id: &str,
) -> (String, Vec<SqlParam<'static>>) {
    let data = table.escaped();
    let id = table_id.replace('\'', "''");
    let [insert, delete] = journal_trigger_names(table);
    (
        format!(
            "DROP TRIGGER IF EXISTS \"{insert}\";
             DROP TRIGGER IF EXISTS \"{delete}\";
             CREATE TRIGGER \"{insert}\" BEFORE INSERT ON \"{data}\" BEGIN
                 INSERT INTO \"_dynoxide::restore_journal\"
                     (table_id, at_ms, pk, sk, previous, previous_size)
                 SELECT '{id}', dynoxide_journal_ms(), NEW.pk, NEW.sk,
                     before_write.item_json, before_write.item_size
                 FROM (SELECT 1) LEFT JOIN \"{data}\" AS before_write
                     ON before_write.pk = NEW.pk AND before_write.sk = NEW.sk;
             END;
             CREATE TRIGGER \"{delete}\" BEFORE DELETE ON \"{data}\" BEGIN
                 INSERT INTO \"_dynoxide::restore_journal\"
                     (table_id, at_ms, pk, sk, previous, previous_size)
                 VALUES ('{id}', dynoxide_journal_ms(), OLD.pk, OLD.sk,
                     OLD.item_json, OLD.item_size);
             END;"
        ),
        Vec::new(),
    )
}

/// Remove every journal row for `table_id`, and drop `table`'s triggers when
/// it is given.
pub fn stop_journal(
    table: Option<DataTable<'_>>,
    table_id: &str,
) -> (String, Vec<SqlParam<'static>>) {
    let id = table_id.replace('\'', "''");
    let mut sql = format!("DELETE FROM \"_dynoxide::restore_journal\" WHERE table_id = '{id}';");
    if let Some(table) = table {
        for trigger in journal_trigger_names(table) {
            sql.push_str(&format!("\nDROP TRIGGER IF EXISTS \"{trigger}\";"));
        }
    }
    (sql, Vec::new())
}

/// The name of every journal trigger the database holds, on whichever table
/// it is on. A trigger keeps its name when SQLite renames its table, so one
/// may be named after a table that is no longer there.
pub const JOURNAL_TRIGGER_NAMES: &str = "SELECT name FROM sqlite_master WHERE type = 'trigger' \
     AND (name GLOB '*::journal::insert' OR name GLOB '*::journal::delete')";

/// Drop the trigger named `name`, as [`JOURNAL_TRIGGER_NAMES`] lists it.
pub fn drop_trigger(name: &str) -> (String, Vec<SqlParam<'static>>) {
    (
        format!("DROP TRIGGER IF EXISTS \"{}\"", super::names::escape(name)),
        Vec::new(),
    )
}

/// How many of `table`'s two journal triggers SQLite holds.
pub fn journal_triggers_on(table: DataTable<'_>) -> (String, Vec<SqlParam<'static>>) {
    let [insert, delete] =
        ["insert", "delete"].map(|event| format!("{}::journal::{event}", table.name()));
    (
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'trigger' AND tbl_name = ?1 \
         AND name IN (?2, ?3)"
            .to_string(),
        vec![
            SqlParam::text(table.name().to_string()),
            SqlParam::text(insert),
            SqlParam::text(delete),
        ],
    )
}

/// The cut for a restore of `table_id` to `at_ms`: the highest sequence
/// number of its rows stamped at or before it, `0` when there is none.
pub fn journal_cut(table_id: &str, at_ms: i64) -> (String, Vec<SqlParam<'static>>) {
    (
        "SELECT COALESCE(MAX(seq), 0) FROM \"_dynoxide::restore_journal\" \
         WHERE table_id = ?1 AND at_ms <= ?2"
            .to_string(),
        vec![
            SqlParam::text(table_id.to_string()),
            SqlParam::Integer(at_ms),
        ],
    )
}

/// The latest time stamped on `table_id`'s rows up to and including `cut`,
/// NULL when there are none: what a trim to `cut` removes.
pub fn journal_latest_up_to(table_id: &str, cut: i64) -> (String, Vec<SqlParam<'static>>) {
    (
        "SELECT MAX(at_ms) FROM \"_dynoxide::restore_journal\" \
         WHERE table_id = ?1 AND seq <= ?2"
            .to_string(),
        vec![SqlParam::text(table_id.to_string()), SqlParam::Integer(cut)],
    )
}

/// Remove `table_id`'s rows up to and including `cut`.
pub fn trim_journal(table_id: &str, cut: i64) -> (String, Vec<SqlParam<'static>>) {
    (
        "DELETE FROM \"_dynoxide::restore_journal\" WHERE table_id = ?1 AND seq <= ?2".to_string(),
        vec![SqlParam::text(table_id.to_string()), SqlParam::Integer(cut)],
    )
}

/// Up to `limit` of `table_id`'s rows after sequence number `after`, in
/// sequence order: each key, the item as it was before the change and its
/// size, NULL when the item wasn't there. A page read after the last one's
/// final sequence number continues it, each page one walk of the
/// (`table_id`, `seq`) index.
pub fn journal_rows_page(
    table_id: &str,
    after: i64,
    limit: usize,
) -> (String, Vec<SqlParam<'static>>) {
    (
        "SELECT seq, pk, sk, previous, previous_size FROM \"_dynoxide::restore_journal\" \
         WHERE table_id = ?1 AND seq > ?2 ORDER BY seq LIMIT ?3"
            .to_string(),
        vec![
            SqlParam::text(table_id.to_string()),
            SqlParam::Integer(after),
            SqlParam::Integer(limit as i64),
        ],
    )
}

/// Up to `limit` of a data table's items after row `after`, in row order, as
/// [`backup_items_page`] reads a backup's.
pub fn data_items_page(
    table: DataTable<'_>,
    after: i64,
    limit: usize,
) -> (String, Vec<SqlParam<'static>>) {
    (
        format!(
            "SELECT rowid, pk, sk, item_json, item_size FROM \"{}\" WHERE rowid > ?1 \
             ORDER BY rowid LIMIT ?2",
            table.escaped()
        ),
        vec![SqlParam::Integer(after), SqlParam::Integer(limit as i64)],
    )
}

/// Whether the database holds a table named `?1`, as `0` or `1`. An open asks
/// before it creates anything: whether there is a `_config` to read a version
/// from, and whether the database is new.
pub const TABLE_EXISTS: &str =
    "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1)";

/// The tables Dynoxide keeps for itself. A table created before schema
/// version 13 could never be stored under one of these names in any case,
/// since SQLite compares table names ignoring case. The stream history's name
/// has `::` in it, which no table name a caller gives can have, as has the
/// restore journal's.
pub const OWN_TABLES: [&str; 5] = [
    "_tables",
    "_config",
    "_stream_records",
    STREAMS_TABLE,
    RESTORE_JOURNAL_TABLE,
];

/// Whether the table named `?1` has a column named `?2`, as `0` or `1`. `0`
/// for a table that isn't there.
pub const TABLE_HAS_COLUMN: &str =
    "SELECT EXISTS (SELECT 1 FROM pragma_table_info(?1) WHERE name = ?2)";

/// The column of a GSI or LSI table that holds the digest ordering rows which
/// share an index key. An index table without it was made by a build from
/// before the digest.
pub const INDEX_TIE_HASH_COLUMN: &str = "tie_hash";

/// The column of a GSI or LSI table that holds the digest of the row's index
/// partition key, which a Scan of the index orders and places the row by.
pub const INDEX_PARTITION_HASH_COLUMN: &str = "partition_hash";

/// Whether `name` is exactly one of Dynoxide's own tables.
pub fn is_own_table(name: &str) -> bool {
    OWN_TABLES.contains(&name)
}

/// Whether `name` is one of Dynoxide's own tables or a name SQLite keeps for
/// itself, ignoring case. The open that records physical names gives a row
/// named like this an encoded name, since the SQLite table of its own name
/// can't be its own.
pub fn is_reserved_table_name(name: &str) -> bool {
    OWN_TABLES.iter().any(|own| own.eq_ignore_ascii_case(name))
        || name
            .get(..7)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("sqlite_"))
}

/// The metadata, config and stream-record tables, as [`INIT_SCHEMA`] creates
/// them, without the stream history table. Written once, as a macro, so that
/// [`METADATA_SCHEMA`] and [`INIT_SCHEMA`] can't drift apart.
macro_rules! metadata_schema {
    () => {
        "CREATE TABLE IF NOT EXISTS _config (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS _tables (
                table_name TEXT PRIMARY KEY,
                key_schema TEXT NOT NULL,
                attribute_definitions TEXT NOT NULL,
                gsi_definitions TEXT,
                lsi_definitions TEXT,
                stream_enabled INTEGER DEFAULT 0,
                stream_view_type TEXT,
                stream_label TEXT,
                ttl_attribute TEXT,
                ttl_enabled INTEGER DEFAULT 0,
                created_at INTEGER NOT NULL,
                table_status TEXT NOT NULL DEFAULT 'ACTIVE',
                billing_mode TEXT DEFAULT 'PAY_PER_REQUEST',
                provisioned_throughput TEXT,
                tags TEXT,
                sse_specification TEXT,
                table_class TEXT,
                deletion_protection_enabled INTEGER DEFAULT 0,
                on_demand_throughput TEXT,
                table_id TEXT,
                vector_index_definitions TEXT,
                physical_name TEXT,
                index_tables TEXT
            );

            CREATE TABLE IF NOT EXISTS _stream_records (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                table_name TEXT NOT NULL,
                event_name TEXT NOT NULL,
                keys_json TEXT NOT NULL,
                new_image TEXT,
                old_image TEXT,
                sequence_number TEXT NOT NULL,
                shard_id TEXT NOT NULL,
                created_at INTEGER NOT NULL,
                user_identity TEXT,
                event_id TEXT,
                created_at_ms INTEGER
            );"
    };
}

/// The index on the stream records, as [`INIT_SCHEMA`] creates it and as the
/// open that brings a file to schema version 18 creates it (see
/// [`STREAM_RECORDS_INDEX`]).
macro_rules! stream_records_index {
    () => {
        "CREATE INDEX IF NOT EXISTS \"_dynoxide::stream_records::by_table\"
                ON _stream_records (table_name, CAST(sequence_number AS INTEGER));"
    };
}

/// The stream history table and its index, as [`INIT_SCHEMA`] creates them
/// and as the open that brings a file to schema version 14 creates them (see
/// [`RECREATE_STREAM_HISTORY`] and [`STREAMS_TABLE`]).
macro_rules! stream_history_schema {
    () => {
        "CREATE TABLE IF NOT EXISTS \"_dynoxide::streams\" (
                id INTEGER PRIMARY KEY,
                table_name TEXT NOT NULL,
                label TEXT NOT NULL,
                view_type TEXT NOT NULL,
                key_schema TEXT NOT NULL,
                starts_after INTEGER NOT NULL,
                ends_at INTEGER,
                created_at INTEGER NOT NULL,
                tags TEXT,
                UNIQUE (table_name, label)
            );

            CREATE UNIQUE INDEX IF NOT EXISTS \"_dynoxide::streams::open\"
                ON \"_dynoxide::streams\" (table_name) WHERE ends_at IS NULL;"
    };
}

/// Idempotent schema bootstrap for a new database, shared by both backends:
/// the metadata, config and stream-record tables, the stream history table,
/// the restore journal and the stream records' index, at the current schema
/// version. Native `Storage::initialize` runs
/// this on a database it is creating (then layers WAL, custom functions, and
/// migrations on top); the wasm backend runs it on a database it is
/// creating. Keeping it here means the `_tables` column set cannot drift
/// between backends.
pub const INIT_SCHEMA: &str = concat!(
    metadata_schema!(),
    "\n\n",
    stream_history_schema!(),
    "\n\n",
    restore_journal_schema!(),
    "\n\n",
    stream_records_index!()
);

/// What an open of an existing database runs in place of [`INIT_SCHEMA`]:
/// everything it creates but the stream history table, which the step to
/// schema version 14 creates and fills, the restore journal, which the step
/// to schema version 17 creates, and the stream records' index, which the
/// step to schema version 18 creates. A database below any of those versions
/// therefore has no such table or index until the step runs, and a read-only
/// one never gains it. The stream record table of an existing database is
/// left as it is, so one below schema version 18 has no `created_at_ms`
/// column until that step adds it.
pub const METADATA_SCHEMA: &str = metadata_schema!();

/// Whether `_stream_records` has an `event_id` column, as `0` or `1`.
pub const STREAM_RECORDS_HAVE_EVENT_ID: &str =
    "SELECT EXISTS (SELECT 1 FROM pragma_table_info('_stream_records') WHERE name = 'event_id')";

/// Add the `event_id` column to a stream record table made before it existed.
pub const ADD_STREAM_EVENT_ID_COLUMN: &str = "ALTER TABLE _stream_records ADD COLUMN event_id TEXT";

/// Give each stream record without an event id the one it has always
/// reported: its stored sequence number.
pub const BACKFILL_STREAM_EVENT_IDS: &str =
    "UPDATE _stream_records SET event_id = sequence_number WHERE event_id IS NULL";

// --- Stream record order ---------------------------------------------------
//
// From schema version 18 the stream records are indexed by table name and
// sequence number, the order every read of them goes in: the highest number a
// table name holds, which every write to a table with a stream reads, its
// records after a sequence number, which GetRecords reads, and the first
// record written at or after a time, which GetShardIterator's AT_TIMESTAMP
// reads. Each of those statements names the sequence number as
// `CAST(sequence_number AS INTEGER)`, the expression the index holds, since
// SQLite uses an index on an expression only for that same expression.
//
// From the same version each record holds its write time in milliseconds,
// from the storage clock, in `created_at_ms`, beside the whole seconds in
// `created_at` that GetRecords reports as its ApproximateCreationDateTime. A
// record written before the column existed, or through the older public
// insert functions on `Storage`, has none, and counts as written at the last
// millisecond of its second (see [`STREAM_RECORD_WRITTEN_MS`]).

/// The name of the index on the stream records. It has `::` in it, which no
/// table name a caller gives can have.
pub const STREAM_RECORDS_INDEX: &str = "_dynoxide::stream_records::by_table";

/// Create the stream records' index where it is missing. The step to schema
/// version 18 runs this; a new database gets it from [`INIT_SCHEMA`].
pub const CREATE_STREAM_RECORDS_INDEX: &str = stream_records_index!();

/// Whether `_stream_records` has a `created_at_ms` column, as `0` or `1`.
pub const STREAM_RECORDS_HAVE_CREATED_AT_MS: &str = "SELECT EXISTS (SELECT 1 FROM \
     pragma_table_info('_stream_records') WHERE name = 'created_at_ms')";

/// Add the `created_at_ms` column to a stream record table made before it
/// existed. It is nullable, so SQLite adds it without rewriting a row, and
/// every record already there is left without one.
pub const ADD_STREAM_RECORD_CREATED_AT_MS: &str =
    "ALTER TABLE _stream_records ADD COLUMN created_at_ms INTEGER";

/// A stream record's write time in milliseconds: the one it holds, or, for a
/// record without one, the last millisecond of the second it holds. Taking
/// the last millisecond means a lookup by time never misses a record written
/// at or after the time asked for, at the cost of sometimes returning one
/// written earlier in the same second.
const STREAM_RECORD_WRITTEN_MS: &str = "COALESCE(created_at_ms, created_at * 1000 + 999)";

/// As [`STREAM_RECORD_WRITTEN_MS`], for a file below schema version 18 open
/// read-only, which has no `created_at_ms` column to name.
const STREAM_RECORD_WRITTEN_MS_BEFORE_COLUMN: &str = "created_at * 1000 + 999";

/// Insert a stream record. `created_at_ms`, the write time in milliseconds,
/// is `None` from the older public insert functions, which take the time in
/// whole seconds only.
#[allow(clippy::too_many_arguments)]
pub fn insert_stream_record<'a>(
    table_name: &'a str,
    event_name: &'a str,
    keys_json: &'a str,
    new_image: Option<&'a str>,
    old_image: Option<&'a str>,
    sequence_number: &'a str,
    shard_id: &'a str,
    created_at: i64,
    created_at_ms: Option<i64>,
    user_identity: Option<&'a str>,
    event_id: &'a str,
) -> (&'static str, Vec<SqlParam<'a>>) {
    (
        "INSERT INTO _stream_records (table_name, event_name, keys_json, new_image, \
         old_image, sequence_number, shard_id, created_at, user_identity, event_id, \
         created_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
        vec![
            SqlParam::text(table_name),
            SqlParam::text(event_name),
            SqlParam::text(keys_json),
            SqlParam::opt_text(new_image),
            SqlParam::opt_text(old_image),
            SqlParam::text(sequence_number),
            SqlParam::text(shard_id),
            SqlParam::Integer(created_at),
            SqlParam::opt_text(user_identity),
            SqlParam::text(event_id),
            match created_at_ms {
                Some(ms) => SqlParam::Integer(ms),
                None => SqlParam::Null,
            },
        ],
    )
}

/// Where an AT_TIMESTAMP iterator over one shard of a stream starts, in one
/// statement so both answers come from one snapshot: the lowest sequence
/// number in the stream's range (after `after` and, for a stream that has
/// ended, up to and including `up_to`) whose record was written at or after
/// `at_ms`, and the highest sequence number the shard holds. Either is `NULL`
/// when there is none.
///
/// The lowest number is found by sequence, not by time: a clock set back can
/// leave a later record with an earlier time, and the iterator starts at the
/// first record in the shard's order that qualifies. `with_ms_column` is false
/// only for a file below schema version 18, which has no `created_at_ms`.
pub fn stream_position_at<'a>(
    table_name: &'a str,
    shard_id: &'a str,
    after: i64,
    up_to: Option<i64>,
    at_ms: i64,
    with_ms_column: bool,
) -> (String, Vec<SqlParam<'a>>) {
    let written = if with_ms_column {
        STREAM_RECORD_WRITTEN_MS
    } else {
        STREAM_RECORD_WRITTEN_MS_BEFORE_COLUMN
    };
    let mut params = vec![
        SqlParam::text(table_name),
        SqlParam::text(shard_id),
        SqlParam::Integer(after),
        SqlParam::Integer(at_ms),
    ];
    let bound = match up_to {
        Some(up_to) => {
            params.push(SqlParam::Integer(up_to));
            " AND CAST(sequence_number AS INTEGER) <= ?5"
        }
        None => "",
    };
    (
        format!(
            "SELECT (SELECT CAST(sequence_number AS INTEGER) FROM _stream_records \
             WHERE table_name = ?1 AND shard_id = ?2 \
             AND CAST(sequence_number AS INTEGER) > ?3{bound} AND {written} >= ?4 \
             ORDER BY CAST(sequence_number AS INTEGER) ASC LIMIT 1), \
             (SELECT CAST(sequence_number AS INTEGER) FROM _stream_records \
             WHERE table_name = ?1 AND shard_id = ?2 \
             ORDER BY CAST(sequence_number AS INTEGER) DESC LIMIT 1)"
        ),
        params,
    )
}

// --- Stream history ------------------------------------------------------

/// The table that records every stream a table has had, enabled or disabled:
/// one row to a stream.
///
/// Stream sequence numbers are numbered across a table name, and always above
/// the highest the name holds, so a stream's records are the rows of
/// `_stream_records` for its table name with a sequence number after
/// `starts_after` and, once the stream has ended, up to and including
/// `ends_at`. The records themselves are stored as they always were. A row
/// with no `ends_at` is the table's enabled stream, and the index on it lets a
/// table have one at most. A row outlives its table: DeleteTable ends the
/// stream and keeps it.
///
/// `_tables` still says which stream, if any, a table has enabled, in its
/// three stream columns, and every change to a stream changes both in one
/// write transaction.
///
/// The name has `::` in it, which no DynamoDB table name can, so it never
/// meets a table a caller created.
pub const STREAMS_TABLE: &str = "_dynoxide::streams";

/// What SQLite says when the stream history table isn't there, as on a file
/// below schema version 14 opened read-only.
pub const STREAM_HISTORY_MISSING: &str = "no such table: _dynoxide::streams";

/// Drop any stream history table and create it afresh. Only the step to
/// schema version 14 runs this. No build writes a row to the table before a
/// file reaches that version, so on a file below it the table is either the
/// empty one an open has just created, or one an unreleased build left in
/// another shape, and either is replaced.
pub const RECREATE_STREAM_HISTORY: &str = concat!(
    "DROP TABLE IF EXISTS \"_dynoxide::streams\";\n\n",
    stream_history_schema!()
);

/// How many tables have, or have had, a stream that the stream history does
/// not record. On a file below schema version 14, with no history table, that
/// is every table `_tables` gives a stream: one enabled, or one disabled that
/// left its label.
pub const TABLES_WITH_A_STREAM: &str = "SELECT COUNT(*) FROM _tables \
     WHERE COALESCE(stream_enabled, 0) = 1 OR stream_label IS NOT NULL";

/// Give every table `_tables` records a stream for, and the stream history
/// doesn't, a history row: its enabled stream, open, or its disabled one,
/// closed at the highest sequence number the table name holds. Either starts
/// after 0, so every record stored before the history existed belongs to it.
/// It takes the label `_tables` holds (the empty one for a stream from a
/// release that stored none), its view type and key schema, and the table's
/// creation time, which is what DescribeStream reported for it until now.
/// Running it again adds nothing.
///
/// A file at this step has no index on `_stream_records` (the step to schema
/// version 18 adds it), so the highest number of every table name is found in
/// one pass over it, rather than a pass for each disabled stream.
pub const BACKFILL_STREAM_HISTORY: &str = "INSERT INTO \"_dynoxide::streams\" \
     (table_name, label, view_type, key_schema, starts_after, ends_at, created_at) \
     SELECT t.table_name, COALESCE(t.stream_label, ''), \
     COALESCE(t.stream_view_type, 'NEW_AND_OLD_IMAGES'), t.key_schema, 0, \
     CASE WHEN COALESCE(t.stream_enabled, 0) = 1 THEN NULL ELSE COALESCE(h.highest, 0) END, \
     t.created_at \
     FROM _tables t \
     LEFT JOIN (SELECT table_name, MAX(CAST(sequence_number AS INTEGER)) AS highest \
     FROM _stream_records GROUP BY table_name) h ON h.table_name = t.table_name \
     WHERE (COALESCE(t.stream_enabled, 0) = 1 OR t.stream_label IS NOT NULL) \
     AND NOT EXISTS (SELECT 1 FROM \"_dynoxide::streams\" s WHERE s.table_name = t.table_name)";

/// The columns a stream history read selects, in the order
/// `Storage::table_streams` reads them.
const STREAM_COLUMNS: &str =
    "table_name, label, view_type, key_schema, starts_after, ends_at, created_at, tags";

/// Every stream a table name has had, newest first: the order rows were
/// added, which a clock that stands still or goes back can't reorder.
pub fn table_streams(table_name: &str) -> (String, Vec<SqlParam<'_>>) {
    (
        format!(
            "SELECT {STREAM_COLUMNS} FROM \"_dynoxide::streams\" \
             WHERE table_name = ?1 ORDER BY id DESC"
        ),
        vec![SqlParam::text(table_name)],
    )
}

/// Every stream of every table name, by table name and, within one, newest
/// first.
pub fn all_streams() -> String {
    format!(
        "SELECT {STREAM_COLUMNS} FROM \"_dynoxide::streams\" \
         ORDER BY table_name, id DESC"
    )
}

/// Whether a table name has had a stream with this label, as `0` or `1`.
pub fn stream_label_taken<'a>(table_name: &'a str, label: &'a str) -> (String, Vec<SqlParam<'a>>) {
    (
        "SELECT EXISTS (SELECT 1 FROM \"_dynoxide::streams\" \
         WHERE table_name = ?1 AND label = ?2)"
            .to_string(),
        vec![SqlParam::text(table_name), SqlParam::text(label)],
    )
}

/// The highest sequence number a table name holds in `_stream_records`, or
/// 0 when it holds none. Compared as numbers: as text, "10" sorts before "9".
const HIGHEST_RECORD: &str = "COALESCE((SELECT MAX(CAST(sequence_number AS INTEGER)) \
     FROM _stream_records WHERE table_name = ?1), 0)";

/// End the table name's enabled stream, if it has one, at the highest
/// sequence number the name holds, or at its start when that is higher (a
/// stream that took no record ends where it starts).
pub fn close_open_stream(table_name: &str) -> (String, Vec<SqlParam<'_>>) {
    (
        format!(
            "UPDATE \"_dynoxide::streams\" SET ends_at = MAX(starts_after, {HIGHEST_RECORD}) \
             WHERE table_name = ?1 AND ends_at IS NULL"
        ),
        vec![SqlParam::text(table_name)],
    )
}

/// Add an enabled stream for a table name. It starts after the highest
/// sequence number the name holds, which is where every earlier stream of the
/// name ended, so it starts empty, and every record written to it from now on,
/// numbered above the name's highest, falls in it.
pub fn open_stream<'a>(
    table_name: &'a str,
    label: &'a str,
    view_type: &'a str,
    key_schema: &'a str,
    created_at: i64,
) -> (String, Vec<SqlParam<'a>>) {
    (
        format!(
            "INSERT INTO \"_dynoxide::streams\" \
             (table_name, label, view_type, key_schema, starts_after, ends_at, created_at) \
             VALUES (?1, ?2, ?3, ?4, {HIGHEST_RECORD}, NULL, ?5)"
        ),
        vec![
            SqlParam::text(table_name),
            SqlParam::text(label),
            SqlParam::text(view_type),
            SqlParam::text(key_schema),
            SqlParam::Integer(created_at),
        ],
    )
}

/// A table's key schema, from `_tables`.
pub fn table_key_schema(table_name: &str) -> (String, Vec<SqlParam<'_>>) {
    (
        "SELECT key_schema FROM _tables WHERE table_name = ?1".to_string(),
        vec![SqlParam::text(table_name)],
    )
}

/// One stream's tags, as JSON, or `NULL` when it has none.
pub fn stream_tags<'a>(table_name: &'a str, label: &'a str) -> (String, Vec<SqlParam<'a>>) {
    (
        "SELECT tags FROM \"_dynoxide::streams\" WHERE table_name = ?1 AND label = ?2".to_string(),
        vec![SqlParam::text(table_name), SqlParam::text(label)],
    )
}

/// Set a stream's tags, as JSON, or clear them with `None`.
pub fn set_stream_tags<'a>(
    table_name: &'a str,
    label: &'a str,
    tags: Option<&'a str>,
) -> (String, Vec<SqlParam<'a>>) {
    (
        "UPDATE \"_dynoxide::streams\" SET tags = ?3 WHERE table_name = ?1 AND label = ?2"
            .to_string(),
        vec![
            SqlParam::text(table_name),
            SqlParam::text(label),
            SqlParam::opt_text(tags),
        ],
    )
}

/// A table's tags, as JSON, or `NULL` when it has none.
pub fn table_tags(table_name: &str) -> (String, Vec<SqlParam<'_>>) {
    (
        "SELECT tags FROM _tables WHERE table_name = ?1".to_string(),
        vec![SqlParam::text(table_name)],
    )
}

/// Set a table's tags, as JSON, or clear them with `None`.
pub fn set_table_tags<'a>(
    table_name: &'a str,
    tags: Option<&'a str>,
) -> (String, Vec<SqlParam<'a>>) {
    (
        "UPDATE _tables SET tags = ?1 WHERE table_name = ?2".to_string(),
        vec![SqlParam::opt_text(tags), SqlParam::text(table_name)],
    )
}

/// Switch a table's stream on in `_tables`, under a view type and label.
pub fn enable_table_stream<'a>(
    table_name: &'a str,
    view_type: &'a str,
    label: &'a str,
) -> (String, Vec<SqlParam<'a>>) {
    (
        "UPDATE _tables SET stream_enabled = 1, stream_view_type = ?1, stream_label = ?2 \
         WHERE table_name = ?3"
            .to_string(),
        vec![
            SqlParam::text(view_type),
            SqlParam::text(label),
            SqlParam::text(table_name),
        ],
    )
}

/// Switch a table's stream off in `_tables`. The view type and label stay,
/// as the table's latest stream.
///
/// An enabled stream with no label stored, which only a release that stored
/// none leaves, is given the empty label it has always gone by, so the table
/// still names it as its latest stream once it is switched off.
pub fn disable_table_stream(table_name: &str) -> (String, Vec<SqlParam<'_>>) {
    (
        "UPDATE _tables SET \
         stream_label = CASE WHEN stream_enabled = 1 THEN COALESCE(stream_label, '') \
         ELSE stream_label END, \
         stream_enabled = 0 WHERE table_name = ?1"
            .to_string(),
        vec![SqlParam::text(table_name)],
    )
}

/// One past the highest sequence number a table name holds: the number the
/// next stream record of the table name takes, before the clock's floor.
pub fn next_stream_sequence_number(table_name: &str) -> (String, Vec<SqlParam<'_>>) {
    (
        "SELECT COALESCE(MAX(CAST(sequence_number AS INTEGER)), 0) + 1 FROM _stream_records \
         WHERE table_name = ?1"
            .to_string(),
        vec![SqlParam::text(table_name)],
    )
}

/// The lowest and highest sequence numbers one shard of a table name holds,
/// each `NULL` when it holds none. Compared as numbers: as text, "10" sorts
/// before "9".
pub fn shard_sequence_range<'a>(
    table_name: &'a str,
    shard_id: &'a str,
) -> (&'static str, Vec<SqlParam<'a>>) {
    (
        "SELECT MIN(CAST(sequence_number AS INTEGER)), MAX(CAST(sequence_number AS INTEGER)) \
         FROM _stream_records WHERE table_name = ?1 AND shard_id = ?2",
        vec![SqlParam::text(table_name), SqlParam::text(shard_id)],
    )
}

/// Every table with its stream enabled, by name, in the column order
/// [`table_metadata_columns`] gives.
pub fn stream_enabled_tables(physical_names: bool) -> String {
    format!(
        "SELECT {} FROM _tables WHERE stream_enabled = 1 ORDER BY table_name",
        table_metadata_columns(physical_names)
    )
}

/// Set a table's time to live attribute and whether it is on.
pub fn update_ttl_config<'a>(
    table_name: &'a str,
    attribute_name: Option<&'a str>,
    enabled: bool,
) -> (&'static str, Vec<SqlParam<'a>>) {
    (
        "UPDATE _tables SET ttl_attribute = ?1, ttl_enabled = ?2 WHERE table_name = ?3",
        vec![
            SqlParam::opt_text(attribute_name),
            SqlParam::Integer(i64::from(enabled)),
            SqlParam::text(table_name),
        ],
    )
}

/// Every table with time to live on, by name, in the column order
/// [`table_metadata_columns`] gives.
pub fn ttl_enabled_tables(physical_names: bool) -> String {
    format!(
        "SELECT {} FROM _tables WHERE ttl_enabled = 1 ORDER BY table_name",
        table_metadata_columns(physical_names)
    )
}

/// A number that changes when another connection commits to the database,
/// and not when this one does.
pub const DATA_VERSION: &str = "PRAGMA data_version";

/// The stream a write to a table name records in, read inside the write's own
/// transaction, for a write whose cached table metadata another process
/// sharing the file may have made stale: one row when the name has an
/// enabled stream, with that stream's view type and the number the next
/// record takes before the clock's floor, and no row otherwise. The lookup
/// goes through the index on enabled streams, and the highest record is only
/// read when there is a stream to record in. `?1` is the table name.
pub const STREAM_FOR_WRITE: &str = "SELECT view_type, \
     (SELECT COALESCE(MAX(CAST(sequence_number AS INTEGER)), 0) + 1 FROM _stream_records \
     WHERE table_name = ?1) \
     FROM \"_dynoxide::streams\" WHERE table_name = ?1 AND ends_at IS NULL";

/// The records of one shard after a sequence number, and up to and including
/// `up_to` when a stream has ended there, oldest first.
pub fn stream_records<'a>(
    table_name: &'a str,
    shard_id: &'a str,
    after_sequence: i64,
    up_to: Option<i64>,
    limit: usize,
) -> (String, Vec<SqlParam<'a>>) {
    let mut params = vec![
        SqlParam::text(table_name),
        SqlParam::text(shard_id),
        SqlParam::Integer(after_sequence),
        SqlParam::Integer(limit as i64),
    ];
    let bound = match up_to {
        Some(up_to) => {
            params.push(SqlParam::Integer(up_to));
            " AND CAST(sequence_number AS INTEGER) <= ?5"
        }
        None => "",
    };
    (
        format!(
            "SELECT event_name, keys_json, new_image, old_image, sequence_number, created_at, \
             user_identity, event_id FROM _stream_records \
             WHERE table_name = ?1 AND shard_id = ?2 \
             AND CAST(sequence_number AS INTEGER) > ?3{bound} \
             ORDER BY CAST(sequence_number AS INTEGER) ASC LIMIT ?4"
        ),
        params,
    )
}

/// Begin a group of statements that take effect together or not at all,
/// inside a transaction the caller already has open.
pub const STREAM_CHANGE_BEGIN: &str = "SAVEPOINT dynoxide_stream_change";
/// Keep what the group did.
pub const STREAM_CHANGE_KEEP: &str = "RELEASE dynoxide_stream_change";
/// Undo what the group did.
pub const STREAM_CHANGE_UNDO: &str =
    "ROLLBACK TO dynoxide_stream_change; RELEASE dynoxide_stream_change";

// --- Transaction control (constant SQL) ---------------------------------

/// Begin an immediate write transaction.
pub const BEGIN: &str = "BEGIN IMMEDIATE";
/// Commit the current transaction.
pub const COMMIT: &str = "COMMIT";
/// Roll back the current transaction.
pub const ROLLBACK: &str = "ROLLBACK";

// --- Table metadata (`_tables`) -----------------------------------------

/// Insert a metadata row into `_tables`.
///
/// The TableId is assigned once, here, at create time and never changes for
/// this incarnation of the table. AWS uses a random v4 UUID; a recreated table
/// gets a fresh one, so a drop + recreate yields a different id even within the
/// same second, matching AWS. Generating it in the shared builder keeps both
/// backends in step. See #55.
pub fn insert_table_metadata<'a>(m: &CreateTableMetadata<'a>) -> (String, Vec<SqlParam<'a>>) {
    let table_id = uuid::Uuid::new_v4().to_string();
    let sql =
        "INSERT INTO _tables (table_name, key_schema, attribute_definitions, gsi_definitions, \
         lsi_definitions, provisioned_throughput, created_at, sse_specification, table_class, \
         deletion_protection_enabled, billing_mode, on_demand_throughput, table_id, \
         vector_index_definitions) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)"
            .to_string();
    let params = vec![
        SqlParam::text(m.table_name),
        SqlParam::text(m.key_schema),
        SqlParam::text(m.attribute_definitions),
        SqlParam::opt_text(m.gsi_definitions),
        SqlParam::opt_text(m.lsi_definitions),
        SqlParam::opt_text(m.provisioned_throughput),
        SqlParam::Integer(m.created_at),
        SqlParam::opt_text(m.sse_specification),
        SqlParam::opt_text(m.table_class),
        SqlParam::Integer(m.deletion_protection_enabled as i64),
        SqlParam::opt_text(m.billing_mode),
        SqlParam::opt_text(m.on_demand_throughput),
        SqlParam::text(table_id),
        SqlParam::opt_text(m.vector_index_definitions),
    ];
    (sql, params)
}

/// Select all metadata columns for one table, with NULL for the physical
/// names when `_tables` has no columns for them yet (see
/// `table_metadata_columns`).
pub fn get_table_metadata(table_name: &str, physical_names: bool) -> (String, Vec<SqlParam<'_>>) {
    (
        format!(
            "SELECT {} FROM _tables WHERE table_name = ?1",
            table_metadata_columns(physical_names)
        ),
        vec![SqlParam::text(table_name)],
    )
}

/// Record where a table's data and index tables are stored: `physical_name`
/// for its data table, NULL for its own name, and `index_tables` as a JSON
/// object from [`index_tables_key`] to an index table's name, NULL for none.
/// Record `index_tables` for `table_name` while its row has the id
/// `table_id` (`IS`, so a row from before table ids matches `None`).
pub fn set_index_tables<'a>(
    table_name: &'a str,
    table_id: Option<&'a str>,
    index_tables: Option<&'a str>,
) -> (String, Vec<SqlParam<'a>>) {
    (
        "UPDATE _tables SET index_tables = ?1 WHERE table_name = ?2 AND table_id IS ?3".to_string(),
        vec![
            SqlParam::opt_text(index_tables),
            SqlParam::text(table_name),
            SqlParam::opt_text(table_id),
        ],
    )
}

pub fn set_physical_names<'a>(
    table_name: &'a str,
    physical_name: Option<&'a str>,
    index_tables: Option<&'a str>,
) -> (String, Vec<SqlParam<'a>>) {
    (
        "UPDATE _tables SET physical_name = ?1, index_tables = ?2 WHERE table_name = ?3"
            .to_string(),
        vec![
            SqlParam::opt_text(physical_name),
            SqlParam::opt_text(index_tables),
            SqlParam::text(table_name),
        ],
    )
}

/// Delete a table's metadata row.
pub fn delete_table_metadata(table_name: &str) -> (String, Vec<SqlParam<'_>>) {
    (
        "DELETE FROM _tables WHERE table_name = ?1".to_string(),
        vec![SqlParam::text(table_name)],
    )
}

/// List every table name, ordered.
pub fn list_table_names() -> (String, Vec<SqlParam<'static>>) {
    (
        "SELECT table_name FROM _tables ORDER BY table_name".to_string(),
        Vec::new(),
    )
}

/// Count the metadata rows matching a table name (existence check).
pub fn table_exists(table_name: &str) -> (String, Vec<SqlParam<'_>>) {
    (
        "SELECT COUNT(*) FROM _tables WHERE table_name = ?1".to_string(),
        vec![SqlParam::text(table_name)],
    )
}

// --- Table-setting updates (`_tables`) ----------------------------------
//
// The `UpdateTable` mutations: each is a single `UPDATE _tables SET <col> = ?`.
// Shared so both backends issue identical SQL; the strings here are the single
// source of truth and are pinned byte-for-byte (with their params) by the tests
// below, so a native re-point or a wasm port cannot drift them apart.

/// Update a table's attribute and GSI definitions. The write the add/delete-GSI
/// path of `UpdateTable` issues; `gsi_definitions` is `None` (SQL `NULL`) when no
/// GSIs remain.
pub fn update_table_metadata<'a>(
    table_name: &'a str,
    attribute_definitions: &'a str,
    gsi_definitions: Option<&'a str>,
) -> (String, Vec<SqlParam<'a>>) {
    (
        "UPDATE _tables SET attribute_definitions = ?1, gsi_definitions = ?2 WHERE table_name = ?3"
            .to_string(),
        vec![
            SqlParam::text(attribute_definitions),
            SqlParam::opt_text(gsi_definitions),
            SqlParam::text(table_name),
        ],
    )
}

/// Update a table's vector index definitions. The write the add/delete-vector
/// path of `UpdateTable` issues; `vector_index_definitions` is `None` (SQL
/// `NULL`) when no vector indexes remain.
pub fn update_vector_index_definitions<'a>(
    table_name: &'a str,
    vector_index_definitions: Option<&'a str>,
) -> (String, Vec<SqlParam<'a>>) {
    (
        "UPDATE _tables SET vector_index_definitions = ?1 WHERE table_name = ?2".to_string(),
        vec![
            SqlParam::opt_text(vector_index_definitions),
            SqlParam::text(table_name),
        ],
    )
}

/// Set a table's provisioned-throughput JSON.
pub fn update_provisioned_throughput<'a>(
    table_name: &'a str,
    provisioned_throughput: &'a str,
) -> (String, Vec<SqlParam<'a>>) {
    (
        "UPDATE _tables SET provisioned_throughput = ?1 WHERE table_name = ?2".to_string(),
        vec![
            SqlParam::text(provisioned_throughput),
            SqlParam::text(table_name),
        ],
    )
}

/// Clear a table's provisioned throughput (switching to on-demand billing).
pub fn clear_provisioned_throughput(table_name: &str) -> (String, Vec<SqlParam<'_>>) {
    (
        "UPDATE _tables SET provisioned_throughput = NULL WHERE table_name = ?1".to_string(),
        vec![SqlParam::text(table_name)],
    )
}

/// Clear a table's on-demand throughput ceilings.
pub fn clear_on_demand_throughput(table_name: &str) -> (String, Vec<SqlParam<'_>>) {
    (
        "UPDATE _tables SET on_demand_throughput = NULL WHERE table_name = ?1".to_string(),
        vec![SqlParam::text(table_name)],
    )
}

/// Set a table's billing mode.
pub fn update_billing_mode<'a>(
    table_name: &'a str,
    billing_mode: &'a str,
) -> (String, Vec<SqlParam<'a>>) {
    (
        "UPDATE _tables SET billing_mode = ?1 WHERE table_name = ?2".to_string(),
        vec![SqlParam::text(billing_mode), SqlParam::text(table_name)],
    )
}

/// Set a table's storage class.
pub fn update_table_class<'a>(
    table_name: &'a str,
    table_class: &'a str,
) -> (String, Vec<SqlParam<'a>>) {
    (
        "UPDATE _tables SET table_class = ?1 WHERE table_name = ?2".to_string(),
        vec![SqlParam::text(table_class), SqlParam::text(table_name)],
    )
}

/// Set a table's on-demand-throughput JSON.
pub fn update_on_demand_throughput<'a>(
    table_name: &'a str,
    on_demand_throughput: &'a str,
) -> (String, Vec<SqlParam<'a>>) {
    (
        "UPDATE _tables SET on_demand_throughput = ?1 WHERE table_name = ?2".to_string(),
        vec![
            SqlParam::text(on_demand_throughput),
            SqlParam::text(table_name),
        ],
    )
}

/// Set a table's deletion-protection flag (stored as INTEGER 0/1).
pub fn update_deletion_protection(table_name: &str, enabled: bool) -> (String, Vec<SqlParam<'_>>) {
    (
        "UPDATE _tables SET deletion_protection_enabled = ?1 WHERE table_name = ?2".to_string(),
        vec![
            SqlParam::Integer(enabled as i64),
            SqlParam::text(table_name),
        ],
    )
}

// --- Data tables ---------------------------------------------------------

/// Create the per-table data table and the index a Scan reads it by (a
/// two-statement batch; see `data_table_ddl`).
pub fn create_data_table(table: DataTable<'_>) -> (String, Vec<SqlParam<'static>>) {
    let [table, scan_order] = data_table_ddl(table);
    (format!("{table};\n            {scan_order}"), Vec::new())
}

/// The statement that makes a data table, and the one that makes the index a
/// Scan reads it by: in the order of the digest of each item's partition key,
/// then its key. The open that writes an earlier build's items their whole
/// key digest makes that index for a table without it.
pub(crate) fn data_table_ddl(table: DataTable<'_>) -> [String; 2] {
    let escaped = table.escaped();
    [
        format!(
            "CREATE TABLE \"{escaped}\" (
                pk TEXT NOT NULL,
                sk TEXT NOT NULL DEFAULT '',
                item_json TEXT NOT NULL,
                item_size INTEGER NOT NULL,
                cached_at REAL,
                hash_prefix TEXT NOT NULL DEFAULT '',
                PRIMARY KEY (pk, sk)
            )"
        ),
        format!(
            "CREATE INDEX IF NOT EXISTS \"{escaped}::scan_order\" ON \"{escaped}\" \
             (hash_prefix, pk, sk);"
        ),
    ]
}

/// Drop the per-table data table if it exists.
pub fn drop_data_table(table: DataTable<'_>) -> (String, Vec<SqlParam<'static>>) {
    (
        format!("DROP TABLE IF EXISTS \"{}\"", table.escaped()),
        Vec::new(),
    )
}

// --- Item CRUD -----------------------------------------------------------

/// Insert-or-replace one item, preserving any existing `cached_at`, with the
/// digest of its partition key worked out from `pk` (see
/// [`crate::storage::compute_hash_prefix`]).
pub fn put_item<'a>(
    table: DataTable<'_>,
    pk: &'a str,
    sk: &'a str,
    item_json: &'a str,
    item_size: usize,
) -> (String, Vec<SqlParam<'a>>) {
    let escaped = table.escaped();
    let sql = format!(
        "INSERT OR REPLACE INTO \"{escaped}\" (pk, sk, item_json, item_size, cached_at, hash_prefix) \
         VALUES (?1, ?2, ?3, ?4, \
         (SELECT cached_at FROM \"{escaped}\" WHERE pk = ?1 AND sk = ?2), ?5)"
    );
    let params = vec![
        SqlParam::text(pk),
        SqlParam::text(sk),
        SqlParam::text(item_json),
        SqlParam::Integer(item_size as i64),
        SqlParam::text(crate::storage::base_row_digest(pk)),
    ];
    (sql, params)
}

/// Write one base row as given, its `cached_at` included, for a bulk copy
/// such as a restore. Bind each row with [`put_base_item_params`].
pub fn put_base_item(table: DataTable<'_>) -> String {
    format!(
        "INSERT OR REPLACE INTO \"{}\" (pk, sk, item_json, item_size, cached_at, hash_prefix) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        table.escaped()
    )
}

/// The parameters [`put_base_item`] binds for one row.
pub fn put_base_item_params(row: &super::BaseItemRow) -> Vec<SqlParam<'_>> {
    vec![
        SqlParam::text(row.pk.as_str()),
        SqlParam::text(row.sk.as_str()),
        SqlParam::text(row.item_json.as_str()),
        SqlParam::Integer(row.item_size as i64),
        SqlParam::opt_real(row.cached_at),
        SqlParam::text(crate::storage::base_row_digest(&row.pk)),
    ]
}

/// Select one item's JSON by primary key.
pub fn get_item<'a>(table: DataTable<'_>, pk: &'a str, sk: &'a str) -> (String, Vec<SqlParam<'a>>) {
    (
        format!(
            "SELECT item_json FROM \"{}\" WHERE pk = ?1 AND sk = ?2",
            table.escaped()
        ),
        vec![SqlParam::text(pk), SqlParam::text(sk)],
    )
}

/// Delete one item by primary key.
pub fn delete_item<'a>(
    table: DataTable<'_>,
    pk: &'a str,
    sk: &'a str,
) -> (String, Vec<SqlParam<'a>>) {
    (
        format!(
            "DELETE FROM \"{}\" WHERE pk = ?1 AND sk = ?2",
            table.escaped()
        ),
        vec![SqlParam::text(pk), SqlParam::text(sk)],
    )
}

/// Sum `item_size` across one partition key.
pub fn get_partition_size<'a>(table: DataTable<'_>, pk: &'a str) -> (String, Vec<SqlParam<'a>>) {
    (
        format!(
            "SELECT COALESCE(SUM(item_size), 0) FROM \"{}\" WHERE pk = ?1",
            table.escaped()
        ),
        vec![SqlParam::text(pk)],
    )
}

/// Count all items in a data table.
pub fn count_items(table: DataTable<'_>) -> (String, Vec<SqlParam<'static>>) {
    (
        format!("SELECT COUNT(*) FROM \"{}\"", table.escaped()),
        Vec::new(),
    )
}

/// Count the rows of an index table.
pub fn count_index_rows(index: &IndexTable<'_>) -> (String, Vec<SqlParam<'static>>) {
    (
        format!("SELECT COUNT(*) FROM \"{}\"", index.escaped()),
        Vec::new(),
    )
}

/// Count all items in a data table and total their stored `item_size`, in one
/// pass. Returns two integer columns: the count, then the byte total.
pub fn item_count_and_size(table: DataTable<'_>) -> (String, Vec<SqlParam<'static>>) {
    (
        format!(
            "SELECT COUNT(*), COALESCE(SUM(item_size), 0) FROM \"{}\"",
            table.escaped()
        ),
        Vec::new(),
    )
}

/// Set one stored item's `item_size` in place, leaving the row otherwise as it
/// is. Used when what an item is billed at changes without the item changing,
/// such as a vector index being created on or deleted from its table.
pub fn set_item_size<'a>(
    table: DataTable<'_>,
    pk: &'a str,
    sk: &'a str,
    item_size: usize,
) -> (String, Vec<SqlParam<'a>>) {
    (
        format!(
            "UPDATE \"{}\" SET item_size = ?3 WHERE pk = ?1 AND sk = ?2",
            table.escaped()
        ),
        vec![
            SqlParam::text(pk),
            SqlParam::text(sk),
            SqlParam::Integer(item_size as i64),
        ],
    )
}

/// Set one stored item's `hash_prefix` where it is empty, leaving the row
/// otherwise as it is, and leaving a row that already has a prefix alone.
/// Binds the prefix as `?1`, then the item's `pk` and `sk`.
pub(crate) fn fill_hash_prefix(table: DataTable<'_>) -> String {
    format!(
        "UPDATE \"{}\" SET hash_prefix = ?1 WHERE pk = ?2 AND sk = ?3 AND hash_prefix = ''",
        table.escaped()
    )
}

/// Set one stored item's `hash_prefix`, the row found by its rowid, leaving
/// the row otherwise as it is. Binds the digest as `?1`, then the rowid.
pub(crate) fn set_key_digest(table: DataTable<'_>) -> String {
    format!(
        "UPDATE \"{}\" SET hash_prefix = ?1 WHERE rowid = ?2",
        table.escaped()
    )
}

/// The `(rowid, pk, hash_prefix)` of up to `limit` rows whose `hash_prefix`
/// is not a whole key digest of 32 characters, in rowid order. With `after`,
/// only rows past the rowid bound as `?1`. Read in rowid order for the reason
/// [`keys_without_hash_prefix`] gives.
pub(crate) fn keys_without_full_digest(table: DataTable<'_>, after: bool, limit: usize) -> String {
    format!(
        "SELECT rowid, pk, hash_prefix FROM \"{}\" NOT INDEXED \
         WHERE length(hash_prefix) <> 32{} ORDER BY rowid LIMIT {limit}",
        table.escaped(),
        if after { " AND rowid > ?1" } else { "" }
    )
}

/// Put every item of a data table back the way a build before
/// [`schema::FULL_KEY_DIGESTS`](super::schema::FULL_KEY_DIGESTS) stored it,
/// with the first 6 characters of its key digest, and the table without the
/// index a Scan reads it by. For tests, and the wasm
/// harness, that open a database an earlier build wrote.
#[cfg(any(test, feature = "wasm-harness"))]
pub(crate) fn key_digests_before_full(table: DataTable<'_>) -> String {
    format!(
        "DROP INDEX IF EXISTS \"{0}::scan_order\";
         UPDATE \"{0}\" SET hash_prefix = substr(hash_prefix, 1, 6);",
        table.escaped()
    )
}

/// The `(rowid, pk, sk)` of up to `limit` rows whose `hash_prefix` is empty,
/// in rowid order. With `after`, only rows past the rowid bound as `?1`.
///
/// Rowid order is the table's own, so each page is one range read of it. Key
/// order would walk the key index and look every row up in the table, which
/// costs many times more on a large table with nothing to fill. The index a
/// Scan reads the table by holds the column, and SQLite would search it and
/// then sort, so it is not used.
pub(crate) fn keys_without_hash_prefix(table: DataTable<'_>, after: bool, limit: usize) -> String {
    format!(
        "SELECT rowid, pk, sk FROM \"{}\" NOT INDEXED WHERE hash_prefix = ''{} \
         ORDER BY rowid LIMIT {limit}",
        table.escaped(),
        if after { " AND rowid > ?1" } else { "" }
    )
}

// --- Secondary index tables (GSI/LSI) -----------------------------------

/// Create a GSI table plus its base-key index (a two-statement batch).
///
/// `tie_hash` is the digest that orders rows sharing an index key (see
/// `IndexDef::tie_hash`). It sits in the primary key between the index key
/// and the base key, so the key's own index serves the order every read asks
/// for, and a page can end and resume inside a group of such rows without a
/// sort. It has no default: every writer supplies it.
pub fn create_gsi_table(index: &IndexTable<'_>) -> (String, Vec<SqlParam<'static>>) {
    (index_table_batch(index, IndexKind::Gsi), Vec::new())
}

/// The statement that makes an index table and the ones that make its
/// base-key index and the index a Scan of it reads it by, each as SQLite
/// keeps it in `sqlite_master`. The open that gives an earlier build's index
/// table its tie digests runs the table's apart from the indexes', so the
/// table it makes is the one a fresh CreateTable makes, statement for
/// statement.
///
/// A Scan reads an index in the order of the digest of each entry's index
/// partition key, then its index key, tie digest and base key, the order of
/// the second index.
pub(crate) fn index_table_ddl(index: &IndexTable<'_>, kind: IndexKind) -> [String; 2] {
    let [pk, sk, base_pk, base_sk] = index_key_columns(kind);
    let escaped = index.escaped();
    let idx = format!("{escaped}::base_key");
    [
        format!(
            "CREATE TABLE \"{escaped}\" (
                {pk} TEXT NOT NULL,
                {sk} TEXT NOT NULL DEFAULT '',
                tie_hash TEXT NOT NULL,
                {base_pk} TEXT NOT NULL,
                {base_sk} TEXT NOT NULL DEFAULT '',
                item_json TEXT NOT NULL,
                partition_hash TEXT NOT NULL,
                PRIMARY KEY ({pk}, {sk}, tie_hash, {base_pk}, {base_sk})
            );"
        ),
        format!(
            "CREATE INDEX IF NOT EXISTS \"{idx}\" ON \"{escaped}\" ({base_pk}, {base_sk});
            CREATE INDEX IF NOT EXISTS \"{escaped}::scan_order\" ON \"{escaped}\" \
             (partition_hash, {pk}, {sk}, tie_hash, {base_pk}, {base_sk});"
        ),
    ]
}

/// Both statements of [`index_table_ddl`] as the one batch CreateTable runs.
fn index_table_batch(index: &IndexTable<'_>, kind: IndexKind) -> String {
    let [table, index] = index_table_ddl(index, kind);
    format!("{table}\n            {index}")
}

/// Drop a GSI table if it exists.
pub fn drop_gsi_table(index: &IndexTable<'_>) -> (String, Vec<SqlParam<'static>>) {
    (
        format!("DROP TABLE IF EXISTS \"{}\"", index.escaped()),
        Vec::new(),
    )
}

/// Insert-or-replace statement for a GSI row, shared by single and bulk insert.
pub fn gsi_insert_sql(index: &IndexTable<'_>) -> String {
    format!(
        "INSERT OR REPLACE INTO \"{}\" (gsi_pk, gsi_sk, tie_hash, table_pk, table_sk, item_json, partition_hash) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        index.escaped()
    )
}

/// Bound parameters for one GSI row, matching [`gsi_insert_sql`].
pub fn gsi_insert_params<'a>(
    gsi_pk: &'a str,
    gsi_sk: &'a str,
    tie_hash: &'a str,
    table_pk: &'a str,
    table_sk: &'a str,
    item_json: &'a str,
    partition_hash: &'a str,
) -> Vec<SqlParam<'a>> {
    vec![
        SqlParam::text(gsi_pk),
        SqlParam::text(gsi_sk),
        SqlParam::text(tie_hash),
        SqlParam::text(table_pk),
        SqlParam::text(table_sk),
        SqlParam::text(item_json),
        SqlParam::text(partition_hash),
    ]
}

/// Delete a GSI row by base-table primary key.
pub fn delete_gsi_item<'a>(
    index: &IndexTable<'_>,
    table_pk: &'a str,
    table_sk: &'a str,
) -> (String, Vec<SqlParam<'a>>) {
    (
        format!(
            "DELETE FROM \"{}\" WHERE table_pk = ?1 AND table_sk = ?2",
            index.escaped()
        ),
        vec![SqlParam::text(table_pk), SqlParam::text(table_sk)],
    )
}

/// Create an LSI table plus its base-key index (a two-statement batch). The
/// `tie_hash` column is as on [`create_gsi_table`].
pub fn create_lsi_table(index: &IndexTable<'_>) -> (String, Vec<SqlParam<'static>>) {
    (index_table_batch(index, IndexKind::Lsi), Vec::new())
}

/// Drop an LSI table if it exists.
pub fn drop_lsi_table(index: &IndexTable<'_>) -> (String, Vec<SqlParam<'static>>) {
    (
        format!("DROP TABLE IF EXISTS \"{}\"", index.escaped()),
        Vec::new(),
    )
}

/// Insert-or-replace statement for an LSI row.
pub fn lsi_insert_sql(index: &IndexTable<'_>) -> String {
    format!(
        "INSERT OR REPLACE INTO \"{}\" (pk, sk, tie_hash, base_pk, base_sk, item_json, partition_hash) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        index.escaped()
    )
}

/// Bound parameters for one LSI row, matching [`lsi_insert_sql`].
pub fn lsi_insert_params<'a>(
    pk: &'a str,
    sk: &'a str,
    tie_hash: &'a str,
    base_pk: &'a str,
    base_sk: &'a str,
    item_json: &'a str,
    partition_hash: &'a str,
) -> Vec<SqlParam<'a>> {
    vec![
        SqlParam::text(pk),
        SqlParam::text(sk),
        SqlParam::text(tie_hash),
        SqlParam::text(base_pk),
        SqlParam::text(base_sk),
        SqlParam::text(item_json),
        SqlParam::text(partition_hash),
    ]
}

/// Delete an LSI row by base-table primary key.
pub fn delete_lsi_item<'a>(
    index: &IndexTable<'_>,
    base_pk: &'a str,
    base_sk: &'a str,
) -> (String, Vec<SqlParam<'a>>) {
    (
        format!(
            "DELETE FROM \"{}\" WHERE base_pk = ?1 AND base_sk = ?2",
            index.escaped()
        ),
        vec![SqlParam::text(base_pk), SqlParam::text(base_sk)],
    )
}

// --- Giving an earlier build's index table its tie digests ----------------

/// The name an index table made before the tie digest is set aside under
/// while its rows are copied into the table that replaces it. No DynamoDB
/// table or index name can hold a colon, and a stored name is hex after its
/// prefix, so nothing else has this name.
fn index_table_set_aside(index: &IndexTable<'_>) -> String {
    format!("{}::before_tie_order", index.name())
}

/// The index, base partition key and base sort key columns of an index
/// table, in that order: the key columns either kind had before the digest.
/// Only GSI and LSI tables carry the digest.
fn index_key_columns(kind: IndexKind) -> [&'static str; 4] {
    match kind {
        IndexKind::Gsi => ["gsi_pk", "gsi_sk", "table_pk", "table_sk"],
        IndexKind::Lsi => ["pk", "sk", "base_pk", "base_sk"],
        IndexKind::Vector => unreachable!("a vector index table has no tie digest"),
    }
}

/// Set an index table aside under another name and drop its base-key index,
/// one statement each. The index would otherwise keep its name, and the
/// table made in the old one's place, whose builder creates that index only
/// if the name is free, would be left without one. A table that never got
/// the index is not an error.
pub(crate) fn set_index_table_aside(index: &IndexTable<'_>) -> [String; 2] {
    [
        format!(
            "ALTER TABLE \"{}\" RENAME TO \"{}\"",
            index.escaped(),
            super::names::escape(&index_table_set_aside(index))
        ),
        format!(
            "DROP INDEX IF EXISTS \"{0}::base_key\";
            DROP INDEX IF EXISTS \"{0}::scan_order\";",
            index.escaped()
        ),
    ]
}

/// The `(rowid, base pk, base sk, index pk)` of up to `limit` rows of an
/// index table set aside, in rowid order. With `after`, only rows past the
/// rowid bound as `?1`.
pub(crate) fn index_rows_set_aside(
    index: &IndexTable<'_>,
    kind: IndexKind,
    after: bool,
    limit: usize,
) -> String {
    let [pk, _, base_pk, base_sk] = index_key_columns(kind);
    format!(
        "SELECT rowid, {base_pk}, {base_sk}, {pk} FROM \"{}\"{} ORDER BY rowid LIMIT {limit}",
        super::names::escape(&index_table_set_aside(index)),
        if after { " WHERE rowid > ?1" } else { "" }
    )
}

/// Make the table that holds the digests of the index table being copied, its
/// tie digest and its partition key's, by the rowid of each row in the table
/// set aside: one statement to clear away
/// any a failed copy left on this connection, one to make it. It is a
/// temporary table, so it is never written to the database file or its
/// write-ahead log, and the transaction that makes it takes it away again if
/// it rolls back.
pub(crate) const MAKE_TIE_DIGESTS: [&str; 2] = [
    "DROP TABLE IF EXISTS temp.tie_digests",
    "CREATE TEMP TABLE tie_digests (old_rowid INTEGER PRIMARY KEY, tie_hash TEXT NOT NULL, \
     partition_hash TEXT NOT NULL)",
];

/// Store one row's digests: the row's rowid in the table set aside as `?1`,
/// its tie digest as `?2` and its partition key's as `?3`.
pub(crate) const STORE_TIE_DIGEST: &str =
    "INSERT INTO temp.tie_digests (old_rowid, tie_hash, partition_hash) VALUES (?1, ?2, ?3)";

/// Drop the table of digests once the rows have been copied.
pub(crate) const DROP_TIE_DIGESTS: &str = "DROP TABLE temp.tie_digests";

/// Copy every row of an index table set aside into the table that replaces
/// it, each with the digests stored for its rowid and every other column as
/// it is, in one statement.
///
/// The rows never leave SQLite: one statement for each row, which is what
/// this step first did, cost a statement journal apiece and took most of the
/// time. The join is a left one, so a row with no digest stored fails the
/// copy on the column's `NOT NULL` instead of being left out. A plain
/// `INSERT`, so two rows that would share a key fail it too rather than one
/// replacing the other.
pub(crate) fn copy_index_rows_with_tie_hash(index: &IndexTable<'_>, kind: IndexKind) -> String {
    let [pk, sk, base_pk, base_sk] = index_key_columns(kind);
    format!(
        "INSERT INTO \"{}\" ({pk}, {sk}, tie_hash, {base_pk}, {base_sk}, item_json, partition_hash) \
         SELECT o.{pk}, o.{sk}, d.tie_hash, o.{base_pk}, o.{base_sk}, o.item_json, d.partition_hash \
         FROM \"{}\" AS o LEFT JOIN temp.tie_digests AS d ON d.old_rowid = o.rowid",
        index.escaped(),
        super::names::escape(&index_table_set_aside(index))
    )
}

/// The page cache size, in the form the pragma reports it: pages when
/// positive, KiB when negative.
pub(crate) const CACHE_SIZE: &str = "PRAGMA cache_size";

/// The page cache while index tables are copied: 64 MiB. The copy appends to
/// the new table and inserts into its primary key index all over, and at the
/// 2 MiB SQLite starts with, that index is written out and read back many
/// times over once it outgrows the cache.
pub(crate) const COPY_CACHE_SIZE: i64 = -65_536;

/// Set the page cache size, in the form [`CACHE_SIZE`] reports it.
pub(crate) fn set_cache_size(size: i64) -> String {
    format!("PRAGMA cache_size = {size}")
}

/// Write the whole write-ahead log into the database file and cut the log
/// back to nothing. The wasm backend never switches a database to WAL mode,
/// so only the native one runs it.
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
pub(crate) const TRUNCATE_LOG: &str = "PRAGMA wal_checkpoint(TRUNCATE)";

/// Put an index table back the way a build before the tie digest made it,
/// keeping its rows: no tie digest, and keyed on the index key and the base
/// key alone. For tests, and the wasm harness, that open a database an
/// earlier build wrote.
#[cfg(any(test, feature = "wasm-harness"))]
pub(crate) fn index_table_before_tie_order(index: &IndexTable<'_>, kind: IndexKind) -> String {
    let [pk, sk, base_pk, base_sk] = index_key_columns(kind);
    let table = index.escaped();
    format!(
        "ALTER TABLE \"{table}\" RENAME TO \"{table}::as_made_now\";
         DROP INDEX \"{table}::base_key\";
         DROP INDEX IF EXISTS \"{table}::scan_order\";
         CREATE TABLE \"{table}\" (
             {pk} TEXT NOT NULL,
             {sk} TEXT NOT NULL DEFAULT '',
             {base_pk} TEXT NOT NULL,
             {base_sk} TEXT NOT NULL DEFAULT '',
             item_json TEXT NOT NULL,
             PRIMARY KEY ({pk}, {sk}, {base_pk}, {base_sk})
         );
         CREATE INDEX \"{table}::base_key\" ON \"{table}\" ({base_pk}, {base_sk});
         INSERT INTO \"{table}\" ({pk}, {sk}, {base_pk}, {base_sk}, item_json)
             SELECT {pk}, {sk}, {base_pk}, {base_sk}, item_json
             FROM \"{table}::as_made_now\" ORDER BY rowid;
         DROP TABLE \"{table}::as_made_now\";"
    )
}

/// The name of every table and index in the database, for the wasm harness
/// to report what an open left behind.
#[cfg(feature = "wasm-harness")]
pub(crate) const SCHEMA_OBJECT_NAMES: &str =
    "SELECT name FROM sqlite_master WHERE type IN ('table', 'index') ORDER BY name";

/// Drop an index table set aside.
pub(crate) fn drop_index_table_set_aside(index: &IndexTable<'_>) -> String {
    format!(
        "DROP TABLE \"{}\"",
        super::names::escape(&index_table_set_aside(index))
    )
}

/// Create a vector index shadow table plus its hash-value index, mirroring
/// the GSI physical-table convention. The batch drops any existing table of
/// that name first, so an orphaned shadow table left behind by a partial
/// failure or an older binary's DeleteTable can neither wedge recreation nor
/// leak stale rows into the fresh index.
///
/// One row per indexed base item, keyed by the base-table primary key:
/// `hash_value` holds the SearchSchema HASH attribute's value (empty when the
/// schema declares none), `vector_json` the f32-truncated vector copy,
/// `filter_json` the INLINE_FILTER attribute values, and `item_json` the
/// projected item copy.
pub fn create_vector_table(index: &IndexTable<'_>) -> (String, Vec<SqlParam<'static>>) {
    let escaped = index.escaped();
    let idx = format!("{}::hash_value", index.escaped());
    let sql = format!(
        "DROP TABLE IF EXISTS \"{escaped}\";
            CREATE TABLE \"{escaped}\" (
                table_pk TEXT NOT NULL,
                table_sk TEXT NOT NULL DEFAULT '',
                hash_value TEXT NOT NULL DEFAULT '',
                vector_json TEXT NOT NULL,
                filter_json TEXT NOT NULL DEFAULT '{{}}',
                item_json TEXT NOT NULL,
                entry_bytes INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (table_pk, table_sk)
            );
            CREATE INDEX IF NOT EXISTS \"{idx}\" ON \"{escaped}\" (hash_value);"
    );
    (sql, Vec::new())
}

/// Insert-or-replace statement for a vector shadow-table row, shared by
/// single and bulk insert.
pub fn vector_insert_sql(index: &IndexTable<'_>) -> String {
    format!(
        "INSERT OR REPLACE INTO \"{}\" (table_pk, table_sk, hash_value, vector_json, filter_json, item_json, entry_bytes) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        index.escaped()
    )
}

/// Bound parameters for one vector shadow-table row, matching
/// [`vector_insert_sql`].
pub fn vector_insert_params<'a>(
    table_pk: &'a str,
    table_sk: &'a str,
    hash_value: &'a str,
    vector_json: &'a str,
    filter_json: &'a str,
    item_json: &'a str,
    entry_bytes: i64,
) -> Vec<SqlParam<'a>> {
    vec![
        SqlParam::text(table_pk),
        SqlParam::text(table_sk),
        SqlParam::text(hash_value),
        SqlParam::text(vector_json),
        SqlParam::text(filter_json),
        SqlParam::text(item_json),
        SqlParam::Integer(entry_bytes),
    ]
}

/// Load the projected entries for a set of base-table keys, for the rows a
/// search actually returns.
///
/// The candidate scan deliberately leaves `item_json` behind, because a search
/// over a large index would otherwise materialise every projected entry only to
/// score it and drop it. The keys here are the post-`TopK` survivors, so this
/// reads at most `TopK` rows however many were scanned.
pub fn vector_items_for_keys<'a>(
    index: &IndexTable<'_>,
    keys: &'a [(String, String)],
) -> (String, Vec<SqlParam<'a>>) {
    let escaped = index.escaped();
    let placeholders: Vec<String> = (0..keys.len())
        .map(|i| format!("(?{}, ?{})", i * 2 + 1, i * 2 + 2))
        .collect();
    let sql = format!(
        "SELECT table_pk, table_sk, item_json FROM \"{escaped}\" \
         WHERE (table_pk, table_sk) IN ({})",
        placeholders.join(", ")
    );
    let mut params = Vec::with_capacity(keys.len() * 2);
    for (pk, sk) in keys {
        params.push(SqlParam::text(pk));
        params.push(SqlParam::text(sk));
    }
    (sql, params)
}

/// Delete a vector shadow-table row by base-table primary key, mirroring
/// [`delete_gsi_item`].
pub fn delete_vector_item<'a>(
    index: &IndexTable<'_>,
    table_pk: &'a str,
    table_sk: &'a str,
) -> (String, Vec<SqlParam<'a>>) {
    (
        format!(
            "DELETE FROM \"{}\" WHERE table_pk = ?1 AND table_sk = ?2",
            index.escaped()
        ),
        vec![SqlParam::text(table_pk), SqlParam::text(table_sk)],
    )
}

/// Load the candidate rows for a SearchVectors call: every row of the shadow
/// table, or one partition of it when the index's SearchSchema declares a
/// HASH element (the caller passes the key-string-encoded operand, matching
/// the encoding the write path stores in `hash_value`). Ordered by base-table
/// primary key so equal scores downstream tie-break deterministically
/// regardless of insertion order.
pub fn query_vector_candidates<'a>(
    index: &IndexTable<'_>,
    hash_value: Option<&'a str>,
) -> (String, Vec<SqlParam<'a>>) {
    let escaped = index.escaped();
    match hash_value {
        Some(hv) => (
            format!(
                "SELECT table_pk, table_sk, vector_json, filter_json, entry_bytes FROM \
                 \"{escaped}\" WHERE hash_value = ?1 ORDER BY table_pk ASC, table_sk ASC"
            ),
            vec![SqlParam::text(hv)],
        ),
        None => (
            format!(
                "SELECT table_pk, table_sk, vector_json, filter_json, entry_bytes FROM \
                 \"{escaped}\" ORDER BY table_pk ASC, table_sk ASC"
            ),
            Vec::new(),
        ),
    }
}

/// Drop a vector index shadow table if it exists.
pub fn drop_vector_table(index: &IndexTable<'_>) -> (String, Vec<SqlParam<'static>>) {
    (
        format!("DROP TABLE IF EXISTS \"{}\"", index.escaped()),
        Vec::new(),
    )
}

/// Count a GSI's entries and total their sizes, for a GSI that projects ALL.
/// Each entry is then the whole base item, whose DynamoDB size the base row
/// already stores, so this joins to the base table rather than reading every
/// entry's JSON. Returns two integer columns: the count, then the byte total.
pub fn gsi_count_and_size_from_base(
    table: DataTable<'_>,
    index: &IndexTable<'_>,
) -> (String, Vec<SqlParam<'static>>) {
    index_count_and_size_from_base(table, index, "table_pk", "table_sk")
}

/// Count a vector index's entries and total the billable size each write
/// stored with its entry: the index's `ItemCount` and `IndexSizeBytes`.
pub fn vector_count_and_size(index: &IndexTable<'_>) -> (String, Vec<SqlParam<'static>>) {
    (
        format!(
            "SELECT COUNT(*), COALESCE(SUM(entry_bytes), 0) FROM \"{}\"",
            index.escaped()
        ),
        Vec::new(),
    )
}

/// [`gsi_count_and_size_from_base`] for an LSI that projects ALL.
pub fn lsi_count_and_size_from_base(
    table: DataTable<'_>,
    index: &IndexTable<'_>,
) -> (String, Vec<SqlParam<'static>>) {
    index_count_and_size_from_base(table, index, "base_pk", "base_sk")
}

fn index_count_and_size_from_base(
    table: DataTable<'_>,
    index: &IndexTable<'_>,
    base_pk_col: &str,
    base_sk_col: &str,
) -> (String, Vec<SqlParam<'static>>) {
    (
        format!(
            "SELECT COUNT(*), COALESCE(SUM(b.item_size), 0) FROM \"{}\" i \
             JOIN \"{}\" b ON b.pk = i.{base_pk_col} AND b.sk = i.{base_sk_col}",
            index.escaped(),
            table.escaped()
        ),
        Vec::new(),
    )
}

/// The projected item JSON of every entry in a GSI, for sizing an index whose
/// entries are not whole items.
pub fn gsi_entries_item_json(index: &IndexTable<'_>) -> (String, Vec<SqlParam<'static>>) {
    (
        format!("SELECT item_json FROM \"{}\"", index.escaped()),
        Vec::new(),
    )
}

/// [`gsi_entries_item_json`] for an LSI.
pub fn lsi_entries_item_json(index: &IndexTable<'_>) -> (String, Vec<SqlParam<'static>>) {
    (
        format!("SELECT item_json FROM \"{}\"", index.escaped()),
        Vec::new(),
    )
}

/// Sum the JSON length of LSI rows for one partition key.
pub fn get_lsi_partition_size<'a>(
    index: &IndexTable<'_>,
    pk: &'a str,
) -> (String, Vec<SqlParam<'a>>) {
    (
        format!(
            "SELECT COALESCE(SUM(length(item_json)), 0) FROM \"{}\" WHERE pk = ?1",
            index.escaped()
        ),
        vec![SqlParam::text(pk)],
    )
}

// --- Queries (key condition + pagination) -------------------------------

/// Refuse an index read that names the base key it resumes after without
/// that key's tie digest.
///
/// Rows sharing an index key are ordered by the digest, so the cursor past
/// one of them is the index key, the digest and the base key together. The
/// builders below can only fall back to the index key when the digest is
/// missing, which resumes past every row sharing that key and so drops the
/// rest of the group without a word. A caller written before the digest
/// existed compiles unchanged when it fills the params with
/// `..Default::default()`, so the read fails here instead.
pub(crate) fn check_index_cursor(
    tie_hash: Option<&str>,
    base_pk: Option<&str>,
    base_sk: Option<&str>,
) -> Result<(), String> {
    if tie_hash.is_none() && base_pk.is_some() && base_sk.is_some() {
        return Err(
            "an index read that resumes after a base key (exclusive_start_base_pk and \
             exclusive_start_base_sk) needs that key's tie digest in \
             exclusive_start_tie_hash, from IndexDef::tie_hash. Without it the read \
             would skip the other rows sharing the index key."
                .to_string(),
        );
    }
    Ok(())
}

/// Query base-table items by partition key, with optional sort-key condition,
/// cursor, ordering, and limit. Returns `(pk, sk, item_json)` rows.
pub fn query_items<'a>(
    table: DataTable<'_>,
    pk: &'a str,
    params: &QueryParams<'a>,
) -> (String, Vec<SqlParam<'a>>) {
    let mut sql = format!(
        "SELECT pk, sk, item_json FROM \"{}\" WHERE pk = ?1",
        table.escaped()
    );
    let mut param_idx = 2;
    let mut out = vec![SqlParam::text(pk)];

    if let Some(cond) = params.sk_condition {
        sql.push(' ');
        sql.push_str(cond);
        for &p in params.sk_params {
            out.push(SqlParam::text(p));
            param_idx += 1;
        }
    }

    if let Some(start_sk) = params.exclusive_start_sk {
        if params.forward {
            sql.push_str(&format!(" AND sk > ?{param_idx}"));
        } else {
            sql.push_str(&format!(" AND sk < ?{param_idx}"));
        }
        out.push(SqlParam::text(start_sk));
    }

    sql.push_str(if params.forward {
        " ORDER BY sk ASC"
    } else {
        " ORDER BY sk DESC"
    });

    if let Some(lim) = params.limit {
        sql.push_str(&format!(" LIMIT {lim}"));
    }

    (sql, out)
}

/// Query a GSI by `gsi_pk`. The sort-key condition is rewritten from `sk` to
/// `gsi_sk`. Rows sharing an index key come back in `tie_hash` order, then
/// base key order, and pagination uses the same
/// `(gsi_sk, tie_hash, table_pk, table_sk)` as its cursor, so a page can end
/// inside such a group, as it must on a hash-only GSI.
pub fn query_gsi_items<'a>(
    index: &IndexTable<'_>,
    gsi_pk: &'a str,
    params: &QueryParams<'a>,
) -> (String, Vec<SqlParam<'a>>) {
    let mut sql = format!(
        "SELECT gsi_pk, gsi_sk, item_json FROM \"{}\" WHERE gsi_pk = ?1",
        index.escaped()
    );
    let mut param_idx = 2;
    let mut out = vec![SqlParam::text(gsi_pk)];

    if let Some(cond) = params.sk_condition {
        // The key-condition builder emits ` sk ` / ` sk>` bounds and `(sk `
        // inside range unions. All values are separate bound parameters.
        let gsi_cond = cond
            .replace(" sk ", " gsi_sk ")
            .replace("(sk ", "(gsi_sk ")
            .replace(" sk>", " gsi_sk>");
        sql.push(' ');
        sql.push_str(&gsi_cond);
        for &p in params.sk_params {
            out.push(SqlParam::text(p));
            param_idx += 1;
        }
    }

    if let (Some(start_sk), Some(start_tie_hash), Some(start_base_pk), Some(start_base_sk)) = (
        params.exclusive_start_sk,
        params.exclusive_start_tie_hash,
        params.exclusive_start_base_pk,
        params.exclusive_start_base_sk,
    ) {
        let op = if params.forward { ">" } else { "<" };
        sql.push_str(&format!(
            " AND (gsi_sk, tie_hash, table_pk, table_sk) {op} (?{}, ?{}, ?{}, ?{})",
            param_idx,
            param_idx + 1,
            param_idx + 2,
            param_idx + 3
        ));
        out.push(SqlParam::text(start_sk));
        out.push(SqlParam::text(start_tie_hash));
        out.push(SqlParam::text(start_base_pk));
        out.push(SqlParam::text(start_base_sk));
    } else if let Some(start_sk) = params.exclusive_start_sk {
        if params.forward {
            sql.push_str(&format!(" AND gsi_sk > ?{param_idx}"));
        } else {
            sql.push_str(&format!(" AND gsi_sk < ?{param_idx}"));
        }
        out.push(SqlParam::text(start_sk));
    }

    sql.push_str(if params.forward {
        " ORDER BY gsi_sk ASC, tie_hash ASC, table_pk ASC, table_sk ASC"
    } else {
        " ORDER BY gsi_sk DESC, tie_hash DESC, table_pk DESC, table_sk DESC"
    });

    if let Some(lim) = params.limit {
        sql.push_str(&format!(" LIMIT {lim}"));
    }

    (sql, out)
}

/// Query an LSI by base partition key. Rows sharing an index key come back in
/// `tie_hash` order, then base key order, and the pagination cursor is the
/// same `(sk, tie_hash, base_pk, base_sk)`.
pub fn query_lsi_items<'a>(
    index: &IndexTable<'_>,
    pk: &'a str,
    params: &QueryParams<'a>,
) -> (String, Vec<SqlParam<'a>>) {
    let mut sql = format!(
        "SELECT pk, sk, item_json FROM \"{}\" WHERE pk = ?1",
        index.escaped()
    );
    let mut param_idx = 2;
    let mut out = vec![SqlParam::text(pk)];

    if let Some(cond) = params.sk_condition {
        sql.push(' ');
        sql.push_str(cond);
        for &p in params.sk_params {
            out.push(SqlParam::text(p));
            param_idx += 1;
        }
    }

    if let (Some(start_sk), Some(start_tie_hash), Some(start_base_pk), Some(start_base_sk)) = (
        params.exclusive_start_sk,
        params.exclusive_start_tie_hash,
        params.exclusive_start_base_pk,
        params.exclusive_start_base_sk,
    ) {
        let op = if params.forward { ">" } else { "<" };
        sql.push_str(&format!(
            " AND (sk, tie_hash, base_pk, base_sk) {op} (?{}, ?{}, ?{}, ?{})",
            param_idx,
            param_idx + 1,
            param_idx + 2,
            param_idx + 3
        ));
        out.push(SqlParam::text(start_sk));
        out.push(SqlParam::text(start_tie_hash));
        out.push(SqlParam::text(start_base_pk));
        out.push(SqlParam::text(start_base_sk));
    } else if let Some(start_sk) = params.exclusive_start_sk {
        if params.forward {
            sql.push_str(&format!(" AND sk > ?{param_idx}"));
        } else {
            sql.push_str(&format!(" AND sk < ?{param_idx}"));
        }
        out.push(SqlParam::text(start_sk));
    }

    sql.push_str(if params.forward {
        " ORDER BY sk ASC, tie_hash ASC, base_pk ASC, base_sk ASC"
    } else {
        " ORDER BY sk DESC, tie_hash DESC, base_pk DESC, base_sk DESC"
    });

    if let Some(lim) = params.limit {
        sql.push_str(&format!(" LIMIT {lim}"));
    }

    (sql, out)
}

// --- Scans (pagination + parallel segments) -----------------------------

/// The order a scan reads rows in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanOrder {
    /// The key the table or index is stored by. Dynoxide's walks of its own
    /// tables read in it, as does a scan through the public `scan_*` methods
    /// unless it is parallel.
    Key,
    /// The order a DynamoDB Scan reads in: by the digest of each row's
    /// partition key (see `crate::storage::partition_key_digest`), then its
    /// key, then, on an index, its tie digest and base key. A parallel scan
    /// always reads in it.
    Digest,
}

/// The order a scan with `params` reads in: [`ScanOrder::Digest`] when it is
/// parallel, as segments are ranges of digests, and `order` otherwise.
pub(crate) fn scan_order_of(params: &ScanParams<'_>, order: ScanOrder) -> ScanOrder {
    if params.segment.is_some() && params.total_segments.is_some() {
        ScanOrder::Digest
    } else {
        order
    }
}

/// Refuse a scan cursor the read can't resume from exactly. An index read
/// that resumes after a base key needs that key's tie digest (see
/// [`check_index_cursor`]). A read of an index in digest order needs the
/// whole of its order to resume in: the digest of the partition key the
/// cursor names in `exclusive_start_digest`, from `IndexDef::partition_hash`,
/// beside the tie digest and the base key. A table read works its digest out
/// from the key.
pub(crate) fn check_scan_cursor(
    params: &ScanParams<'_>,
    order: ScanOrder,
    index: bool,
) -> Result<(), String> {
    if !index {
        return Ok(());
    }
    check_index_cursor(
        params.exclusive_start_tie_hash,
        params.exclusive_start_base_pk,
        params.exclusive_start_base_sk,
    )?;
    let resumes = params.exclusive_start_pk.is_some() && params.exclusive_start_sk.is_some();
    let whole = params.exclusive_start_digest.is_some()
        && params.exclusive_start_tie_hash.is_some()
        && params.exclusive_start_base_pk.is_some()
        && params.exclusive_start_base_sk.is_some();
    if resumes && !whole && scan_order_of(params, order) == ScanOrder::Digest {
        return Err(
            "an index scan in digest order, as every parallel scan is, resumes only from \
             a whole cursor: exclusive_start_digest (from IndexDef::partition_hash), \
             exclusive_start_tie_hash, exclusive_start_base_pk and exclusive_start_base_sk \
             beside the index key. Without them it would skip or repeat rows."
                .to_string(),
        );
    }
    Ok(())
}

/// The condition that keeps a parallel scan to the digests of its segment
/// (see [`crate::storage::segment_bounds`]) in `column`, which holds them as
/// 32 lower-case hex characters, so text order is their numeric order. The
/// first segment has no lower bound, so an item stored with an empty digest,
/// whose key could not be read back, still falls in one. The last has no
/// upper bound, as it runs to the largest digest.
fn segment_condition<'a>(
    column: &str,
    segment: u32,
    total_segments: u32,
    param_idx: &mut usize,
    out: &mut Vec<SqlParam<'a>>,
) -> String {
    let (start, end) = crate::storage::segment_bounds(segment, total_segments);
    let mut bounds = Vec::new();
    if segment > 0 {
        bounds.push(format!("{column} >= ?{param_idx}"));
        out.push(SqlParam::text(format!("{start:032x}")));
        *param_idx += 1;
    }
    if segment + 1 < total_segments {
        bounds.push(format!("{column} <= ?{param_idx}"));
        out.push(SqlParam::text(format!("{end:032x}")));
        *param_idx += 1;
    }
    if bounds.is_empty() {
        "1".to_string()
    } else {
        bounds.join(" AND ")
    }
}

/// `(a, b, ...) > (?n, ?n+1, ...)` over `columns`, binding `values` in order.
fn after_cursor<'a>(
    columns: &[&str],
    values: Vec<SqlParam<'a>>,
    param_idx: &mut usize,
    out: &mut Vec<SqlParam<'a>>,
) -> String {
    let marks: Vec<String> = (0..columns.len())
        .map(|i| format!("?{}", *param_idx + i))
        .collect();
    *param_idx += columns.len();
    out.extend(values);
    format!("({}) > ({})", columns.join(", "), marks.join(", "))
}

/// Finish a scan statement: its conditions, its order and its limit.
fn finish_scan(
    mut sql: String,
    where_clauses: &[String],
    order_by: &[&str],
    limit: Option<usize>,
) -> String {
    if !where_clauses.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&where_clauses.join(" AND "));
    }
    sql.push_str(" ORDER BY ");
    sql.push_str(&order_by.join(", "));
    if let Some(limit) = limit {
        sql.push_str(&format!(" LIMIT {limit}"));
    }
    sql
}

/// Scan base-table items in key order, or in digest order when parallel. See
/// [`scan_items_in`].
pub fn scan_items<'a>(
    table: DataTable<'_>,
    params: &ScanParams<'a>,
) -> (String, Vec<SqlParam<'a>>) {
    scan_items_in(table, params, ScanOrder::Key)
}

/// Scan base-table items in `order`, each row `(pk, sk, item_json,
/// hash_prefix)`. In digest order a cursor resumes after
/// `(hash_prefix, pk, sk)`, the digest taken from `exclusive_start_digest` or
/// else worked out from `exclusive_start_pk` as a write of it stores it, so
/// it holds after the item the key names is deleted. The index on
/// `(hash_prefix, pk, sk)` serves the order.
pub fn scan_items_in<'a>(
    table: DataTable<'_>,
    params: &ScanParams<'a>,
    order: ScanOrder,
) -> (String, Vec<SqlParam<'a>>) {
    let order = scan_order_of(params, order);
    let sql = format!(
        "SELECT pk, sk, item_json, hash_prefix FROM \"{}\"",
        table.escaped()
    );
    let mut out: Vec<SqlParam<'a>> = Vec::new();
    let mut where_clauses: Vec<String> = Vec::new();
    let mut param_idx = 1;

    if let (Some(start_pk), Some(start_sk)) = (params.exclusive_start_pk, params.exclusive_start_sk)
    {
        where_clauses.push(match order {
            ScanOrder::Digest => {
                let digest = match params.exclusive_start_digest {
                    Some(digest) => SqlParam::text(digest),
                    None => SqlParam::text(crate::storage::base_row_digest(start_pk)),
                };
                after_cursor(
                    &["hash_prefix", "pk", "sk"],
                    vec![digest, SqlParam::text(start_pk), SqlParam::text(start_sk)],
                    &mut param_idx,
                    &mut out,
                )
            }
            ScanOrder::Key => after_cursor(
                &["pk", "sk"],
                vec![SqlParam::text(start_pk), SqlParam::text(start_sk)],
                &mut param_idx,
                &mut out,
            ),
        });
    }

    if let (Some(segment), Some(total)) = (params.segment, params.total_segments) {
        where_clauses.push(segment_condition(
            "hash_prefix",
            segment,
            total,
            &mut param_idx,
            &mut out,
        ));
    }

    let order_by: &[&str] = match order {
        ScanOrder::Digest => &["hash_prefix", "pk", "sk"],
        ScanOrder::Key => &["pk", "sk"],
    };
    (
        finish_scan(sql, &where_clauses, order_by, params.limit),
        out,
    )
}

/// Scan a GSI in key order, or in digest order when parallel. See
/// [`scan_gsi_items_in`].
pub fn scan_gsi_items<'a>(
    index: &IndexTable<'_>,
    params: &ScanParams<'a>,
) -> (String, Vec<SqlParam<'a>>) {
    scan_gsi_items_in(index, params, ScanOrder::Key)
}

/// Scan a GSI in `order`, each row `(gsi_pk, gsi_sk, item_json,
/// partition_hash)`. Key order is the index key, with rows sharing it in
/// `tie_hash` order and then base key order. Digest order puts the digest of
/// each entry's partition key first, and resumes only from the whole of it
/// (see `check_scan_cursor`). The index on that order serves it.
pub fn scan_gsi_items_in<'a>(
    index: &IndexTable<'_>,
    params: &ScanParams<'a>,
    order: ScanOrder,
) -> (String, Vec<SqlParam<'a>>) {
    scan_index_in(
        index,
        params,
        order,
        ["gsi_pk", "gsi_sk", "table_pk", "table_sk"],
    )
}

/// Scan an LSI in key order, or in digest order when parallel. See
/// [`scan_lsi_items_in`].
pub fn scan_lsi_items<'a>(
    index: &IndexTable<'_>,
    params: &ScanParams<'a>,
) -> (String, Vec<SqlParam<'a>>) {
    scan_lsi_items_in(index, params, ScanOrder::Key)
}

/// Scan an LSI in `order`, each row `(pk, sk, item_json, partition_hash)`,
/// as [`scan_gsi_items_in`] scans a GSI. An LSI entry's partition key is the
/// table's.
pub fn scan_lsi_items_in<'a>(
    index: &IndexTable<'_>,
    params: &ScanParams<'a>,
    order: ScanOrder,
) -> (String, Vec<SqlParam<'a>>) {
    scan_index_in(index, params, order, ["pk", "sk", "base_pk", "base_sk"])
}

/// [`scan_gsi_items_in`] and [`scan_lsi_items_in`], over an index table whose
/// index key, base key columns are `[pk, sk, base_pk, base_sk]`.
fn scan_index_in<'a>(
    index: &IndexTable<'_>,
    params: &ScanParams<'a>,
    order: ScanOrder,
    [pk, sk, base_pk, base_sk]: [&str; 4],
) -> (String, Vec<SqlParam<'a>>) {
    let order = scan_order_of(params, order);
    let sql = format!(
        "SELECT {pk}, {sk}, item_json, partition_hash FROM \"{}\"",
        index.escaped()
    );
    let mut out: Vec<SqlParam<'a>> = Vec::new();
    let mut where_clauses: Vec<String> = Vec::new();
    let mut param_idx = 1;

    if let (Some(start_pk), Some(start_sk)) = (params.exclusive_start_pk, params.exclusive_start_sk)
    {
        let whole = params
            .exclusive_start_tie_hash
            .zip(params.exclusive_start_base_pk)
            .zip(params.exclusive_start_base_sk)
            .map(|((tie_hash, base_pk), base_sk)| (tie_hash, base_pk, base_sk));
        where_clauses.push(match (order, whole) {
            (ScanOrder::Digest, whole) => {
                // `check_scan_cursor` refuses a cursor without every part.
                let (tie_hash, start_base_pk, start_base_sk) = whole.unwrap_or_default();
                after_cursor(
                    &["partition_hash", pk, sk, "tie_hash", base_pk, base_sk],
                    vec![
                        SqlParam::text(params.exclusive_start_digest.unwrap_or_default()),
                        SqlParam::text(start_pk),
                        SqlParam::text(start_sk),
                        SqlParam::text(tie_hash),
                        SqlParam::text(start_base_pk),
                        SqlParam::text(start_base_sk),
                    ],
                    &mut param_idx,
                    &mut out,
                )
            }
            (ScanOrder::Key, Some((tie_hash, start_base_pk, start_base_sk))) => after_cursor(
                &[pk, sk, "tie_hash", base_pk, base_sk],
                vec![
                    SqlParam::text(start_pk),
                    SqlParam::text(start_sk),
                    SqlParam::text(tie_hash),
                    SqlParam::text(start_base_pk),
                    SqlParam::text(start_base_sk),
                ],
                &mut param_idx,
                &mut out,
            ),
            (ScanOrder::Key, None) => after_cursor(
                &[pk, sk],
                vec![SqlParam::text(start_pk), SqlParam::text(start_sk)],
                &mut param_idx,
                &mut out,
            ),
        });
    }

    if let (Some(segment), Some(total)) = (params.segment, params.total_segments) {
        where_clauses.push(segment_condition(
            "partition_hash",
            segment,
            total,
            &mut param_idx,
            &mut out,
        ));
    }

    let order_by: Vec<&str> = match order {
        ScanOrder::Digest => vec!["partition_hash", pk, sk, "tie_hash", base_pk, base_sk],
        ScanOrder::Key => vec![pk, sk, "tie_hash", base_pk, base_sk],
    };
    (
        finish_scan(sql, &where_clauses, &order_by, params.limit),
        out,
    )
}

#[cfg(all(test, any(feature = "native-sqlite", feature = "_has-encryption")))]
mod tests {
    use super::*;

    /// Names that differ only in case, Dynoxide's own tables in other cases,
    /// `sqlite_` names, and names outside ASCII.
    const NAMES: [&str; 12] = [
        "Users",
        "users",
        "USERS",
        "_tables",
        "_TABLES",
        "_config",
        "_stream_records",
        "sqlite_x",
        "SQLITE_X",
        "a.b-c_0",
        "é ü 😀",
        "É Ü 😀",
    ];

    #[test]
    fn an_encoded_name_starts_t_and_holds_no_upper_case_letter() {
        let long = "A".repeat(255);
        for name in NAMES.iter().copied().chain([long.as_str()]) {
            let table = encoded_table_name(name);
            assert!(table.starts_with("t::"), "{table}");
            assert_eq!(table.len(), 3 + 2 * name.len(), "{name}");
            for kind in IndexKind::ALL {
                let index = encoded_index_name(name, kind, name);
                assert!(index.starts_with("t::"), "{index}");
                assert!(index.starts_with(&format!("{table}::{}::", kind.as_str())));
                for encoded in [&table, &index] {
                    assert!(
                        !encoded.chars().any(|c| c.is_uppercase()),
                        "{encoded} holds an upper-case letter"
                    );
                }
            }
        }
        assert_eq!(encoded_table_name("Users"), "t::5573657273");
        assert_eq!(
            encoded_index_name("Users", IndexKind::Gsi, "byG"),
            "t::5573657273::gsi::627947"
        );
        assert_eq!(encoded_table_name("é"), "t::c3a9");
    }

    #[test]
    fn distinct_names_encode_to_names_distinct_ignoring_case() {
        let mut seen = std::collections::HashMap::new();
        let mut count = 0;
        for table in NAMES {
            let mut encoded = vec![encoded_table_name(table)];
            for kind in IndexKind::ALL {
                for index in NAMES {
                    encoded.push(encoded_index_name(table, kind, index));
                }
            }
            for (i, name) in encoded.into_iter().enumerate() {
                count += 1;
                let what = (table, i);
                if let Some(earlier) = seen.insert(name.to_ascii_lowercase(), what) {
                    panic!("{name} encodes both {earlier:?} and {what:?}");
                }
            }
        }
        assert_eq!(count, NAMES.len() * (1 + 3 * NAMES.len()));
        // Where a table name ends and an index name begins is kept.
        assert_ne!(
            encoded_index_name("ab", IndexKind::Gsi, "c"),
            encoded_index_name("a", IndexKind::Gsi, "bc")
        );
    }

    /// The GSI, LSI and vector builders, given an index stored under its
    /// encoded name, name that table and an SQLite index after it.
    #[test]
    fn the_index_builders_name_the_stored_table() {
        let encoded = |kind| {
            let json = format!(
                r#"{{"{}":"{}"}}"#,
                index_tables_key(kind, "byG"),
                encoded_index_name("Users", kind, "byG")
            );
            super::super::names::index_table(
                "Users",
                Some("t::5573657273"),
                Some(&json),
                kind,
                "byG",
            )
            .unwrap()
            .into_owned()
        };
        let (gsi, lsi, vector) = (
            encoded(IndexKind::Gsi),
            encoded(IndexKind::Lsi),
            encoded(IndexKind::Vector),
        );
        for (kind, sql, suffix) in [
            (IndexKind::Gsi, create_gsi_table(&gsi).0, "base_key"),
            (IndexKind::Lsi, create_lsi_table(&lsi).0, "base_key"),
            (
                IndexKind::Vector,
                create_vector_table(&vector).0,
                "hash_value",
            ),
        ] {
            let name = encoded_index_name("Users", kind, "byG");
            assert!(sql.contains(&format!("CREATE TABLE \"{name}\"")), "{sql}");
            assert!(
                sql.contains(&format!("\"{name}::{suffix}\" ON \"{name}\"")),
                "{sql}"
            );
        }
        assert!(gsi_insert_sql(&gsi).contains("\"t::5573657273::gsi::627947\""));
        assert!(lsi_insert_sql(&lsi).contains("\"t::5573657273::lsi::627947\""));
        assert!(vector_insert_sql(&vector).contains("\"t::5573657273::vector::627947\""));
    }

    #[test]
    fn the_metadata_column_lists_agree_on_every_position() {
        let full: Vec<&str> = TABLE_METADATA_COLUMNS.split(',').map(str::trim).collect();
        let before: Vec<&str> = TABLE_METADATA_COLUMNS_BEFORE_PHYSICAL_NAMES
            .split(',')
            .map(str::trim)
            .collect();
        assert_eq!(full.len(), 22);
        assert_eq!(full.len(), before.len());
        assert_eq!(full[..20], before[..20]);
        assert_eq!(full[20..], ["physical_name", "index_tables"]);
        assert_eq!(
            before[20..],
            ["NULL AS physical_name", "NULL AS index_tables"]
        );
        assert!(
            get_table_metadata("T", false)
                .0
                .contains("NULL AS physical_name")
        );
        assert!(
            get_table_metadata("T", true)
                .0
                .contains(", physical_name, index_tables FROM")
        );
    }

    #[test]
    fn escape_doubles_quotes() {
        assert_eq!(super::super::names::escape("plain"), "plain");
        assert_eq!(super::super::names::escape(r#"a"b"#), r#"a""b"#);
    }

    #[test]
    fn get_item_builds_keyed_select() {
        let (sql, params) = get_item(DataTable::named("Orders"), "pk1", "sk1");
        assert_eq!(
            sql,
            "SELECT item_json FROM \"Orders\" WHERE pk = ?1 AND sk = ?2"
        );
        assert_eq!(params, vec![SqlParam::text("pk1"), SqlParam::text("sk1")]);
    }

    #[test]
    fn put_item_binds_five_params_in_order() {
        let (sql, params) = put_item(DataTable::named("T"), "S:p", "s", "{}", 42);
        assert!(sql.contains("INSERT OR REPLACE INTO \"T\""));
        assert!(sql.contains("(SELECT cached_at FROM \"T\" WHERE pk = ?1 AND sk = ?2)"));
        assert_eq!(
            params,
            vec![
                SqlParam::text("S:p"),
                SqlParam::text("s"),
                SqlParam::text("{}"),
                SqlParam::Integer(42),
                SqlParam::text(crate::storage::compute_hash_prefix(
                    &crate::types::AttributeValue::S("p".into())
                )),
            ]
        );
        // A partition key string that does not read back as a key stores no
        // digest.
        let (_, params) = put_item(DataTable::named("T"), "X:p", "s", "{}", 42);
        assert_eq!(params[4], SqlParam::text(""));
    }

    #[test]
    fn insert_table_metadata_maps_optionals_to_null() {
        let m = CreateTableMetadata {
            table_name: "T",
            key_schema: "[]",
            attribute_definitions: "[]",
            created_at: 7,
            deletion_protection_enabled: true,
            ..Default::default()
        };
        let (sql, params) = insert_table_metadata(&m);
        assert!(sql.starts_with("INSERT INTO _tables"));
        assert_eq!(params.len(), 14);
        assert_eq!(params[0], SqlParam::text("T"));
        assert_eq!(params[3], SqlParam::Null); // gsi_definitions: None
        assert_eq!(params[6], SqlParam::Integer(7)); // created_at
        assert_eq!(params[9], SqlParam::Integer(1)); // deletion_protection_enabled
        assert_eq!(params[11], SqlParam::Null); // on_demand_throughput: None
        // table_id is a freshly generated v4 UUID, so assert its shape, not value.
        match &params[12] {
            SqlParam::Text(id) => assert_eq!(id.len(), 36),
            other => panic!("table_id should be bound as text, got {other:?}"),
        }
        assert_eq!(params[13], SqlParam::Null); // vector_index_definitions: None
    }

    #[test]
    fn sqlparam_round_trips_through_rusqlite() {
        // The native binding path: a SqlParam bound into a statement reads back
        // as the same value. This is the half of the conversion testable
        // without a browser; the JS-value half lives in the wasm backend.
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute(
            "CREATE TABLE t (a TEXT, b INTEGER, c REAL, d BLOB, e TEXT)",
            [],
        )
        .unwrap();
        let params = [
            SqlParam::text("hello"),
            SqlParam::Integer(-9),
            SqlParam::Real(1.5),
            SqlParam::Blob(vec![1, 2, 3].into()),
            SqlParam::Null,
        ];
        conn.execute(
            "INSERT INTO t (a, b, c, d, e) VALUES (?1, ?2, ?3, ?4, ?5)",
            rusqlite::params_from_iter(params.iter()),
        )
        .unwrap();
        let (a, b, c, d, e): (String, i64, f64, Vec<u8>, Option<String>) = conn
            .query_row("SELECT a, b, c, d, e FROM t", [], |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            })
            .unwrap();
        assert_eq!(a, "hello");
        assert_eq!(b, -9);
        assert_eq!(c, 1.5);
        assert_eq!(d, vec![1, 2, 3]);
        assert_eq!(e, None);
    }

    #[test]
    fn query_items_combines_sk_condition_cursor_and_limit() {
        let params = QueryParams {
            sk_condition: Some("AND sk BETWEEN ?2 AND ?3"),
            sk_params: &["a", "b"],
            forward: true,
            limit: Some(5),
            exclusive_start_sk: Some("c"),
            ..Default::default()
        };
        let (sql, out) = query_items(DataTable::named("T"), "u1", &params);
        assert_eq!(
            sql,
            "SELECT pk, sk, item_json FROM \"T\" WHERE pk = ?1 AND sk BETWEEN ?2 AND ?3 AND sk > ?4 ORDER BY sk ASC LIMIT 5"
        );
        assert_eq!(
            out,
            vec![
                SqlParam::text("u1"),
                SqlParam::text("a"),
                SqlParam::text("b"),
                SqlParam::text("c"),
            ]
        );
    }

    #[test]
    fn query_items_reverse_uses_descending_cursor_and_order() {
        let params = QueryParams {
            forward: false,
            exclusive_start_sk: Some("c"),
            ..Default::default()
        };
        let (sql, out) = query_items(DataTable::named("T"), "u1", &params);
        assert_eq!(
            sql,
            "SELECT pk, sk, item_json FROM \"T\" WHERE pk = ?1 AND sk < ?2 ORDER BY sk DESC"
        );
        assert_eq!(out, vec![SqlParam::text("u1"), SqlParam::text("c")]);
    }

    #[test]
    fn query_gsi_items_rewrites_sk_to_gsi_sk_and_paginates_composite() {
        let params = QueryParams {
            sk_condition: Some("AND sk > ?2"),
            sk_params: &["m"],
            forward: true,
            exclusive_start_sk: Some("s"),
            exclusive_start_tie_hash: Some("th"),
            exclusive_start_base_pk: Some("bp"),
            exclusive_start_base_sk: Some("bs"),
            ..Default::default()
        };
        let (sql, out) = query_gsi_items(
            &IndexTable::named("Orders", IndexKind::Gsi, "byStatus"),
            "OPEN",
            &params,
        );
        assert_eq!(
            sql,
            "SELECT gsi_pk, gsi_sk, item_json FROM \"Orders::gsi::byStatus\" WHERE gsi_pk = ?1 AND gsi_sk > ?2 AND (gsi_sk, tie_hash, table_pk, table_sk) > (?3, ?4, ?5, ?6) ORDER BY gsi_sk ASC, tie_hash ASC, table_pk ASC, table_sk ASC"
        );
        assert_eq!(
            out,
            vec![
                SqlParam::text("OPEN"),
                SqlParam::text("m"),
                SqlParam::text("s"),
                SqlParam::text("th"),
                SqlParam::text("bp"),
                SqlParam::text("bs"),
            ]
        );
    }

    #[test]
    fn query_gsi_items_backwards_reverses_every_ordering_column() {
        let params = QueryParams {
            forward: false,
            limit: Some(2),
            exclusive_start_sk: Some("s"),
            exclusive_start_tie_hash: Some("th"),
            exclusive_start_base_pk: Some("bp"),
            exclusive_start_base_sk: Some("bs"),
            ..Default::default()
        };
        let (sql, out) = query_gsi_items(
            &IndexTable::named("Orders", IndexKind::Gsi, "byStatus"),
            "OPEN",
            &params,
        );
        assert_eq!(
            sql,
            "SELECT gsi_pk, gsi_sk, item_json FROM \"Orders::gsi::byStatus\" WHERE gsi_pk = ?1 AND (gsi_sk, tie_hash, table_pk, table_sk) < (?2, ?3, ?4, ?5) ORDER BY gsi_sk DESC, tie_hash DESC, table_pk DESC, table_sk DESC LIMIT 2"
        );
        assert_eq!(
            out,
            vec![
                SqlParam::text("OPEN"),
                SqlParam::text("s"),
                SqlParam::text("th"),
                SqlParam::text("bp"),
                SqlParam::text("bs"),
            ]
        );
    }

    #[test]
    fn query_lsi_items_paginates_composite_cursor() {
        let params = QueryParams {
            forward: true,
            limit: Some(3),
            exclusive_start_sk: Some("s"),
            exclusive_start_tie_hash: Some("th"),
            exclusive_start_base_pk: Some("bp"),
            exclusive_start_base_sk: Some("bs"),
            ..Default::default()
        };
        let (sql, out) = query_lsi_items(
            &IndexTable::named("T", IndexKind::Lsi, "lsi1"),
            "p1",
            &params,
        );
        assert_eq!(
            sql,
            "SELECT pk, sk, item_json FROM \"T::lsi::lsi1\" WHERE pk = ?1 AND (sk, tie_hash, base_pk, base_sk) > (?2, ?3, ?4, ?5) ORDER BY sk ASC, tie_hash ASC, base_pk ASC, base_sk ASC LIMIT 3"
        );
        assert_eq!(
            out,
            vec![
                SqlParam::text("p1"),
                SqlParam::text("s"),
                SqlParam::text("th"),
                SqlParam::text("bp"),
                SqlParam::text("bs"),
            ]
        );
    }

    #[test]
    fn query_lsi_items_backwards_reverses_every_ordering_column() {
        let params = QueryParams {
            forward: false,
            exclusive_start_sk: Some("s"),
            exclusive_start_tie_hash: Some("th"),
            exclusive_start_base_pk: Some("bp"),
            exclusive_start_base_sk: Some("bs"),
            ..Default::default()
        };
        let (sql, out) = query_lsi_items(
            &IndexTable::named("T", IndexKind::Lsi, "lsi1"),
            "p1",
            &params,
        );
        assert_eq!(
            sql,
            "SELECT pk, sk, item_json FROM \"T::lsi::lsi1\" WHERE pk = ?1 AND (sk, tie_hash, base_pk, base_sk) < (?2, ?3, ?4, ?5) ORDER BY sk DESC, tie_hash DESC, base_pk DESC, base_sk DESC"
        );
        assert_eq!(
            out,
            vec![
                SqlParam::text("p1"),
                SqlParam::text("s"),
                SqlParam::text("th"),
                SqlParam::text("bp"),
                SqlParam::text("bs"),
            ]
        );
    }

    /// The bounds of a segment, as the statement binds them.
    fn bound(value: u128) -> SqlParam<'static> {
        SqlParam::text(format!("{value:032x}"))
    }

    #[test]
    fn a_parallel_table_scan_reads_its_segment_in_digest_order() {
        let params = ScanParams {
            segment: Some(1),
            total_segments: Some(4),
            ..Default::default()
        };
        let (sql, out) = scan_items(DataTable::named("T"), &params);
        assert_eq!(
            sql,
            "SELECT pk, sk, item_json, hash_prefix FROM \"T\" WHERE hash_prefix >= ?1 AND \
             hash_prefix <= ?2 ORDER BY hash_prefix, pk, sk"
        );
        let (start, end) = crate::storage::segment_bounds(1, 4);
        assert_eq!(out, vec![bound(start), bound(end)]);
        // The same read, asked for in digest order without segments, reads
        // the whole table in that order.
        let (sql, out) = scan_items_in(
            DataTable::named("T"),
            &ScanParams {
                limit: Some(5),
                ..Default::default()
            },
            ScanOrder::Digest,
        );
        assert_eq!(
            sql,
            "SELECT pk, sk, item_json, hash_prefix FROM \"T\" ORDER BY hash_prefix, pk, sk \
             LIMIT 5"
        );
        assert!(out.is_empty());
        // And in key order it reads by key.
        let (sql, _) = scan_items(DataTable::named("T"), &ScanParams::default());
        assert_eq!(
            sql,
            "SELECT pk, sk, item_json, hash_prefix FROM \"T\" ORDER BY pk, sk"
        );
    }

    #[test]
    fn a_table_scan_resumes_after_the_digest_of_its_starting_key() {
        let cursor = ScanParams {
            exclusive_start_pk: Some("S:a"),
            exclusive_start_sk: Some(""),
            segment: Some(0),
            total_segments: Some(2),
            ..Default::default()
        };
        let (sql, out) = scan_items(DataTable::named("T"), &cursor);
        assert_eq!(
            sql,
            "SELECT pk, sk, item_json, hash_prefix FROM \"T\" WHERE (hash_prefix, pk, sk) > \
             (?1, ?2, ?3) AND hash_prefix <= ?4 ORDER BY hash_prefix, pk, sk"
        );
        // Worked out from the key as a write stores it, so it holds after the
        // item is deleted.
        let digest =
            crate::storage::compute_hash_prefix(&crate::types::AttributeValue::S("a".into()));
        let (_, end) = crate::storage::segment_bounds(0, 2);
        assert_eq!(
            out,
            vec![
                SqlParam::text(digest),
                SqlParam::text("S:a"),
                SqlParam::text(""),
                bound(end),
            ]
        );
        // A digest given with the cursor is the one bound.
        let (_, out) = scan_items(
            DataTable::named("T"),
            &ScanParams {
                exclusive_start_digest: Some("given"),
                ..cursor
            },
        );
        assert_eq!(out[0], SqlParam::text("given"));
    }

    #[test]
    fn the_first_and_last_segments_are_open_at_their_outer_ends() {
        for (segment, total, condition, bounds) in [
            (0, 1, "WHERE 1 ORDER", 0),
            (0, 3, "WHERE hash_prefix <= ?1 ORDER", 1),
            (2, 3, "WHERE hash_prefix >= ?1 ORDER", 1),
            (999_999, 1_000_000, "WHERE hash_prefix >= ?1 ORDER", 1),
        ] {
            let params = ScanParams {
                segment: Some(segment),
                total_segments: Some(total),
                ..Default::default()
            };
            let (sql, out) = scan_items(DataTable::named("T"), &params);
            assert!(sql.contains(condition), "{segment} of {total}: {sql}");
            assert_eq!(out.len(), bounds, "{segment} of {total}");
        }
    }

    #[test]
    fn a_gsi_scan_in_digest_order_resumes_after_its_whole_order() {
        let params = ScanParams {
            exclusive_start_pk: Some("gp"),
            exclusive_start_sk: Some("gs"),
            exclusive_start_tie_hash: Some("th"),
            exclusive_start_base_pk: Some("bp"),
            exclusive_start_base_sk: Some("bs"),
            exclusive_start_digest: Some("dg"),
            segment: Some(2),
            total_segments: Some(5),
            ..Default::default()
        };
        let (sql, out) = scan_gsi_items(&IndexTable::named("O", IndexKind::Gsi, "byX"), &params);
        assert_eq!(
            sql,
            "SELECT gsi_pk, gsi_sk, item_json, partition_hash FROM \"O::gsi::byX\" WHERE \
             (partition_hash, gsi_pk, gsi_sk, tie_hash, table_pk, table_sk) > (?1, ?2, ?3, \
             ?4, ?5, ?6) AND partition_hash >= ?7 AND partition_hash <= ?8 ORDER BY \
             partition_hash, gsi_pk, gsi_sk, tie_hash, table_pk, table_sk"
        );
        let (start, end) = crate::storage::segment_bounds(2, 5);
        assert_eq!(
            out,
            vec![
                SqlParam::text("dg"),
                SqlParam::text("gp"),
                SqlParam::text("gs"),
                SqlParam::text("th"),
                SqlParam::text("bp"),
                SqlParam::text("bs"),
                bound(start),
                bound(end),
            ]
        );
        // In key order it reads by the index key, the digest left out.
        let (sql, _) = scan_gsi_items(
            &IndexTable::named("O", IndexKind::Gsi, "byX"),
            &ScanParams {
                segment: None,
                total_segments: None,
                ..params
            },
        );
        assert_eq!(
            sql,
            "SELECT gsi_pk, gsi_sk, item_json, partition_hash FROM \"O::gsi::byX\" WHERE \
             (gsi_pk, gsi_sk, tie_hash, table_pk, table_sk) > (?1, ?2, ?3, ?4, ?5) ORDER BY \
             gsi_pk, gsi_sk, tie_hash, table_pk, table_sk"
        );
    }

    #[test]
    fn an_lsi_scan_in_digest_order_resumes_after_its_whole_order() {
        let params = ScanParams {
            exclusive_start_pk: Some("p"),
            exclusive_start_sk: Some("s"),
            exclusive_start_tie_hash: Some("th"),
            exclusive_start_base_pk: Some("bp"),
            exclusive_start_base_sk: Some("bs"),
            exclusive_start_digest: Some("dg"),
            ..Default::default()
        };
        let (sql, out) = scan_lsi_items_in(
            &IndexTable::named("T", IndexKind::Lsi, "lsi1"),
            &params,
            ScanOrder::Digest,
        );
        assert_eq!(
            sql,
            "SELECT pk, sk, item_json, partition_hash FROM \"T::lsi::lsi1\" WHERE \
             (partition_hash, pk, sk, tie_hash, base_pk, base_sk) > (?1, ?2, ?3, ?4, ?5, ?6) \
             ORDER BY partition_hash, pk, sk, tie_hash, base_pk, base_sk"
        );
        assert_eq!(
            out,
            ["dg", "p", "s", "th", "bp", "bs"]
                .map(SqlParam::text)
                .to_vec()
        );
    }

    #[test]
    fn an_index_scan_in_digest_order_refuses_a_cursor_it_cannot_resume_from() {
        let whole = ScanParams {
            exclusive_start_pk: Some("p"),
            exclusive_start_sk: Some("s"),
            exclusive_start_tie_hash: Some("th"),
            exclusive_start_base_pk: Some("bp"),
            exclusive_start_base_sk: Some("bs"),
            exclusive_start_digest: Some("dg"),
            ..Default::default()
        };
        let parallel = ScanParams {
            segment: Some(0),
            total_segments: Some(2),
            ..whole
        };
        assert_eq!(check_scan_cursor(&whole, ScanOrder::Digest, true), Ok(()));
        assert_eq!(check_scan_cursor(&parallel, ScanOrder::Key, true), Ok(()));
        let short = [
            ScanParams {
                exclusive_start_digest: None,
                ..whole
            },
            ScanParams {
                exclusive_start_tie_hash: None,
                exclusive_start_base_pk: None,
                exclusive_start_base_sk: None,
                ..whole
            },
        ];
        for params in short {
            assert!(check_scan_cursor(&params, ScanOrder::Digest, true).is_err());
            let parallel = ScanParams {
                segment: Some(0),
                total_segments: Some(2),
                ..params
            };
            assert!(check_scan_cursor(&parallel, ScanOrder::Key, true).is_err());
            // A table works its digest out, and key order needs none.
            assert_eq!(check_scan_cursor(&parallel, ScanOrder::Key, false), Ok(()));
        }
        let key_order = ScanParams {
            exclusive_start_digest: None,
            ..whole
        };
        assert_eq!(check_scan_cursor(&key_order, ScanOrder::Key, true), Ok(()));
    }

    // The conformance gate's fast half. Pin each table-setting update builder's
    // (SQL, params) pair byte-for-byte to exactly what the native backend issued
    // before these builders existed. Pinning the params alongside the string,
    // not the string alone, catches a reorder or reshape of the bound params
    // that a string-only check would miss, so the fast gate stands on its own
    // and does not lean on the slower conformance run to find drift.
    #[test]
    fn table_setting_update_builders_are_pinned() {
        assert_eq!(
            update_table_metadata("T", "{attrs}", Some("{gsis}")),
            (
                "UPDATE _tables SET attribute_definitions = ?1, gsi_definitions = ?2 WHERE table_name = ?3".to_string(),
                vec![SqlParam::text("{attrs}"), SqlParam::text("{gsis}"), SqlParam::text("T")],
            )
        );
        assert_eq!(
            update_table_metadata("T", "{attrs}", None),
            (
                "UPDATE _tables SET attribute_definitions = ?1, gsi_definitions = ?2 WHERE table_name = ?3".to_string(),
                vec![SqlParam::text("{attrs}"), SqlParam::Null, SqlParam::text("T")],
            )
        );
        assert_eq!(
            update_provisioned_throughput("T", "{pt}"),
            (
                "UPDATE _tables SET provisioned_throughput = ?1 WHERE table_name = ?2".to_string(),
                vec![SqlParam::text("{pt}"), SqlParam::text("T")],
            )
        );
        assert_eq!(
            clear_provisioned_throughput("T"),
            (
                "UPDATE _tables SET provisioned_throughput = NULL WHERE table_name = ?1"
                    .to_string(),
                vec![SqlParam::text("T")],
            )
        );
        assert_eq!(
            update_billing_mode("T", "PAY_PER_REQUEST"),
            (
                "UPDATE _tables SET billing_mode = ?1 WHERE table_name = ?2".to_string(),
                vec![SqlParam::text("PAY_PER_REQUEST"), SqlParam::text("T")],
            )
        );
        assert_eq!(
            update_table_class("T", "STANDARD_INFREQUENT_ACCESS"),
            (
                "UPDATE _tables SET table_class = ?1 WHERE table_name = ?2".to_string(),
                vec![
                    SqlParam::text("STANDARD_INFREQUENT_ACCESS"),
                    SqlParam::text("T")
                ],
            )
        );
        assert_eq!(
            update_on_demand_throughput("T", "{odt}"),
            (
                "UPDATE _tables SET on_demand_throughput = ?1 WHERE table_name = ?2".to_string(),
                vec![SqlParam::text("{odt}"), SqlParam::text("T")],
            )
        );
        assert_eq!(
            update_deletion_protection("T", true),
            (
                "UPDATE _tables SET deletion_protection_enabled = ?1 WHERE table_name = ?2"
                    .to_string(),
                vec![SqlParam::Integer(1), SqlParam::text("T")],
            )
        );
        assert_eq!(
            update_deletion_protection("T", false),
            (
                "UPDATE _tables SET deletion_protection_enabled = ?1 WHERE table_name = ?2"
                    .to_string(),
                vec![SqlParam::Integer(0), SqlParam::text("T")],
            )
        );
    }

    // Vector shadow-table DDL, pinned byte-for-byte like the GSI/LSI builders.
    #[test]
    fn create_vector_table_is_pinned() {
        let (sql, params) =
            create_vector_table(&IndexTable::named("Docs", IndexKind::Vector, "vix"));
        assert_eq!(
            sql,
            "DROP TABLE IF EXISTS \"Docs::vector::vix\";
            CREATE TABLE \"Docs::vector::vix\" (
                table_pk TEXT NOT NULL,
                table_sk TEXT NOT NULL DEFAULT '',
                hash_value TEXT NOT NULL DEFAULT '',
                vector_json TEXT NOT NULL,
                filter_json TEXT NOT NULL DEFAULT '{}',
                item_json TEXT NOT NULL,
                entry_bytes INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (table_pk, table_sk)
            );
            CREATE INDEX IF NOT EXISTS \"Docs::vector::vix::hash_value\" ON \"Docs::vector::vix\" (hash_value);"
        );
        assert!(params.is_empty());
    }

    #[test]
    fn drop_vector_table_is_pinned() {
        let (sql, params) = drop_vector_table(&IndexTable::named("Docs", IndexKind::Vector, "vix"));
        assert_eq!(sql, "DROP TABLE IF EXISTS \"Docs::vector::vix\"");
        assert!(params.is_empty());
    }

    #[test]
    fn create_vector_table_ddl_executes_and_drop_is_idempotent() {
        // The DDL must be executable as the batch both backends run (the
        // leading drop is a no-op on a fresh database), and the drop builder
        // must tolerate an absent table.
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        let (create_sql, _) =
            create_vector_table(&IndexTable::named("Docs", IndexKind::Vector, "vix"));
        conn.execute_batch(&create_sql).unwrap();
        conn.execute(
            "INSERT INTO \"Docs::vector::vix\" (table_pk, table_sk, hash_value, vector_json, filter_json, item_json) \
             VALUES ('p', '', 't1', '[1.0,0.0,0.0]', '{}', '{}')",
            [],
        )
        .unwrap();
        let (drop_sql, _) = drop_vector_table(&IndexTable::named("Docs", IndexKind::Vector, "vix"));
        conn.execute_batch(&drop_sql).unwrap();
        // Dropping again is a no-op, matching the GSI/LSI drop builders.
        conn.execute_batch(&drop_sql).unwrap();
    }

    #[test]
    fn vector_insert_builders_are_pinned() {
        assert_eq!(
            vector_insert_sql(&IndexTable::named("Docs", IndexKind::Vector, "vix")),
            "INSERT OR REPLACE INTO \"Docs::vector::vix\" (table_pk, table_sk, hash_value, \
             vector_json, filter_json, item_json, entry_bytes) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)"
        );
        assert_eq!(
            vector_insert_params(
                "p",
                "s",
                "S:t1",
                "[1.0,0.0,0.0]",
                "{}",
                "{\"pk\":{\"S\":\"p\"}}",
                1024,
            ),
            vec![
                SqlParam::text("p"),
                SqlParam::text("s"),
                SqlParam::text("S:t1"),
                SqlParam::text("[1.0,0.0,0.0]"),
                SqlParam::text("{}"),
                SqlParam::text("{\"pk\":{\"S\":\"p\"}}"),
                SqlParam::Integer(1024),
            ]
        );
    }

    #[test]
    fn query_vector_candidates_is_pinned() {
        assert_eq!(
            query_vector_candidates(&IndexTable::named("Docs", IndexKind::Vector, "vix"), None),
            (
                "SELECT table_pk, table_sk, vector_json, filter_json, entry_bytes FROM \
                 \"Docs::vector::vix\" ORDER BY table_pk ASC, table_sk ASC"
                    .to_string(),
                Vec::new(),
            )
        );
        assert_eq!(
            query_vector_candidates(
                &IndexTable::named("Docs", IndexKind::Vector, "vix"),
                Some("S:t1")
            ),
            (
                "SELECT table_pk, table_sk, vector_json, filter_json, entry_bytes FROM \
                 \"Docs::vector::vix\" WHERE hash_value = ?1 ORDER BY table_pk ASC, \
                 table_sk ASC"
                    .to_string(),
                vec![SqlParam::text("S:t1")],
            )
        );
    }

    /// The schema 12 open runs this query over every row of every table, so
    /// it must read the table in its own order rather than walk the key index
    /// and look each row up. Checks parts of the plan, not whole lines, since
    /// SQLite builds word the plan a little differently.
    #[test]
    fn the_hash_prefix_pages_read_the_table_in_rowid_order() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        let (create_sql, _) = create_data_table(DataTable::named("T"));
        conn.execute_batch(&create_sql).unwrap();
        let pages = |after| {
            [
                keys_without_hash_prefix(DataTable::named("T"), after, 1000),
                keys_without_full_digest(DataTable::named("T"), after, 1000),
            ]
        };
        for (after, sql) in [false, true]
            .into_iter()
            .flat_map(|after| pages(after).map(|sql| (after, sql)))
        {
            let params: Vec<i64> = if after { vec![5] } else { Vec::new() };
            let plan: Vec<String> = conn
                .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
                .unwrap()
                .query_map(rusqlite::params_from_iter(params), |row| {
                    row.get::<_, String>(3)
                })
                .unwrap()
                .collect::<std::result::Result<_, _>>()
                .unwrap();
            assert!(
                !plan.iter().any(|d| d.contains("autoindex")),
                "the page walks the key index: {plan:?}"
            );
            assert!(
                plan.iter()
                    .any(|d| d.contains("INTEGER PRIMARY KEY") || d.starts_with("SCAN")),
                "the page doesn't read the table in rowid order: {plan:?}"
            );
            assert!(
                !plan.iter().any(|d| d.contains("TEMP B-TREE")),
                "the page sorts its rows: {plan:?}"
            );
        }
    }

    /// The steps of a statement's query plan.
    fn query_plan(conn: &rusqlite::Connection, sql: &str, params: &[SqlParam<'_>]) -> Vec<String> {
        conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .unwrap()
            .query_map(rusqlite::params_from_iter(params.iter()), |row| {
                row.get::<_, String>(3)
            })
            .unwrap()
            .collect::<std::result::Result<_, _>>()
            .unwrap()
    }

    /// An index read returns rows sharing an index key in the order of the
    /// stored digest, and the digest is in the index table's primary key so
    /// that the key's own b-tree gives that order. A read that had to sort
    /// would sort a whole index partition for every page of a Query. Checks
    /// parts of the plan, not whole lines, since SQLite builds word the plan
    /// a little differently.
    #[test]
    fn the_index_reads_take_their_order_from_the_primary_key() {
        // The plans are made on the storage layer's own connection.
        let storage = crate::storage::Storage::memory().unwrap();
        let conn = storage.conn();
        conn.execute_batch(&create_gsi_table(&IndexTable::named("T", IndexKind::Gsi, "g")).0)
            .unwrap();
        conn.execute_batch(&create_lsi_table(&IndexTable::named("T", IndexKind::Lsi, "l")).0)
            .unwrap();

        let mut checked = 0;
        let mut check = |what: &str, sql: &str, params: &[SqlParam<'_>]| {
            let plan = query_plan(conn, sql, params);
            assert!(
                !plan.iter().any(|d| d.contains("TEMP B-TREE")),
                "{what} sorts its rows: {plan:?}\n{sql}"
            );
            assert!(
                plan.iter()
                    .any(|d| d.contains("sqlite_autoindex") || d.contains("PRIMARY KEY")),
                "{what} doesn't walk the primary key: {plan:?}\n{sql}"
            );
            checked += 1;
        };

        for forward in [true, false] {
            for cursor in [false, true] {
                for sk_condition in [None, Some("AND sk > ?2")] {
                    let sk_params: &[&str] = if sk_condition.is_some() { &["m"] } else { &[] };
                    let params = QueryParams {
                        sk_condition,
                        sk_params,
                        forward,
                        limit: Some(2),
                        exclusive_start_sk: cursor.then_some("s"),
                        exclusive_start_tie_hash: cursor.then_some("th"),
                        exclusive_start_base_pk: cursor.then_some("bp"),
                        exclusive_start_base_sk: cursor.then_some("bs"),
                    };
                    let what = format!(
                        "forward {forward}, cursor {cursor}, sort key condition {}",
                        sk_condition.is_some()
                    );
                    let (sql, out) =
                        query_gsi_items(&IndexTable::named("T", IndexKind::Gsi, "g"), "p", &params);
                    check(&format!("the GSI query ({what})"), &sql, &out);
                    let (sql, out) =
                        query_lsi_items(&IndexTable::named("T", IndexKind::Lsi, "l"), "p", &params);
                    check(&format!("the LSI query ({what})"), &sql, &out);
                }
            }
        }
        // A scan in key order, as Dynoxide's walks of its own tables read.
        // One in digest order reads the index that order is kept in (see
        // `every_scan_in_digest_order_reads_the_index_kept_in_that_order`).
        for cursor in [false, true] {
            let params = ScanParams {
                limit: Some(2),
                exclusive_start_pk: cursor.then_some("p"),
                exclusive_start_sk: cursor.then_some("s"),
                exclusive_start_tie_hash: cursor.then_some("th"),
                exclusive_start_base_pk: cursor.then_some("bp"),
                exclusive_start_base_sk: cursor.then_some("bs"),
                ..Default::default()
            };
            let what = format!("cursor {cursor}");
            let (sql, out) = scan_gsi_items(&IndexTable::named("T", IndexKind::Gsi, "g"), &params);
            check(&format!("the GSI scan ({what})"), &sql, &out);
            let (sql, out) = scan_lsi_items(&IndexTable::named("T", IndexKind::Lsi, "l"), &params);
            check(&format!("the LSI scan ({what})"), &sql, &out);
        }
        assert_eq!(checked, 20);
    }

    /// A scan of a table, a GSI or an LSI in the order a DynamoDB Scan reads,
    /// the digest of each row's partition key and then its key, walks the
    /// index kept in that order, with nothing sorted: from the start or from
    /// a cursor, whole or one segment of three.
    #[test]
    fn every_scan_in_digest_order_reads_the_index_kept_in_that_order() {
        let storage = crate::storage::Storage::memory().unwrap();
        let conn = storage.conn();
        let table = DataTable::named("T");
        let gsi = IndexTable::named("T", IndexKind::Gsi, "g");
        let lsi = IndexTable::named("T", IndexKind::Lsi, "l");
        conn.execute_batch(&create_data_table(table).0).unwrap();
        conn.execute_batch(&create_gsi_table(&gsi).0).unwrap();
        conn.execute_batch(&create_lsi_table(&lsi).0).unwrap();

        let mut checked = 0;
        let mut check = |what: String, index: &str, (sql, params): (String, Vec<SqlParam<'_>>)| {
            let plan = query_plan(conn, &sql, &params);
            assert!(
                plan.iter().any(|d| d.contains(&format!("INDEX {index}"))),
                "{what} doesn't read {index}: {plan:?}\n{sql}"
            );
            assert!(
                !plan.iter().any(|d| d.contains("TEMP B-TREE")),
                "{what} sorts its rows: {plan:?}\n{sql}"
            );
            checked += 1;
        };
        for cursor in [false, true] {
            for segment in [None, Some(0), Some(1), Some(2)] {
                let params = ScanParams {
                    limit: Some(2),
                    exclusive_start_pk: cursor.then_some("p"),
                    exclusive_start_sk: cursor.then_some("s"),
                    exclusive_start_tie_hash: cursor.then_some("th"),
                    exclusive_start_base_pk: cursor.then_some("bp"),
                    exclusive_start_base_sk: cursor.then_some("bs"),
                    exclusive_start_digest: cursor.then_some("0123456789abcdef0123456789abcdef"),
                    segment,
                    total_segments: segment.map(|_| 3),
                };
                let what = format!("cursor {cursor}, segment {segment:?}");
                check(
                    format!("the table scan ({what})"),
                    "T::scan_order",
                    scan_items_in(table, &params, ScanOrder::Digest),
                );
                check(
                    format!("the GSI scan ({what})"),
                    "T::gsi::g::scan_order",
                    scan_gsi_items_in(&gsi, &params, ScanOrder::Digest),
                );
                check(
                    format!("the LSI scan ({what})"),
                    "T::lsi::l::scan_order",
                    scan_lsi_items_in(&lsi, &params, ScanOrder::Digest),
                );
            }
        }
        assert_eq!(checked, 24);
    }

    #[test]
    fn the_index_tables_key_on_the_tie_digest() {
        assert_eq!(
            create_gsi_table(&IndexTable::named("T", IndexKind::Gsi, "g")).0,
            "CREATE TABLE \"T::gsi::g\" (\n                gsi_pk TEXT NOT NULL,\n                gsi_sk TEXT NOT NULL DEFAULT '',\n                tie_hash TEXT NOT NULL,\n                table_pk TEXT NOT NULL,\n                table_sk TEXT NOT NULL DEFAULT '',\n                item_json TEXT NOT NULL,\n                partition_hash TEXT NOT NULL,\n                PRIMARY KEY (gsi_pk, gsi_sk, tie_hash, table_pk, table_sk)\n            );\n            CREATE INDEX IF NOT EXISTS \"T::gsi::g::base_key\" ON \"T::gsi::g\" (table_pk, table_sk);\n            CREATE INDEX IF NOT EXISTS \"T::gsi::g::scan_order\" ON \"T::gsi::g\" (partition_hash, gsi_pk, gsi_sk, tie_hash, table_pk, table_sk);"
        );
        assert_eq!(
            create_lsi_table(&IndexTable::named("T", IndexKind::Lsi, "l")).0,
            "CREATE TABLE \"T::lsi::l\" (\n                pk TEXT NOT NULL,\n                sk TEXT NOT NULL DEFAULT '',\n                tie_hash TEXT NOT NULL,\n                base_pk TEXT NOT NULL,\n                base_sk TEXT NOT NULL DEFAULT '',\n                item_json TEXT NOT NULL,\n                partition_hash TEXT NOT NULL,\n                PRIMARY KEY (pk, sk, tie_hash, base_pk, base_sk)\n            );\n            CREATE INDEX IF NOT EXISTS \"T::lsi::l::base_key\" ON \"T::lsi::l\" (base_pk, base_sk);\n            CREATE INDEX IF NOT EXISTS \"T::lsi::l::scan_order\" ON \"T::lsi::l\" (partition_hash, pk, sk, tie_hash, base_pk, base_sk);"
        );
    }

    #[test]
    fn the_index_rekey_statements_are_pinned() {
        assert_eq!(
            set_index_table_aside(&IndexTable::named("T", IndexKind::Gsi, "g")),
            [
                "ALTER TABLE \"T::gsi::g\" RENAME TO \"T::gsi::g::before_tie_order\"".to_string(),
                "DROP INDEX IF EXISTS \"T::gsi::g::base_key\";\n            \
                 DROP INDEX IF EXISTS \"T::gsi::g::scan_order\";"
                    .to_string(),
            ]
        );
        assert_eq!(
            index_rows_set_aside(
                &IndexTable::named("T", IndexKind::Gsi, "g"),
                IndexKind::Gsi,
                false,
                1000
            ),
            "SELECT rowid, table_pk, table_sk, gsi_pk FROM \"T::gsi::g::before_tie_order\" ORDER BY rowid LIMIT 1000"
        );
        assert_eq!(
            index_rows_set_aside(
                &IndexTable::named("T", IndexKind::Lsi, "l"),
                IndexKind::Lsi,
                true,
                7
            ),
            "SELECT rowid, base_pk, base_sk, pk FROM \"T::lsi::l::before_tie_order\" WHERE rowid > ?1 ORDER BY rowid LIMIT 7"
        );
        assert_eq!(
            copy_index_rows_with_tie_hash(
                &IndexTable::named("T", IndexKind::Gsi, "g"),
                IndexKind::Gsi
            ),
            "INSERT INTO \"T::gsi::g\" (gsi_pk, gsi_sk, tie_hash, table_pk, table_sk, item_json, partition_hash) SELECT o.gsi_pk, o.gsi_sk, d.tie_hash, o.table_pk, o.table_sk, o.item_json, d.partition_hash FROM \"T::gsi::g::before_tie_order\" AS o LEFT JOIN temp.tie_digests AS d ON d.old_rowid = o.rowid"
        );
        assert_eq!(
            copy_index_rows_with_tie_hash(
                &IndexTable::named("T", IndexKind::Lsi, "l"),
                IndexKind::Lsi
            ),
            "INSERT INTO \"T::lsi::l\" (pk, sk, tie_hash, base_pk, base_sk, item_json, partition_hash) SELECT o.pk, o.sk, d.tie_hash, o.base_pk, o.base_sk, o.item_json, d.partition_hash FROM \"T::lsi::l::before_tie_order\" AS o LEFT JOIN temp.tie_digests AS d ON d.old_rowid = o.rowid"
        );
        // The two statements CreateTable runs as one batch, apart.
        let [table, index] =
            index_table_ddl(&IndexTable::named("T", IndexKind::Gsi, "g"), IndexKind::Gsi);
        assert_eq!(
            format!("{table}\n            {index}"),
            create_gsi_table(&IndexTable::named("T", IndexKind::Gsi, "g")).0
        );
        assert!(table.starts_with("CREATE TABLE \"T::gsi::g\" (") && table.ends_with(");"));
        assert_eq!(
            index,
            "CREATE INDEX IF NOT EXISTS \"T::gsi::g::base_key\" ON \"T::gsi::g\" (table_pk, table_sk);\n            CREATE INDEX IF NOT EXISTS \"T::gsi::g::scan_order\" ON \"T::gsi::g\" (partition_hash, gsi_pk, gsi_sk, tie_hash, table_pk, table_sk);"
        );
        assert_eq!(
            set_cache_size(COPY_CACHE_SIZE),
            "PRAGMA cache_size = -65536"
        );
        assert_eq!(
            drop_index_table_set_aside(&IndexTable::named("T", IndexKind::Lsi, "l")),
            "DROP TABLE \"T::lsi::l::before_tie_order\""
        );
    }

    #[test]
    fn scoped_candidate_query_uses_the_hash_value_index() {
        // The per-partition candidate load must go through the hash_value
        // index rather than scanning the shadow table, or HASH-scoped
        // searches degrade to full scans as tables grow.
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        let (create_sql, _) =
            create_vector_table(&IndexTable::named("Docs", IndexKind::Vector, "vix"));
        conn.execute_batch(&create_sql).unwrap();

        let (sql, _) = query_vector_candidates(
            &IndexTable::named("Docs", IndexKind::Vector, "vix"),
            Some("S:t1"),
        );
        let plan: Vec<String> = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .unwrap()
            .query_map(["S:t1"], |row| row.get::<_, String>(3))
            .unwrap()
            .collect::<std::result::Result<_, _>>()
            .unwrap();
        assert!(
            plan.iter()
                .any(|d| d.contains("USING INDEX") && d.contains("Docs::vector::vix::hash_value")),
            "expected an index search on hash_value, got plan: {plan:?}"
        );
    }

    #[test]
    fn delete_vector_item_is_pinned() {
        assert_eq!(
            delete_vector_item(
                &IndexTable::named("Docs", IndexKind::Vector, "vix"),
                "p",
                "s"
            ),
            (
                "DELETE FROM \"Docs::vector::vix\" WHERE table_pk = ?1 AND table_sk = ?2"
                    .to_string(),
                vec![SqlParam::text("p"), SqlParam::text("s")],
            )
        );
    }

    #[test]
    fn update_vector_index_definitions_is_pinned() {
        assert_eq!(
            update_vector_index_definitions("T", Some("[{}]")),
            (
                "UPDATE _tables SET vector_index_definitions = ?1 WHERE table_name = ?2"
                    .to_string(),
                vec![SqlParam::text("[{}]"), SqlParam::text("T")],
            )
        );
        assert_eq!(
            update_vector_index_definitions("T", None),
            (
                "UPDATE _tables SET vector_index_definitions = ?1 WHERE table_name = ?2"
                    .to_string(),
                vec![SqlParam::Null, SqlParam::text("T")],
            )
        );
    }

    #[test]
    fn init_schema_version_is_pinned() {
        assert_eq!(
            init_schema_version(9),
            (
                "INSERT OR IGNORE INTO _config (key, value) VALUES ('schema_version', ?1)"
                    .to_string(),
                vec![SqlParam::text("9")],
            )
        );
    }

    #[test]
    fn set_schema_version_replaces_the_recorded_one() {
        assert_eq!(
            set_schema_version(10),
            (
                "INSERT OR REPLACE INTO _config (key, value) VALUES ('schema_version', ?1)"
                    .to_string(),
                vec![SqlParam::text("10")],
            )
        );
    }

    #[test]
    fn records_are_kept_in_config_under_their_kind_and_name() {
        assert_eq!(record_key("setting_changes", "T"), "setting_changes:T");
        assert_eq!(
            get_record("setting_changes:T"),
            (
                "SELECT value FROM _config WHERE key = ?1 AND typeof(value) = 'text'".to_string(),
                vec![SqlParam::text("setting_changes:T")],
            )
        );
        assert_eq!(
            set_record("setting_changes:T", "{json}"),
            (
                "INSERT OR REPLACE INTO _config (key, value) VALUES (?1, ?2)".to_string(),
                vec![
                    SqlParam::text("setting_changes:T"),
                    SqlParam::text("{json}")
                ],
            )
        );
        assert_eq!(
            delete_records(&["a:T".to_string(), "b:T".to_string()]),
            (
                "DELETE FROM _config WHERE key IN (?1, ?2)".to_string(),
                vec![SqlParam::text("a:T"), SqlParam::text("b:T")],
            )
        );
        let (sql, params) = list_records("backup");
        assert!(sql.contains("key >= ?1 AND key < ?2"), "{sql}");
        assert_eq!(
            params,
            vec![SqlParam::text("backup:"), SqlParam::text("backup;")]
        );
    }

    #[test]
    fn add_vector_column_tolerates_only_duplicate_column_reruns() {
        // The seam the wasm open path relies on: against a database whose
        // `_tables` predates the column, the ALTER succeeds; re-running it
        // fails with the duplicate-column error and nothing else, and the
        // classifier recognises exactly that failure.
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE _tables (
                table_name TEXT PRIMARY KEY,
                key_schema TEXT NOT NULL,
                attribute_definitions TEXT NOT NULL,
                created_at INTEGER NOT NULL
            );",
        )
        .unwrap();
        conn.execute(ADD_VECTOR_INDEX_DEFINITIONS_COLUMN, [])
            .unwrap();

        let err = conn
            .execute(ADD_VECTOR_INDEX_DEFINITIONS_COLUMN, [])
            .unwrap_err();
        assert!(is_duplicate_column_error(&err.to_string()));

        // A genuine failure (the metadata table missing entirely) must not be
        // classified as tolerable.
        let empty = rusqlite::Connection::open_in_memory().unwrap();
        let err = empty
            .execute(ADD_VECTOR_INDEX_DEFINITIONS_COLUMN, [])
            .unwrap_err();
        assert!(!is_duplicate_column_error(&err.to_string()));
    }

    /// Each step of a statement's query plan: its id, its parent's and what
    /// it does.
    fn query_plan_steps(conn: &rusqlite::Connection, sql: &str) -> Vec<(i64, i64, String)> {
        let mut statement = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let width = statement.parameter_count();
        let params: Vec<&str> = vec!["Evt"; width];
        statement
            .query_map(rusqlite::params_from_iter(params), |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(3)?))
            })
            .unwrap()
            .collect::<std::result::Result<_, _>>()
            .unwrap()
    }

    /// The detail of each step of a statement's query plan, with every
    /// parameter bound as in [`query_plan_steps`].
    fn query_plan_details(conn: &rusqlite::Connection, sql: &str) -> Vec<String> {
        query_plan_steps(conn, sql)
            .into_iter()
            .map(|(_, _, detail)| detail)
            .collect()
    }

    /// What the stream decision a write makes rests on: the data version
    /// stays put across this connection's own commits, and moves when another
    /// connection commits, which a write transaction this one then begins
    /// sees.
    #[test]
    fn the_data_version_moves_only_for_another_connections_commit() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("version.db");
        let here = rusqlite::Connection::open(&path).unwrap();
        here.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t (x INTEGER);")
            .unwrap();
        let there = rusqlite::Connection::open(&path).unwrap();
        let version = |conn: &rusqlite::Connection| -> i64 {
            conn.query_row(DATA_VERSION, [], |row| row.get(0)).unwrap()
        };

        let start = version(&here);
        here.execute_batch("BEGIN IMMEDIATE; INSERT INTO t VALUES (1); COMMIT;")
            .unwrap();
        assert_eq!(version(&here), start);

        there.execute_batch("INSERT INTO t VALUES (2)").unwrap();
        here.execute_batch(BEGIN).unwrap();
        let inside = version(&here);
        here.execute_batch(COMMIT).unwrap();
        assert_ne!(inside, start);
        assert_eq!(version(&here), inside);
    }

    /// The statements that read `_stream_records` by table name: the
    /// highest sequence number a write reads (two ways), the records
    /// GetRecords reads and where an AT_TIMESTAMP iterator starts.
    fn stream_record_reads() -> Vec<String> {
        vec![
            STREAM_FOR_WRITE.to_string(),
            next_stream_sequence_number("Evt").0,
            stream_records("Evt", "Evt", 0, None, 100).0,
            stream_records("Evt", "Evt", 0, Some(9), 100).0,
            stream_position_at("Evt", "Evt", 0, None, 0, true).0,
            stream_position_at("Evt", "Evt", 0, Some(9), 0, true).0,
            stream_position_at("Evt", "Evt", 0, None, 0, false).0,
        ]
    }

    /// Where an AT_TIMESTAMP iterator starts, over records whose sequence
    /// numbers pass 9 and 99, so text order and number order differ.
    #[test]
    fn a_position_by_time_goes_by_the_number_of_each_sequence_number() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(INIT_SCHEMA).unwrap();
        // Records 8 to 101, the one numbered n written at n seconds; 50 is
        // in another shard and 60 in another table.
        for n in 8..=101_i64 {
            let shard = if n == 50 { "other" } else { "s" };
            let table = if n == 60 { "Else" } else { "Evt" };
            let number = n.to_string();
            let event_id = format!("e{n}");
            let (sql, params) = insert_stream_record(
                table,
                "INSERT",
                "{}",
                None,
                None,
                &number,
                shard,
                n,
                Some(n * 1000),
                None,
                &event_id,
            );
            conn.execute(sql, rusqlite::params_from_iter(params.iter()))
                .unwrap();
        }
        let position = |after: i64, up_to: Option<i64>, at_ms: i64| -> (Option<i64>, Option<i64>) {
            let (sql, params) = stream_position_at("Evt", "s", after, up_to, at_ms, true);
            conn.query_row(&sql, rusqlite::params_from_iter(params.iter()), |row| {
                Ok((row.get(0)?, row.get(1)?))
            })
            .unwrap()
        };
        assert_eq!(position(0, None, 0), (Some(8), Some(101)));
        assert_eq!(position(0, None, 9_001), (Some(10), Some(101)));
        assert_eq!(position(0, None, 10_000), (Some(10), Some(101)));
        assert_eq!(position(0, None, 99_500), (Some(100), Some(101)));
        assert_eq!(position(9, None, 0), (Some(10), Some(101)));
        assert_eq!(position(99, None, 0), (Some(100), Some(101)));
        assert_eq!(position(0, None, 49_500), (Some(51), Some(101)));
        assert_eq!(position(0, None, 59_500), (Some(61), Some(101)));
        assert_eq!(position(0, None, 101_001), (None, Some(101)));
        assert_eq!(position(0, Some(99), 98_500), (Some(99), Some(101)));
        assert_eq!(position(0, Some(99), 99_001), (None, Some(101)));
    }

    #[test]
    fn every_read_of_the_stream_records_by_table_searches_their_index() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(INIT_SCHEMA).unwrap();
        for sql in stream_record_reads() {
            let plan = query_plan_details(&conn, &sql);
            assert!(
                plan.iter()
                    .any(|d| d.starts_with("SEARCH _stream_records USING")
                        && d.contains(STREAM_RECORDS_INDEX)),
                "{sql}: {plan:?}"
            );
            assert!(
                !plan
                    .iter()
                    .any(|d| d.starts_with("SCAN _stream_records") || d.contains("TEMP B-TREE")),
                "{sql}: {plan:?}"
            );
        }

        // Without the index, as before schema version 18, none of them has
        // it to search, so the check above can tell.
        conn.execute_batch(&format!("DROP INDEX \"{STREAM_RECORDS_INDEX}\""))
            .unwrap();
        for sql in stream_record_reads() {
            let plan = query_plan_details(&conn, &sql);
            assert!(
                !plan.iter().any(|d| d.contains(STREAM_RECORDS_INDEX)),
                "{sql}: {plan:?}"
            );
            assert!(
                plan.iter().any(|d| d.contains("_stream_records")),
                "{sql}: {plan:?}"
            );
        }
    }

    #[test]
    fn a_write_finds_its_tables_enabled_stream_through_the_index_on_enabled_streams() {
        // Every write to every table makes this lookup, stream or not, so it
        // must be one index search, not a scan of the stream history.
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(INIT_SCHEMA).unwrap();
        let plan = query_plan_details(&conn, STREAM_FOR_WRITE);
        assert!(
            plan.iter()
                .any(|d| d.starts_with("SEARCH") && d.contains("_dynoxide::streams::open")),
            "{plan:?}"
        );
        assert!(
            !plan.iter().any(
                |d| d.contains("SCAN \"_dynoxide::streams\"") || d == "SCAN _dynoxide::streams"
            ),
            "{plan:?}"
        );
    }

    #[test]
    fn the_stream_history_backfill_reads_the_stream_records_once() {
        // A file at the step that runs this has no index on `_stream_records`,
        // so a lookup made for each table would read every record once per
        // table.
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(INIT_SCHEMA).unwrap();
        let plan = query_plan_steps(&conn, BACKFILL_STREAM_HISTORY);
        let reads: Vec<_> = plan
            .iter()
            .filter(|(_, _, detail)| detail.contains("_stream_records"))
            .collect();
        assert_eq!(reads.len(), 1, "{plan:?}");
        // The read is not inside a subquery run again for each table.
        let mut parent = reads[0].1;
        while let Some((id, up, detail)) = plan.iter().find(|(id, _, _)| *id == parent) {
            assert!(!detail.contains("CORRELATED"), "{plan:?}");
            assert_ne!(*up, *id);
            parent = *up;
        }
    }
}
