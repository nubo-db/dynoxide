//! The schema versions a database records, and what opening one needs.
//!
//! Both backends record the version in `_config` and read it back on open.
//! Which of the open-time migrations a recorded version calls for is decided
//! here, in one pure function, so the decision is the same on both backends
//! and can be tested without a database.

use super::sql_builders::SCHEMA_VERSION;

/// The version that first keys a multi-attribute GSI on every key attribute.
/// A database recorded below it may hold such an index keyed on the first
/// attribute of each kind, and its multi-attribute GSIs are rebuilt on open.
pub const MULTI_ATTRIBUTE_KEYS: u32 = 10;

/// The version that first stores the items of a table with a vector index at
/// their billed size. A database recorded below it holds number-rule sizes
/// for those items, and they are recomputed on open.
pub const VECTOR_BILLED_SIZES: u32 = 11;

/// The version that first holds a hash prefix for every item. A native
/// database recorded below it may hold items written before schema version 6
/// with an empty `hash_prefix`, which no parallel scan segment returns, and
/// those prefixes are filled in on open.
pub const HASH_PREFIXES: u32 = 12;

/// The version that first records where each table's data and index tables
/// are stored, in `_tables`' `physical_name` and `index_tables` columns. A
/// database recorded below it stores every table under its own name, and the
/// open gives a name of its own to each table and index whose name SQLite
/// could confuse with another's.
pub const PHYSICAL_NAMES: u32 = 13;

/// The version that first records every stream a table has had, in the
/// `_dynoxide::streams` table. A database recorded below it has no such table,
/// and the open creates it and gives each table with a stream in `_tables` a
/// row for that stream, which owns every record stored before.
pub const STREAM_HISTORY: u32 = 14;

/// The version that first stores, on every GSI and LSI row, the digest that
/// orders rows sharing an index key, and keys the index table on it. A
/// database recorded below it holds index tables without the digest, whose
/// rows are given it on open.
///
/// This version is recorded as the first index table is copied, not once the
/// last one is, so a database recorded at it can still hold index tables
/// without the digest: an open that was stopped part way leaves them. Every
/// open looks for them, whatever version is recorded.
pub const INDEX_TIE_ORDER: u32 = 15;

/// The version a database is at when only the index tie digests are left to
/// add: the one tests, and the wasm harness, record to stand for a file
/// whose only step left is the index copy.
#[cfg(any(test, feature = "wasm-harness"))]
pub(crate) const BEFORE_INDEX_TIE_ORDER: u32 = INDEX_TIE_ORDER - 1;

/// The version that first stores, on every item, the whole digest of its
/// partition key that a Scan orders it by, 32 hex characters, where a
/// database recorded below it holds the first 6 of them. Every item's digest
/// is written again on open, one table at a time, and this version is
/// recorded once the last table is done, so an open stopped part way leaves a
/// database below it that the next open carries on with.
pub const FULL_KEY_DIGESTS: u32 = 16;

/// The version that first holds the restore journal, the table point-in-time
/// recovery records each write to a table in (see
/// `sql_builders::create_journal_triggers`). A database recorded below it has no such
/// table, and the open creates it; no table in it has recovery on, so there
/// is nothing else to do. A read-only file below it opens as it is, with no
/// journal and no table with recovery on.
///
/// From this version on, a data table can carry the journal's two triggers.
/// A later step that copies a data table into a new one and drops the old
/// drops them with it, and has to put them back in its own transaction (see
/// `schema_migrations::put_back_journal_triggers`).
pub const RESTORE_JOURNAL: u32 = 17;

/// The version that first indexes the stream records by table name and
/// sequence number, and stores each record's write time in milliseconds in
/// `created_at_ms`. A database recorded below it has neither: the open adds
/// the column, which rewrites no row and leaves the records already there
/// without a time in milliseconds, and builds the index. A read-only file
/// below it opens as it is, without either, since the index changes how fast
/// a read is and not what it returns, and a record without the column is
/// read as one without a time in milliseconds.
pub const STREAM_RECORD_ORDER: u32 = 18;

// The version this build writes is the version its last migration records.
const _: () = assert!(SCHEMA_VERSION == STREAM_RECORD_ORDER);

/// What opening a database at a recorded schema version needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OpenMigrations {
    /// Rebuild every multi-attribute GSI from its base table.
    pub rebuild_multi_attribute_gsis: bool,
    /// Recompute the stored item sizes of every table with a vector index.
    pub recompute_vector_sizes: bool,
    /// Fill in the empty `hash_prefix` of every item that has one.
    pub fill_hash_prefixes: bool,
    /// Add the physical name columns to `_tables`, and give a name of its own
    /// to each table and index whose name SQLite could confuse with another's.
    pub record_physical_names: bool,
    /// Create the stream history table and give each table with a stream a
    /// row for it.
    pub record_stream_history: bool,
    /// Record [`INDEX_TIE_ORDER`]: the recorded version is below it. Whether
    /// an index table needs its tie digests is not decided by the version.
    /// Every open looks at every GSI and LSI table and copies each one made
    /// without the digest, so this says only whether the version is still to
    /// be recorded.
    pub record_index_tie_order: bool,
    /// Write every item's whole partition key digest, and record
    /// [`FULL_KEY_DIGESTS`].
    pub rewrite_key_digests: bool,
    /// Create the restore journal, and record [`RESTORE_JOURNAL`].
    pub create_restore_journal: bool,
    /// Add the stream records' millisecond column and their index, and
    /// record [`STREAM_RECORD_ORDER`].
    pub index_stream_records: bool,
    /// The file is open read-only. Only the hash prefix fill, the physical
    /// names, the stream history, the index re-key and the key digests look
    /// at this: with
    /// nothing to change, each is skipped and the recorded version left as it
    /// is, so a file that needs no change still opens; with something to
    /// change, the open is refused. The steps before them are unaffected.
    /// The restore journal and the stream record index are always skipped on
    /// a read-only file, which opens without them.
    pub read_only: bool,
    /// The version a newer build than this one recorded, when one did.
    /// Nothing is migrated, and the open refuses the file.
    pub newer_than_this_build: Option<u32>,
}

/// The open-time migrations a database recorded at `recorded` needs.
///
/// `None` is a database with no recorded version: one the wasm backend wrote
/// before it began recording a version, or one this open is creating. Every
/// migration runs for it; on a new database there is nothing for any of them
/// to do.
pub fn open_migrations(recorded: Option<u32>) -> OpenMigrations {
    match recorded {
        None => OpenMigrations {
            rebuild_multi_attribute_gsis: true,
            recompute_vector_sizes: true,
            fill_hash_prefixes: true,
            record_physical_names: true,
            record_stream_history: true,
            record_index_tie_order: true,
            rewrite_key_digests: true,
            create_restore_journal: true,
            index_stream_records: true,
            read_only: false,
            newer_than_this_build: None,
        },
        Some(version) => OpenMigrations {
            rebuild_multi_attribute_gsis: version < MULTI_ATTRIBUTE_KEYS,
            recompute_vector_sizes: version < VECTOR_BILLED_SIZES,
            fill_hash_prefixes: version < HASH_PREFIXES,
            record_physical_names: version < PHYSICAL_NAMES,
            record_stream_history: version < STREAM_HISTORY,
            record_index_tie_order: version < INDEX_TIE_ORDER,
            rewrite_key_digests: version < FULL_KEY_DIGESTS,
            create_restore_journal: version < RESTORE_JOURNAL,
            index_stream_records: version < STREAM_RECORD_ORDER,
            read_only: false,
            newer_than_this_build: (version > SCHEMA_VERSION).then_some(version),
        },
    }
}

/// Refuse a database a newer build wrote: one whose recorded version is past
/// [`SCHEMA_VERSION`]. This build can't know what that build changed, so it
/// neither reads nor migrates such a file. Both backends check this before an
/// open writes anything, so a refused file is left as it was found.
pub fn refuse_newer(recorded: Option<u32>) -> Result<(), String> {
    match recorded {
        Some(version) if version > SCHEMA_VERSION => Err(newer_than_this_build(version)),
        _ => Ok(()),
    }
}

/// Refuse a version past [`SCHEMA_VERSION`] that a migration step finds once it
/// holds the write lock: a newer build wrote the file after this open began
/// bringing it up to date. Unlike [`refuse_newer`], the steps this open had
/// already finished are kept.
pub fn refuse_newer_mid_migration(recorded: Option<u32>) -> Result<(), String> {
    match recorded {
        Some(version) if version > SCHEMA_VERSION => Err(format!(
            "this database was written by a newer version of Dynoxide (schema version \
             {version}; this build reads up to schema version {SCHEMA_VERSION}) while \
             this build was bringing it up to date. Upgrade Dynoxide to open it. The \
             steps this build had finished are kept, and it ran no others."
        )),
        _ => Ok(()),
    }
}

/// What an open says of a database open read-only that an earlier release
/// last opened writable, when bringing it up to date writes to it whatever it
/// holds: a file below [`VECTOR_BILLED_SIZES`], whose steps record their
/// version, or one whose stream record table lacks a column this build reads.
///
/// The `-wal` and `-shm` files need to be writable too, for the reason
/// [`read_only_needs_hash_prefixes`] gives. Only the native open reaches
/// those writes read-only.
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
pub fn read_only_needs_upgrade() -> String {
    "this database was last opened writable by an earlier release of Dynoxide, \
     so this build must change it before reading it, and it is open \
     read-only. Make the database file writable, and its -wal and -shm files \
     beside it as well: a read-only open gives them the database file's \
     permissions when it creates them or finds them empty. Then open it once so \
     this build can bring it up to date. The database has not been changed."
        .to_string()
}

/// [`read_only_needs_upgrade`] for a read-only open that was asked for, as
/// `--read-only` asks, on a file that is writable: the message names the
/// request, since making the file writable is not what would fix it.
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
pub fn read_only_needs_upgrade_by_request() -> String {
    "this database was last opened writable by an earlier release of Dynoxide, \
     so this build must change it before reading it, and it was opened with \
     --read-only. Open it once without --read-only so this build can bring it up \
     to date, or make the file writable first if it isn't. The database has not \
     been changed."
        .to_string()
}

/// What an open says of a database open read-only that holds items without a
/// hash prefix: filling them in is a write.
///
/// The `-wal` and `-shm` files beside the database must be writable too. A
/// read-only open in a writable directory creates them when they are missing,
/// and SQLite gives one it creates, or one it finds empty, the database file's
/// permissions, so they are read-only too once this open is refused. A
/// writable open then can't write through them.
pub fn read_only_needs_hash_prefixes() -> String {
    format!(
        "this database holds items written before Dynoxide 0.9.5 that need their \
         hash prefix filled in before a parallel scan can return them, and it is \
         open read-only. Make the database file writable, and its -wal and -shm \
         files beside it as well: a read-only open gives them the database file's \
         permissions when it creates them or finds them empty. Then open it once \
         so this build can bring it up to schema version {HASH_PREFIXES}. The \
         database has not been changed."
    )
}

/// [`read_only_needs_hash_prefixes`] for a read-only open that was asked for,
/// as `--read-only` asks, on a file that is writable.
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
pub fn read_only_needs_hash_prefixes_by_request() -> String {
    format!(
        "this database holds items written before Dynoxide 0.9.5 that need their \
         hash prefix filled in before a parallel scan can return them, and it was \
         opened with --read-only. Open it once without --read-only so this build \
         can bring it up to schema version {HASH_PREFIXES}, or make the file \
         writable first if it isn't. The database has not been changed."
    )
}

/// What an open says of a database open read-only that holds a table or an
/// index whose name SQLite could confuse with another's: giving it a name of
/// its own is a write.
///
/// Such a name is left by a CreateTable or UpdateTable that failed part way in
/// a release before 1.8.1. The `-wal` and `-shm` files need to be writable too, for the
/// reason [`read_only_needs_hash_prefixes`] gives.
pub fn read_only_needs_physical_names() -> String {
    format!(
        "this database lists a table or an index that has no SQLite table of its \
         own, or one whose name SQLite can confuse with another's, as a CreateTable \
         or UpdateTable that failed part way in a release before Dynoxide 1.8.1 can \
         leave, and it is open read-only. Make the database file writable, and its -wal and -shm files \
         beside it as well: a read-only open gives them the database file's \
         permissions when it creates them or finds them empty. Then open it once so \
         this build can give each of them a name of its own and bring the database \
         up to schema version {PHYSICAL_NAMES}. The database has not been changed."
    )
}

/// [`read_only_needs_physical_names`] for a read-only open that was asked for,
/// as `--read-only` asks, on a file that is writable.
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
pub fn read_only_needs_physical_names_by_request() -> String {
    format!(
        "this database lists a table or an index that has no SQLite table of its \
         own, or one whose name SQLite can confuse with another's, as a CreateTable \
         or UpdateTable that failed part way in a release before Dynoxide 1.8.1 can \
         leave, and it was opened with --read-only. Open it once without \
         --read-only so this build can give each of them a name of its own and \
         bring the database up to schema version {PHYSICAL_NAMES}, or make the file \
         writable first if it isn't. The database has not been changed."
    )
}

/// What an open says of a database open read-only that has a table with a
/// stream, enabled or disabled, and no record of its streams: making one is a
/// write.
///
/// The `-wal` and `-shm` files need to be writable too, for the reason
/// [`read_only_needs_hash_prefixes`] gives.
pub fn read_only_needs_stream_history() -> String {
    format!(
        "this database has a table with a stream, from a release before Dynoxide \
         1.9.0, which kept no record of a table's earlier streams, and it is open \
         read-only. Make the database file writable, and its -wal and -shm files \
         beside it as well: a read-only open gives them the database file's \
         permissions when it creates them or finds them empty. Then open it once so \
         this build can record each table's stream and bring the database up to \
         schema version {STREAM_HISTORY}. The database has not been changed."
    )
}

/// [`read_only_needs_stream_history`] for a read-only open that was asked for,
/// as `--read-only` asks, on a file that is writable.
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
pub fn read_only_needs_stream_history_by_request() -> String {
    format!(
        "this database has a table with a stream, from a release before Dynoxide \
         1.9.0, which kept no record of a table's earlier streams, and it was \
         opened with --read-only. Open it once without --read-only so this build \
         can record each table's stream and bring the database up to schema \
         version {STREAM_HISTORY}, or make the file writable first if it isn't. \
         The database has not been changed."
    )
}

/// What an open says of a database open read-only that holds a secondary
/// index made before the tie digest: giving its rows one is a write.
/// `tables` names the tables those indexes belong to, as far as the open
/// could tell, in the order found.
///
/// The `-wal` and `-shm` files are named for the reason
/// [`read_only_needs_hash_prefixes`] gives.
pub fn read_only_needs_index_tie_order(tables: &[String]) -> String {
    let whose = whose_tables(tables, "those of");
    format!(
        "this database holds secondary indexes an earlier version of Dynoxide \
         wrote{whose}, which need copying into the layout this version reads before \
         they can be read, and it is open read-only. To upgrade it, open it \
         writable once, with the database file and the -wal and -shm files beside \
         it all writable: a read-only open gives those two the database file's \
         permissions when it creates them or finds them empty. After that it opens \
         read-only as it is. The database has not been changed."
    )
}

/// What an open says of a database open read-only, below
/// [`FULL_KEY_DIGESTS`], whose tables hold items without the whole digest of
/// their partition key: writing it is a write. `tables` names those tables,
/// in the order found.
///
/// The `-wal` and `-shm` files are named for the reason
/// [`read_only_needs_hash_prefixes`] gives.
pub fn read_only_needs_key_digests(tables: &[String]) -> String {
    format!(
        "this database holds items an earlier version of Dynoxide wrote{}, which \
         need the digest a Scan orders them by written in full before they can be \
         read, and it is open read-only. To upgrade it, open it writable once, with \
         the database file and the -wal and -shm files beside it all writable: a \
         read-only open gives those two the database file's permissions when it \
         creates them or finds them empty. After that it opens read-only as it is. \
         The database has not been changed.",
        whose_tables(tables, "in")
    )
}

/// The tables `tables` names, as the read-only refusals give them: ` (those
/// of table T)` with `whose` "those of", or ` (in table T)` with "in".
fn whose_tables(tables: &[String], whose: &str) -> String {
    match tables {
        [] => String::new(),
        [table] => format!(" ({whose} table {table})"),
        [first, second] => format!(" ({whose} tables {first} and {second})"),
        [first, second, third] => {
            format!(" ({whose} tables {first}, {second} and {third})")
        }
        [first, second, third, rest @ ..] => format!(
            " ({whose} tables {first}, {second}, {third} and {} more)",
            rest.len()
        ),
    }
}

/// How the line an open writes to stderr starts when it is about to upgrade
/// a database an earlier build wrote, which can take minutes on a large
/// database. A launcher waiting for the server's ready line looks for a line
/// starting this way and stops counting its timeout: `docs/launcher.md`
/// gives it as part of the launcher contract, so it is not to be reworded.
pub const UPGRADING_LINE_START: &str = "Dynoxide is upgrading this database";

/// The line an open writes to stderr before it upgrades a database, ahead of
/// every step, the count of the index rows to copy included.
pub fn upgrading_line() -> String {
    format!(
        "{UPGRADING_LINE_START} into the layout this version reads. A large \
         database can take a while, and nothing else can use it until this is done."
    )
}

/// The line an open writes to stderr once the upgrade is done, having copied
/// `tables` index tables holding `rows` rows between them and written the
/// key digest of `items` items.
pub fn upgraded_line(tables: usize, rows: i64, items: u64, seconds: f64) -> String {
    let mut done = Vec::new();
    if tables > 0 {
        done.push(format!("copied {} ({rows} rows)", index_tables(tables)));
    }
    if items > 0 {
        let items = if items == 1 {
            "1 item".to_string()
        } else {
            format!("{items} items")
        };
        done.push(format!("rewritten the key digest of {items}"));
    }
    if done.is_empty() {
        return format!("Dynoxide finished upgrading this database in {seconds:.1}s.");
    }
    format!(
        "Dynoxide finished upgrading this database in {seconds:.1}s, having {}.",
        done.join(" and ")
    )
}

fn index_tables(tables: usize) -> String {
    if tables == 1 {
        "1 secondary index table".to_string()
    } else {
        format!("{tables} secondary index tables")
    }
}

/// The line an open writes to stderr for an index a table's metadata lists
/// that has no table in the database under the name looked for.
pub fn index_table_missing_line(table_name: &str, index_name: &str, looked_for: &str) -> String {
    format!(
        "Dynoxide found no table for index {index_name} of table {table_name} in this \
         database (it looked for {looked_for:?}), and left that index as it is."
    )
}

/// The line an open writes to stderr for a table whose metadata it can't
/// read while it upgrades the database's index tables. `error` says what is
/// wrong with it. Requests to the table fail as they did before the upgrade,
/// which leaves its indexes as they are.
pub fn index_metadata_unreadable_line(table_name: &str, error: &str) -> String {
    format!(
        "Dynoxide could not read the indexes of table {table_name} in this database \
         ({error}), and left them as they are."
    )
}

/// What an open says when copying an index table an earlier build made
/// fails. `error` is the failure as the backend gave it and `database_bytes`
/// the size of the database file.
///
/// A full disk gets its own words: SQLite says only `database or disk is
/// full`, which names neither what was running, nor how much room it wants,
/// nor which of the two places it writes to filled.
pub fn index_copy_failed(
    table_name: &str,
    index_name: &str,
    rows: i64,
    database_bytes: Option<u64>,
    error: &str,
) -> String {
    let what = format!(
        "upgrading this database stopped while copying index {index_name} of table \
         {table_name} ({rows} rows) into the layout this version reads: {error}."
    );
    if !error.contains("database or disk is full") {
        return format!(
            "{what} That index and any after it are as they were, and the next open \
             carries on from it."
        );
    }
    let size = match database_bytes {
        Some(bytes) => format!(" (the database file is {} MB)", bytes.div_ceil(1_000_000)),
        None => String::new(),
    };
    format!(
        "{what} The copy ran out of disk space. Each index is copied whole before \
         the old copy is dropped, so the upgrade needs free space of about {} times \
         the size of the largest index{size} on the volume that holds the \
         database.{} That index and any after it are as they were. Free some space \
         and open the database again; the upgrade carries on from this index.",
        INDEX_COPY_ROOM,
        index_copy_temporary_room(rows)
    )
}

/// What an open says when writing the key digests of a table's items fails.
/// `error` is the failure as the backend gave it and `database_bytes` the
/// size of the database file.
///
/// A full disk gets its own words, as for [`index_copy_failed`]. Each table's
/// items are written again in one transaction, so the write-ahead log holds a
/// new copy of every page of the table it rewrites.
pub fn key_digests_failed(table_name: &str, database_bytes: Option<u64>, error: &str) -> String {
    let what = format!(
        "upgrading this database stopped while writing the key digests of the items \
         of table {table_name}: {error}."
    );
    if !error.contains("database or disk is full") {
        return format!(
            "{what} That table and any after it are as they were, and the next open \
             carries on from it."
        );
    }
    let size = match database_bytes {
        Some(bytes) => format!(" (the database file is {} MB)", bytes.div_ceil(1_000_000)),
        None => String::new(),
    };
    format!(
        "{what} The upgrade ran out of disk space. Each table's items are written \
         again whole, and the index a Scan reads the table by is made, before the \
         change is kept, so the upgrade needs free space of about {KEY_DIGESTS_ROOM} \
         times the size of the largest table{size} on the volume that holds the \
         database.{} That table and any after it are as they were. Free some space \
         and open the database again; the upgrade carries on from this table.",
        key_digests_temporary_room()
    )
}

/// The free space writing a table's key digests again takes at its peak, as a
/// multiple of the size of the table with its key index: the write-ahead log
/// holds a new copy of every page of the table and the new index a Scan reads
/// it by, while the file grows as the longer digests split pages. Measured at
/// 106.2 MB, an 82.7 MB log and 23.5 MB of growth, on a table of 65.7 MB
/// holding 200,000 items.
pub const KEY_DIGESTS_ROOM: &str = "1.7";

/// The temporary space making the index a Scan reads a table by takes for
/// each item, in bytes, wherever SQLite keeps temporary files. Measured at
/// 14.9 MB for a table of 200,000 items.
pub const KEY_DIGESTS_TEMPORARY_BYTES_PER_ITEM: u64 = 75;

/// What the full-disk message for the key digests says of temporary space,
/// as [`index_copy_temporary_room`] does for the index copy.
fn key_digests_temporary_room() -> String {
    if cfg!(feature = "_has-encryption") {
        return String::new();
    }
    format!(
        " It also needs about {KEY_DIGESTS_TEMPORARY_BYTES_PER_ITEM} bytes for each item \
         of the table wherever SQLite keeps temporary files: the directory \
         SQLITE_TMPDIR or TMPDIR names, or else the system's temporary directory. \
         Either can be the one that filled."
    )
}

/// What the full-disk message says of the temporary space the copy of an
/// index of `rows` rows takes. Builds with encryption keep SQLite's temporary
/// files in memory (`SQLITE_TEMP_STORE=2`), so for them it says nothing.
fn index_copy_temporary_room(rows: i64) -> String {
    if cfg!(feature = "_has-encryption") {
        return String::new();
    }
    let megabytes = (rows.max(0) as u64 * INDEX_COPY_TEMPORARY_BYTES_PER_ROW).div_ceil(1_000_000);
    format!(
        " It also needs about {INDEX_COPY_TEMPORARY_BYTES_PER_ROW} bytes for each row \
         of the index it copies (about {megabytes} MB for this one) wherever SQLite \
         keeps temporary files: the directory SQLITE_TMPDIR or TMPDIR names, or else \
         the system's temporary directory. Either can be the one that filled."
    )
}

/// The temporary space copying an index table takes for each of its rows,
/// in bytes, wherever SQLite keeps temporary files, most of it the sorts
/// that make the copy's base-key index and the index a Scan reads it by.
/// Measured at 41.4 MB copying an index of 200,000 rows.
pub const INDEX_COPY_TEMPORARY_BYTES_PER_ROW: u64 = 207;

/// The free space copying index tables takes at its peak, as a multiple of
/// the size of the largest index: the write-ahead log holds the new copy of
/// one index while the database file grows by a copy of its own, the later
/// copies going into the pages the earlier ones freed. The copy is larger
/// than the index it replaces, as it adds the partition key's digest and the
/// index a Scan reads it by. Measured at 288.6 MB, a 131.2 MB log beside
/// 157.4 MB of growth as the log is written back, on a file with two indexes
/// of 95 MB each and 200,000 rows.
pub const INDEX_COPY_ROOM: &str = "3.1";

/// Read a recorded schema version as [`parse_recorded`] does and refuse one a
/// newer build wrote, as [`refuse_newer`] does: the version an open may go on
/// with.
pub fn accept_recorded(value: Option<&str>) -> Result<Option<u32>, String> {
    let recorded = parse_recorded(value)?;
    refuse_newer(recorded)?;
    Ok(recorded)
}

/// What an open says of a database a newer build wrote at `version`, given
/// as it was recorded.
pub fn newer_than_this_build(version: impl std::fmt::Display) -> String {
    format!(
        "this database was written by a newer version of Dynoxide (schema version \
         {version}; this build reads up to schema version {SCHEMA_VERSION}). Upgrade \
         Dynoxide to open it. The file has not been changed."
    )
}

/// Read a recorded schema version: `Ok(None)` when none is recorded, and the
/// version when the value is digits that fit one. Digits past that were
/// written by a newer build, and anything else by no build at all, so both are
/// refused rather than read as no version, which would run every migration on
/// a file this build doesn't understand.
pub fn parse_recorded(value: Option<&str>) -> Result<Option<u32>, String> {
    let Some(value) = value else {
        return Ok(None);
    };
    let digits = value.trim();
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(unreadable_version(value));
    }
    digits
        .parse()
        .map(Some)
        .map_err(|_| newer_than_this_build(digits))
}

/// What an open says of a recorded schema version that isn't one.
fn unreadable_version(value: &str) -> String {
    format!(
        "this database records a schema version Dynoxide can't read ({value:?}). It was \
         not written by any build of Dynoxide. The file has not been changed."
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const EVERY: OpenMigrations = OpenMigrations {
        rebuild_multi_attribute_gsis: true,
        recompute_vector_sizes: true,
        fill_hash_prefixes: true,
        record_physical_names: true,
        record_stream_history: true,
        record_index_tie_order: true,
        rewrite_key_digests: true,
        create_restore_journal: true,
        index_stream_records: true,
        read_only: false,
        newer_than_this_build: None,
    };

    #[test]
    fn an_unversioned_database_runs_every_migration() {
        assert_eq!(open_migrations(None), EVERY);
    }

    #[test]
    fn a_database_before_multi_attribute_keys_runs_every_migration() {
        for version in 1..MULTI_ATTRIBUTE_KEYS {
            assert_eq!(open_migrations(Some(version)), EVERY, "version {version}");
        }
    }

    #[test]
    fn a_database_at_multi_attribute_keys_runs_every_step_after_it() {
        assert_eq!(
            open_migrations(Some(MULTI_ATTRIBUTE_KEYS)),
            OpenMigrations {
                rebuild_multi_attribute_gsis: false,
                recompute_vector_sizes: true,
                fill_hash_prefixes: true,
                record_physical_names: true,
                record_stream_history: true,
                record_index_tie_order: true,
                rewrite_key_digests: true,
                create_restore_journal: true,
                index_stream_records: true,
                read_only: false,
                newer_than_this_build: None,
            }
        );
    }

    #[test]
    fn a_database_at_vector_billed_sizes_fills_prefixes_and_records_physical_names() {
        assert_eq!(
            open_migrations(Some(VECTOR_BILLED_SIZES)),
            OpenMigrations {
                rebuild_multi_attribute_gsis: false,
                recompute_vector_sizes: false,
                fill_hash_prefixes: true,
                record_physical_names: true,
                record_stream_history: true,
                record_index_tie_order: true,
                rewrite_key_digests: true,
                create_restore_journal: true,
                index_stream_records: true,
                read_only: false,
                newer_than_this_build: None,
            }
        );
    }

    #[test]
    fn a_database_at_hash_prefixes_records_physical_names_and_stream_history() {
        assert_eq!(
            open_migrations(Some(HASH_PREFIXES)),
            OpenMigrations {
                rebuild_multi_attribute_gsis: false,
                recompute_vector_sizes: false,
                fill_hash_prefixes: false,
                record_physical_names: true,
                record_stream_history: true,
                record_index_tie_order: true,
                rewrite_key_digests: true,
                create_restore_journal: true,
                index_stream_records: true,
                read_only: false,
                newer_than_this_build: None,
            }
        );
    }

    #[test]
    fn a_database_at_physical_names_only_records_stream_history() {
        assert_eq!(
            open_migrations(Some(PHYSICAL_NAMES)),
            OpenMigrations {
                rebuild_multi_attribute_gsis: false,
                recompute_vector_sizes: false,
                fill_hash_prefixes: false,
                record_physical_names: false,
                record_stream_history: true,
                record_index_tie_order: true,
                rewrite_key_digests: true,
                create_restore_journal: true,
                index_stream_records: true,
                read_only: false,
                newer_than_this_build: None,
            }
        );
    }

    #[test]
    fn a_database_at_stream_history_records_the_tie_order_and_rewrites_key_digests() {
        assert_eq!(
            open_migrations(Some(STREAM_HISTORY)),
            OpenMigrations {
                rebuild_multi_attribute_gsis: false,
                recompute_vector_sizes: false,
                fill_hash_prefixes: false,
                record_physical_names: false,
                record_stream_history: false,
                record_index_tie_order: true,
                rewrite_key_digests: true,
                create_restore_journal: true,
                index_stream_records: true,
                read_only: false,
                newer_than_this_build: None,
            }
        );
    }

    #[test]
    fn a_database_at_the_tie_order_only_rewrites_key_digests() {
        assert_eq!(
            open_migrations(Some(INDEX_TIE_ORDER)),
            OpenMigrations {
                rebuild_multi_attribute_gsis: false,
                recompute_vector_sizes: false,
                fill_hash_prefixes: false,
                record_physical_names: false,
                record_stream_history: false,
                record_index_tie_order: false,
                rewrite_key_digests: true,
                create_restore_journal: true,
                index_stream_records: true,
                read_only: false,
                newer_than_this_build: None,
            }
        );
    }

    #[test]
    fn a_database_at_full_key_digests_creates_the_restore_journal_and_indexes_stream_records() {
        assert_eq!(
            open_migrations(Some(FULL_KEY_DIGESTS)),
            OpenMigrations {
                rebuild_multi_attribute_gsis: false,
                recompute_vector_sizes: false,
                fill_hash_prefixes: false,
                record_physical_names: false,
                record_stream_history: false,
                record_index_tie_order: false,
                rewrite_key_digests: false,
                create_restore_journal: true,
                index_stream_records: true,
                read_only: false,
                newer_than_this_build: None,
            }
        );
    }

    #[test]
    fn a_database_at_the_restore_journal_only_indexes_stream_records() {
        assert_eq!(
            open_migrations(Some(RESTORE_JOURNAL)),
            OpenMigrations {
                rebuild_multi_attribute_gsis: false,
                recompute_vector_sizes: false,
                fill_hash_prefixes: false,
                record_physical_names: false,
                record_stream_history: false,
                record_index_tie_order: false,
                rewrite_key_digests: false,
                create_restore_journal: false,
                index_stream_records: true,
                read_only: false,
                newer_than_this_build: None,
            }
        );
    }

    #[test]
    fn a_database_at_this_version_runs_nothing() {
        assert_eq!(
            open_migrations(Some(SCHEMA_VERSION)),
            OpenMigrations {
                rebuild_multi_attribute_gsis: false,
                recompute_vector_sizes: false,
                fill_hash_prefixes: false,
                record_physical_names: false,
                record_stream_history: false,
                record_index_tie_order: false,
                rewrite_key_digests: false,
                create_restore_journal: false,
                index_stream_records: false,
                read_only: false,
                newer_than_this_build: None,
            }
        );
    }

    #[test]
    fn a_database_from_a_newer_build_runs_nothing_and_says_so() {
        assert_eq!(
            open_migrations(Some(SCHEMA_VERSION + 1)),
            OpenMigrations {
                rebuild_multi_attribute_gsis: false,
                recompute_vector_sizes: false,
                fill_hash_prefixes: false,
                record_physical_names: false,
                record_stream_history: false,
                record_index_tie_order: false,
                rewrite_key_digests: false,
                create_restore_journal: false,
                index_stream_records: false,
                read_only: false,
                newer_than_this_build: Some(SCHEMA_VERSION + 1),
            }
        );
    }

    #[test]
    fn the_read_only_refusal_names_the_tables_and_says_how_to_upgrade() {
        let tables =
            |names: &[&str]| -> Vec<String> { names.iter().map(|name| name.to_string()).collect() };
        assert_eq!(
            read_only_needs_index_tie_order(&tables(&["Ties"])),
            "this database holds secondary indexes an earlier version of Dynoxide \
             wrote (those of table Ties), which need copying into the layout this \
             version reads before they can be read, and it is open read-only. To \
             upgrade it, open it writable once, with the database file and the -wal \
             and -shm files beside it all writable: a read-only open gives those two \
             the database file's permissions when it creates them or finds them \
             empty. After that it opens read-only as it is. The database has not \
             been changed."
        );
        assert!(
            read_only_needs_index_tie_order(&tables(&["A", "B"]))
                .contains(" (those of tables A and B),")
        );
        assert!(
            read_only_needs_index_tie_order(&tables(&["A", "B", "C"]))
                .contains(" (those of tables A, B and C),")
        );
        assert!(
            read_only_needs_index_tie_order(&tables(&["A", "B", "C", "D", "E"]))
                .contains(" (those of tables A, B, C and 2 more),")
        );
        assert!(read_only_needs_index_tie_order(&[]).contains("Dynoxide wrote, which need"));
    }

    #[test]
    fn the_read_only_refusal_for_key_digests_names_the_tables() {
        let tables =
            |names: &[&str]| -> Vec<String> { names.iter().map(|name| name.to_string()).collect() };
        assert_eq!(
            read_only_needs_key_digests(&tables(&["Users"])),
            "this database holds items an earlier version of Dynoxide wrote (in table \
             Users), which need the digest a Scan orders them by written in full before \
             they can be read, and it is open read-only. To upgrade it, open it \
             writable once, with the database file and the -wal and -shm files beside \
             it all writable: a read-only open gives those two the database file's \
             permissions when it creates them or finds them empty. After that it opens \
             read-only as it is. The database has not been changed."
        );
        assert!(
            read_only_needs_key_digests(&tables(&["A", "B", "C", "D"]))
                .contains(" (in tables A, B, C and 1 more),")
        );
    }

    #[test]
    fn a_full_disk_while_rewriting_key_digests_says_how_much_room_it_needs() {
        let full = key_digests_failed("Users", Some(2_500_001), "database or disk is full");
        assert!(
            full.contains("of table Users: database or disk is full."),
            "{full}"
        );
        assert!(
            full.contains(&format!(
                "about {KEY_DIGESTS_ROOM} times the size of the largest table (the \
                 database file is 3 MB)"
            )),
            "{full}"
        );
        assert_eq!(
            full.contains(&format!(
                "about {KEY_DIGESTS_TEMPORARY_BYTES_PER_ITEM} bytes for each item"
            )),
            !cfg!(feature = "_has-encryption"),
            "{full}"
        );
        let other = key_digests_failed("Users", None, "disk I/O error");
        assert!(
            other.ends_with("and the next open carries on from it."),
            "{other}"
        );
        assert!(!other.contains("disk space"), "{other}");
    }

    #[test]
    fn the_upgrade_lines_say_what_is_copied() {
        assert_eq!(
            upgrading_line(),
            "Dynoxide is upgrading this database into the layout this version reads. \
             A large database can take a while, and nothing else can use it until \
             this is done."
        );
        assert!(upgrading_line().starts_with(UPGRADING_LINE_START));
        assert_eq!(
            upgraded_line(1, 2, 0, 0.04),
            "Dynoxide finished upgrading this database in 0.0s, having copied 1 \
             secondary index table (2 rows)."
        );
        assert_eq!(
            upgraded_line(3, 1_200_000, 0, 12.25),
            "Dynoxide finished upgrading this database in 12.2s, having copied 3 \
             secondary index tables (1200000 rows)."
        );
        assert_eq!(
            upgraded_line(0, 0, 0, 0.31),
            "Dynoxide finished upgrading this database in 0.3s."
        );
        assert_eq!(
            upgraded_line(0, 0, 1, 0.5),
            "Dynoxide finished upgrading this database in 0.5s, having rewritten the \
             key digest of 1 item."
        );
        assert_eq!(
            upgraded_line(2, 40, 300, 1.0),
            "Dynoxide finished upgrading this database in 1.0s, having copied 2 \
             secondary index tables (40 rows) and rewritten the key digest of 300 items."
        );
        // The finishing line must not read as the starting one to a launcher.
        assert!(!upgraded_line(1, 2, 0, 0.04).starts_with(UPGRADING_LINE_START));
    }

    #[test]
    fn a_full_disk_is_named_with_the_room_the_copy_needs() {
        let message = index_copy_failed(
            "T",
            "g",
            400_000,
            Some(1_051_000_000),
            "backend: database or disk is full",
        );
        let temporary = if cfg!(feature = "_has-encryption") {
            ""
        } else {
            " It also needs about 207 bytes for each row of the index it copies (about 83 \
             MB for this one) wherever SQLite keeps temporary files: the directory \
             SQLITE_TMPDIR or TMPDIR names, or else the system's temporary directory. \
             Either can be the one that filled."
        };
        assert_eq!(
            message,
            format!(
                "upgrading this database stopped while copying index g of table T (400000 \
                 rows) into the layout this version reads: backend: database or disk is \
                 full. The copy ran out of disk space. Each index is copied whole before \
                 the old copy is dropped, so the upgrade needs free space of about 3.1 \
                 times the size of the largest index (the database file is 1051 MB) on \
                 the volume that holds the database.{temporary} That index and any after \
                 it are as they were. Free some space and open the database again; the \
                 upgrade carries on from this index."
            )
        );
        let other = index_copy_failed("T", "g", 7, None, "backend: no such table: x");
        assert_eq!(
            other,
            "upgrading this database stopped while copying index g of table T (7 rows) \
             into the layout this version reads: backend: no such table: x. That index \
             and any after it are as they were, and the next open carries on from it."
        );
    }

    #[test]
    fn only_a_version_past_this_one_is_refused() {
        for recorded in [None, Some(1), Some(SCHEMA_VERSION)] {
            assert_eq!(refuse_newer(recorded), Ok(()), "{recorded:?}");
        }
        let message = refuse_newer(Some(SCHEMA_VERSION + 1)).unwrap_err();
        assert_eq!(
            message,
            format!(
                "this database was written by a newer version of Dynoxide (schema version \
                 {}; this build reads up to schema version {SCHEMA_VERSION}). Upgrade \
                 Dynoxide to open it. The file has not been changed.",
                SCHEMA_VERSION + 1
            )
        );
    }

    #[test]
    fn a_recorded_version_reads_only_as_digits() {
        assert_eq!(parse_recorded(None), Ok(None));
        assert_eq!(parse_recorded(Some("11")), Ok(Some(11)));
        assert_eq!(parse_recorded(Some(" 11 ")), Ok(Some(11)));
        assert_eq!(parse_recorded(Some("4294967295")), Ok(Some(u32::MAX)));
    }

    #[test]
    fn digits_past_the_version_type_are_a_newer_build() {
        for value in ["4294967296", "99999999999"] {
            assert_eq!(
                parse_recorded(Some(value)),
                Err(newer_than_this_build(value)),
                "{value}"
            );
        }
        assert!(newer_than_this_build("99999999999").contains("schema version 99999999999;"));
    }

    #[test]
    fn a_recorded_version_that_is_not_a_number_is_refused() {
        for value in ["eleven", "-1", "+11", "", "1.5", "1 1"] {
            let message = parse_recorded(Some(value)).unwrap_err();
            assert_eq!(
                message,
                format!(
                    "this database records a schema version Dynoxide can't read ({value:?}). \
                     It was not written by any build of Dynoxide. The file has not been changed."
                ),
                "{value}"
            );
        }
    }
}
