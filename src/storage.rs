#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
use crate::errors::{DynoxideError, Result};
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
use crate::storage_backend::clock::{Clock, SystemClock};
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
use crate::storage_backend::journal_time::JournalTime;
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
use crate::storage_backend::names::{DataTable, IndexKind, IndexTable};
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
use crate::storage_backend::sql_builders;
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
use crate::storage_backend::sql_builders::{ScanOrder, SqlParam};
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
use crate::storage_backend::{ScannedRow, without_digests};
use crate::types::AttributeValue;
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
use rusqlite::{Connection, params};
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
use std::{
    cell::{Cell, RefCell},
    collections::HashMap,
    sync::Arc,
};

// The schema version this build writes. It lives in `sql_builders` so the
// wasm backend records the same version on open.
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
use crate::storage_backend::sql_builders::SCHEMA_VERSION;

/// How long a connection to a database file waits, while it opens, for a lock
/// another process holds before it reports the database locked. Another
/// Dynoxide opening the same file holds its write lock while it brings the
/// file up to date, which can take longer than five seconds on a large file.
/// Once the file is open the connection waits [`REQUEST_BUSY_TIMEOUT`]
/// instead. An in-memory database has no other process to wait for and keeps
/// the default throughout.
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
const OPEN_BUSY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// How long an open connection waits for a lock another process holds:
/// rusqlite's default. Every request waits behind the one holding the
/// connection, so a request held up by another process gives up after this
/// rather than holding the rest up for [`OPEN_BUSY_TIMEOUT`].
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
const REQUEST_BUSY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// Prepared statements kept per connection: each table has its own, and with 24
/// tables in use at once rusqlite's default of 16 ran 17% more instructions than
/// keeping none, where 128 ran 14% fewer.
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
const STATEMENT_CACHE_CAPACITY: usize = 128;

#[cfg(test)]
thread_local! {
    /// The busy timeout a connection on this thread had when it finished
    /// opening: its migrations ran under it. For tests of the two phases.
    static OPENED_WITH_BUSY_TIMEOUT_MS: std::cell::Cell<Option<i64>> =
        const { std::cell::Cell::new(None) };
}

// ---------------------------------------------------------------------------
// MD5-based hash prefix for parallel scan (dynalite-compatible)
// ---------------------------------------------------------------------------

/// The salt the key digest starts from, as dynalite found it.
const KEY_DIGEST_SALT: &[u8] = b"Outliers";

/// The bytes of a key value that the salted key digest covers:
/// - `S`: UTF-8 bytes of the string
/// - `N`: Oracle packed BCD encoding via `num_to_buffer`
/// - `B`: raw binary bytes
///
/// Nothing marks the type or the length, and a value that can't be a key
/// gives no bytes.
fn key_digest_bytes(value: &AttributeValue) -> Vec<u8> {
    match value {
        AttributeValue::S(s) => s.as_bytes().to_vec(),
        AttributeValue::N(n) => num_to_buffer(n),
        AttributeValue::B(b) => b.clone(),
        _ => vec![], // Should not happen for valid keys
    }
}

/// `MD5("Outliers" + bytes)` as 32 lower-case hex characters: the digest
/// behind both a parallel Scan's item order and the order of rows tied on an
/// index key. Comparing two of these as text compares the digests as unsigned
/// big-endian numbers.
fn salted_key_digest(bytes: &[u8]) -> String {
    let mut context = md5::Context::new();
    context.consume(KEY_DIGEST_SALT);
    context.consume(bytes);
    lower_hex_digest(context.compute())
}

/// The digest of a partition key value that a Scan orders its item by, as
/// 32 lowercase hex characters: the `hash_prefix` a base row stores.
///
/// Uses `MD5("Outliers" + key_bytes)` where `key_bytes` depends on the
/// attribute type:
/// - `S`: UTF-8 bytes of the string
/// - `N`: Oracle packed BCD encoding via `num_to_buffer`
/// - `B`: raw binary bytes
pub fn compute_hash_prefix(pk_value: &AttributeValue) -> String {
    salted_key_digest(&key_digest_bytes(pk_value))
}

/// The `hash_prefix` a base row whose stored partition key string is `pk`
/// holds: [`compute_hash_prefix`] of the value it holds, or empty for a
/// string that does not read back as a key.
pub(crate) fn base_row_digest(pk: &str) -> String {
    stored_key_digest(pk).unwrap_or_default()
}

/// [`partition_key_digest`] of the one key value a stored key string holds,
/// or `None` for a string that does not read back as a key.
pub(crate) fn stored_key_digest(key_string: &str) -> Option<String> {
    if let Some(string) = key_string.strip_prefix("S:") {
        return Some(salted_key_digest(string.as_bytes()));
    }
    crate::types::key_value_from_key_string(key_string)
        .map(|value| salted_key_digest(&key_digest_bytes(&value)))
}

/// The digest that orders index rows sharing a full index key: the salted key
/// digest of the values the given stored key strings hold, one after another
/// with nothing between them, as 32 lower-case hex characters.
///
/// `key_strings` are the base table key columns of an index row, already
/// narrowed to the ones the index's rule covers (see `IndexDef::tie_hash` in
/// `actions::gsi`, which every caller should go through). A key string that
/// does not read back as a key contributes no bytes, so every row still gets
/// a digest.
pub fn index_tie_hash(key_strings: &[&str]) -> String {
    let mut context = md5::Context::new();
    context.consume(KEY_DIGEST_SALT);
    for key_string in key_strings {
        // A string key is stored as `S:` and the string itself, so its bytes
        // are read where they lie. A number or a binary key is stored in
        // another form than the one the digest takes, and is read back first.
        if let Some(string) = key_string.strip_prefix("S:") {
            context.consume(string.as_bytes());
        } else if let Some(value) = crate::types::key_value_from_key_string(key_string) {
            context.consume(key_digest_bytes(&value));
        }
    }
    lower_hex_digest(context.compute())
}

/// An MD5 digest as 32 lower-case hex characters, the text
/// `format!("{:x}", digest)` gives. It is read from a table rather than
/// formatted, because the formatter goes through `core::fmt` once for each
/// byte, which costs more than the MD5 itself on a write that works out a
/// digest for each of its indexes.
fn lower_hex_digest(digest: md5::Digest) -> String {
    const HEX_DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut hex = String::with_capacity(32);
    for byte in digest.0 {
        hex.push(char::from(HEX_DIGITS[usize::from(byte >> 4)]));
        hex.push(char::from(HEX_DIGITS[usize::from(byte & 0x0f)]));
    }
    hex
}

/// The digest DynamoDB places a partition key by, whose order a Scan walks
/// the partitions in and whose value decides a parallel Scan's segment, as 32
/// lower-case hex characters. One value is the salted key digest of its bytes.
/// A key of several attributes, as a multi-attribute global index has, takes
/// for each value in key schema order its byte length as a four-byte
/// big-endian number and then its bytes (captured eu-west-2 and us-east-1,
/// 2026-11-06: the only encoding of 1,120 tried that gave both the scan order
/// and the segments of all twelve key combinations).
pub(crate) fn partition_key_digest(values: &[&AttributeValue]) -> String {
    let parts: Vec<Vec<u8>> = values.iter().map(|value| key_digest_bytes(value)).collect();
    digest_of_key_parts(&parts)
}

/// [`partition_key_digest`] over the bytes of each attribute of a key.
fn digest_of_key_parts(parts: &[Vec<u8>]) -> String {
    let mut context = md5::Context::new();
    context.consume(KEY_DIGEST_SALT);
    if let [bytes] = parts {
        context.consume(bytes);
    } else {
        for bytes in parts {
            let length = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
            context.consume(length.to_be_bytes());
            context.consume(bytes);
        }
    }
    lower_hex_digest(context.compute())
}

/// `partition_key_digest` of the values the given stored key strings hold,
/// one for each attribute of the key an index reads by. A key string that
/// does not read back as a key contributes no bytes, as in the tie digest, so
/// every index row gets a digest.
pub fn index_partition_hash(key_strings: &[&str]) -> String {
    let parts: Vec<Vec<u8>> = key_strings
        .iter()
        .map(|key_string| match key_string.strip_prefix("S:") {
            Some(string) => string.as_bytes().to_vec(),
            None => crate::types::key_value_from_key_string(key_string)
                .map(|value| key_digest_bytes(&value))
                .unwrap_or_default(),
        })
        .collect();
    digest_of_key_parts(&parts)
}

/// The value a stored digest stands for, or `None` for anything but 32 hex
/// characters.
pub(crate) fn digest_value(digest: &str) -> Option<u128> {
    if digest.len() != 32 {
        return None;
    }
    u128::from_str_radix(digest, 16).ok()
}

/// The digests, first and last inclusive, segment `segment` of
/// `total_segments` holds. With `H = 2^128 - 1`, segment `s` of `N` runs from
/// `s * floor(H / N)` to `(s + 1) * floor(H / N) - 1`, and the last runs to
/// `H`. Captured eu-west-2 and us-east-1, 2026-11-06: it fits all 70 charges
/// of empty tables split 1 to 64 ways, where the same rule over `2^128` fits
/// 43.
pub fn segment_bounds(segment: u32, total_segments: u32) -> (u128, u128) {
    let total = total_segments.max(1);
    let width = u128::MAX / u128::from(total);
    let start = width * u128::from(segment.min(total - 1));
    let end = if segment + 1 >= total {
        u128::MAX
    } else {
        start + width - 1
    };
    (start, end)
}

/// The partition of `partitions` a digest falls in: partition `j` of `P`
/// starts at `j * floor(H / P)`, and the last runs to `H`, as the segments
/// do (see [`segment_bounds`]).
pub(crate) fn partition_of(digest: u128, partitions: u32) -> u32 {
    let partitions = partitions.max(1);
    let width = u128::MAX / u128::from(partitions);
    u32::try_from(digest / width)
        .unwrap_or(u32::MAX)
        .min(partitions - 1)
}

/// Convert a DynamoDB number string to Oracle-style packed BCD bytes.
///
/// Faithfully ports dynalite's `numToBuffer` function from `db/index.js`.
/// Uses Big.js semantics: `num.s` (sign), `num.c` (coefficient digits),
/// `num.e` (exponent = position of first digit relative to decimal point - 1).
fn num_to_buffer(num_str: &str) -> Vec<u8> {
    let trimmed = num_str.trim();
    if trimmed.is_empty() {
        return vec![0x80];
    }

    use bigdecimal::BigDecimal;
    use std::str::FromStr;

    let bd = match BigDecimal::from_str(trimmed) {
        Ok(v) => v,
        Err(_) => return vec![0x80],
    };

    if bd.sign() == bigdecimal::num_bigint::Sign::NoSign {
        return vec![0x80];
    }

    let is_negative = bd.sign() == bigdecimal::num_bigint::Sign::Minus;
    let bd_abs = if is_negative { -&bd } else { bd.clone() };

    let (mantissa, exponent) = extract_mantissa_and_exponent(&bd_abs);
    if mantissa.is_empty() {
        return vec![0x80];
    }

    // JS: scale = num.s (-1 for negative, 1 for positive)
    // JS: appendZero = exponent % 2 ? 1 : 0
    let append_zero: i64 = if exponent % 2 != 0 { 1 } else { 0 };
    let byte_len_no_exp = ((mantissa.len() as i64 + append_zero + 1) / 2) as usize;

    let mut byte_array: Vec<u8>;
    if byte_len_no_exp < 20 && is_negative {
        byte_array = vec![0u8; byte_len_no_exp + 2];
        byte_array[byte_len_no_exp + 1] = 102;
    } else {
        byte_array = vec![0u8; byte_len_no_exp + 1];
    }

    // byteArray[0] = Math.floor((exponent + appendZero) / 2) - 64
    // For negative exponents, JS Math.floor(-3/2) = -2, matching Rust integer division
    // for negative values we need floor division, not truncation.
    let exp_sum = exponent + append_zero;
    let exp_byte_val = floor_div(exp_sum, 2) - 64;
    if is_negative {
        // byteArray[0] ^= 0xffffffff - JS bitwise XOR on a number
        // This effectively does a bitwise NOT on the low byte
        byte_array[0] = (exp_byte_val ^ !0i64) as u8;
    } else {
        byte_array[0] = exp_byte_val as u8;
    }

    // The main loop faithfully mirrors the JS for loop.
    // JS uses mantissaIndex as a signed int that can be decremented to -1.
    let mut mi: i64 = 0; // mantissaIndex (signed to allow -1)
    let mlen = mantissa.len() as i64;
    let mut appended_zero = false;

    while mi < mlen {
        let bai = ((mi + append_zero) / 2 + 1) as usize; // byteArrayIndex
        if append_zero != 0 && mi == 0 && !appended_zero {
            byte_array[bai] = 0;
            appended_zero = true;
            mi -= 1; // JS: mantissaIndex--
        } else if (mi + append_zero) % 2 == 0 {
            byte_array[bai] = mantissa[mi as usize] * 10;
        } else {
            byte_array[bai] += mantissa[mi as usize];
        }

        // Finalise byte: if odd position or last mantissa digit
        if ((mi + append_zero) % 2 != 0) || (mi == mlen - 1) {
            if is_negative {
                byte_array[bai] = 101u8.wrapping_sub(byte_array[bai]);
            } else {
                byte_array[bai] = byte_array[bai].wrapping_add(1);
            }
        }

        mi += 1; // JS: for loop increment
    }

    byte_array
}

/// Floor division for signed integers (matching JS Math.floor for division).
fn floor_div(a: i64, b: i64) -> i64 {
    let d = a / b;
    let r = a % b;
    if (r != 0) && ((r ^ b) < 0) { d - 1 } else { d }
}

/// Extract mantissa digits and exponent from a BigDecimal.
///
/// Returns (digits, exponent) matching Big.js semantics where:
/// - digits: array of individual digits [2, 5, 1] for "251"
/// - exponent: number of digits before the decimal point
///   e.g., "251" → exponent=3, "0.012345" → exponent=-1
fn extract_mantissa_and_exponent(bd: &bigdecimal::BigDecimal) -> (Vec<u8>, i64) {
    // Normalize to remove trailing zeros
    let normalized = bd.normalized();

    // Get the string representation without scientific notation
    // We need the digits and the position of the decimal point
    let (bigint, scale) = normalized.as_bigint_and_exponent();
    let digits_str = bigint.to_string();
    let digits_str = digits_str.trim_start_matches('-');

    let digits: Vec<u8> = digits_str
        .chars()
        .map(|c| c.to_digit(10).unwrap() as u8)
        .collect();

    // scale = number of digits after decimal point in the representation
    // exponent (Big.js style) = number_of_digits - scale = digits.len() as i64 - scale
    let exponent = digits.len() as i64 - scale;

    (digits, exponent)
}

/// Whether a key digest, 32 hex characters as [`compute_hash_prefix`] gives
/// it, falls in segment `segment` of `total_segments` (see
/// [`segment_bounds`]). Anything else falls in none.
pub fn hash_in_segment(digest: &str, segment: u32, total_segments: u32) -> bool {
    let (start, end) = segment_bounds(segment, total_segments);
    digest_value(digest).is_some_and(|value| (start..=end).contains(&value))
}

/// Parameters for scan operations (base table or GSI).
#[derive(Debug, Default)]
pub struct ScanParams<'a> {
    pub limit: Option<usize>,
    pub exclusive_start_pk: Option<&'a str>,
    pub exclusive_start_sk: Option<&'a str>,
    pub segment: Option<u32>,
    pub total_segments: Option<u32>,
    /// For LSI pagination: base table PK for composite cursor.
    pub exclusive_start_base_pk: Option<&'a str>,
    /// For LSI pagination: base table SK for composite cursor.
    pub exclusive_start_base_sk: Option<&'a str>,
    /// For index pagination: the tie digest of the base table key the cursor
    /// names, worked out from that key with `IndexDef::tie_hash`. An index
    /// orders rows sharing an index key by it, so the cursor needs it to
    /// resume inside such a group. An index read given both base key fields
    /// and not this one is refused with an error.
    pub exclusive_start_tie_hash: Option<&'a str>,
    /// For a parallel scan: the digest of the partition key the cursor names,
    /// as the rows store it, which a parallel scan orders its segment by. A
    /// table read works it out from `exclusive_start_pk` when it is missing.
    /// An index read needs it, from `IndexDef::partition_hash`, with
    /// `exclusive_start_tie_hash` and both base key fields, and is refused
    /// without them.
    pub exclusive_start_digest: Option<&'a str>,
}

/// Parameters for inserting table metadata.
#[derive(Debug, Default)]
pub struct CreateTableMetadata<'a> {
    pub table_name: &'a str,
    pub key_schema: &'a str,
    pub attribute_definitions: &'a str,
    pub gsi_definitions: Option<&'a str>,
    pub lsi_definitions: Option<&'a str>,
    pub provisioned_throughput: Option<&'a str>,
    pub created_at: i64,
    pub sse_specification: Option<&'a str>,
    pub table_class: Option<&'a str>,
    pub deletion_protection_enabled: bool,
    pub billing_mode: Option<&'a str>,
    pub on_demand_throughput: Option<&'a str>,
    pub vector_index_definitions: Option<&'a str>,
}

/// Parameters for query operations (base table or GSI).
#[derive(Debug, Default)]
pub struct QueryParams<'a> {
    pub sk_condition: Option<&'a str>,
    pub sk_params: &'a [&'a str],
    pub forward: bool,
    pub limit: Option<usize>,
    pub exclusive_start_sk: Option<&'a str>,
    /// For LSI pagination: base table PK for composite cursor.
    pub exclusive_start_base_pk: Option<&'a str>,
    /// For LSI pagination: base table SK for composite cursor.
    pub exclusive_start_base_sk: Option<&'a str>,
    /// For index pagination: the tie digest of the base table key the cursor
    /// names (see [`ScanParams::exclusive_start_tie_hash`]).
    pub exclusive_start_tie_hash: Option<&'a str>,
}

/// Low-level SQLite storage layer.
///
/// Manages the SQLite connection, metadata tables, and per-DynamoDB-table
/// data tables. All SQL lives here: higher layers work with Rust types.
///
/// Native-only: this type is the rusqlite-backed backend and is compiled out
/// of backend-neutral builds (for example `wasm-sqlite`).
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
pub struct Storage {
    conn: Connection,
    /// In-memory cache of table metadata to avoid repeated SQLite reads.
    /// Safe to use `RefCell` because `Storage` is always behind `Arc<Mutex<>>`.
    metadata_cache: RefCell<HashMap<String, TableMetadata>>,
    /// `PRAGMA data_version` as it was just before the first row now in
    /// `metadata_cache` was read, or `None` while the cache has been empty
    /// since it was last cleared. The pragma changes only when another
    /// connection commits, so while it still reads this value every cached
    /// row is as `_tables` holds it: this connection drops a row it changes.
    metadata_version: Cell<Option<i64>>,
    /// Whether no other connection can reach this database: one in memory or
    /// a private temporary one, opened by [`Storage::memory`] or for a staged
    /// upgrade. `PRAGMA data_version` can't change for it, so it isn't asked.
    no_other_connection: bool,
    /// Whether `_tables` has the `physical_name` and `index_tables` columns,
    /// which a database recorded before schema version 13 lacks until the
    /// open's step adds them. Decides the column list metadata reads select.
    physical_name_columns: Cell<bool>,
    /// Whether the open transaction added those columns, so a rollback that
    /// undoes it has to ask again whether they are there.
    columns_added_in_transaction: Cell<bool>,
    /// Wall-clock used by stream / TTL paths. Defaults to [`SystemClock`].
    clock: Arc<dyn Clock>,
    /// The time the restore journal's triggers stamp a row with, from
    /// `clock`, fixed for each write transaction.
    journal_time: Arc<JournalTime>,
    /// Countdown to a forced GSI insert failure, for tests that need a write
    /// to fail part way through its index fan-out. `None` never fires. Compiled
    /// out of every build but the crate's own unit tests.
    #[cfg(test)]
    gsi_insert_fault: RefCell<Option<u32>>,
    /// Countdown to a forced failure rewriting one row's stored size, for
    /// tests that need a size recompute to fail part way through. `None` never
    /// fires. Compiled out of every build but the crate's own unit tests.
    #[cfg(test)]
    item_size_fault: RefCell<Option<u32>>,
    /// Countdown to a forced failure of a schema change an open makes, for
    /// tests that need one to fail for a reason other than a column already
    /// being there. `None` never fires.
    #[cfg(test)]
    schema_change_fault: RefCell<Option<u32>>,
    /// Countdown to a forced failure of a write the copy of an index table
    /// makes that is not a schema change: a page of digests stored, the
    /// statement that copies the rows, the version recorded, the commit.
    /// `None` never fires.
    #[cfg(test)]
    index_copy_fault: RefCell<Option<u32>>,
    /// Something a test runs when an open reaches a point, such as another
    /// process writing the file, before the open takes its next write lock.
    #[cfg(test)]
    open_hook: RefCell<Option<OpenHook>>,
}

/// Registers `dynoxide_journal_ms()`, the time the restore journal's triggers
/// stamp a row with (see [`JournalTime`]), on a native connection.
///
/// Every connection that can write a data table registers it: each one
/// [`Storage`] opens, the private copy a snapshot restore migrates, and the
/// in-memory copy [`Storage::backup_to_memory`] returns. The one connection
/// left out is the snapshot file [`Storage::restore_from`] reads, which is
/// opened read-only and so can write nothing. The time is fixed for each
/// transaction [`Storage::begin_transaction`] begins.
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
trait RegisterJournalTime {
    /// Register the function on `conn`. It is marked innocuous, which a
    /// trigger needs to call it on a connection with `trusted_schema` off.
    fn register(self: &Arc<Self>, conn: &Connection) -> rusqlite::Result<()>;
}

#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
impl RegisterJournalTime for JournalTime {
    fn register(self: &Arc<Self>, conn: &Connection) -> rusqlite::Result<()> {
        let time = Arc::clone(self);
        conn.create_scalar_function(
            "dynoxide_journal_ms",
            0,
            rusqlite::functions::FunctionFlags::SQLITE_UTF8
                | rusqlite::functions::FunctionFlags::SQLITE_INNOCUOUS,
            move |_| Ok(time.now_ms()),
        )
    }
}

/// A native migration step's body: the schema changes that bring a database to
/// the step's version, run inside the step's transaction.
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
type NativeStep = fn(&Storage) -> Result<()>;

/// What a test runs when an open reaches a point.
#[cfg(test)]
type OpenHook = (OpenPoint, Box<dyn FnOnce() + Send>);

/// A point in an open where a test can act. Each is reached just before the
/// write lock it names is taken.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OpenPoint {
    /// Before `create_metadata_tables` takes its lock.
    MetadataLock,
    /// Before the native step to this version takes its lock.
    Step(u32),
    /// Before the steps shared with the wasm backend.
    SharedSteps,
    /// Before an index table's rows are counted for the copy into the tie
    /// order's layout, outside any lock.
    IndexRowCount,
}

#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
impl Storage {
    /// Open a persistent database at the given path.
    pub fn new(path: &str) -> Result<Self> {
        let conn = Connection::open(path)?;
        conn.set_prepared_statement_cache_capacity(STATEMENT_CACHE_CAPACITY);
        conn.busy_timeout(OPEN_BUSY_TIMEOUT)?;
        let mut storage = Self {
            conn,
            metadata_cache: RefCell::new(HashMap::new()),
            metadata_version: Cell::new(None),
            no_other_connection: false,
            physical_name_columns: Cell::new(false),
            columns_added_in_transaction: Cell::new(false),
            #[cfg(test)]
            gsi_insert_fault: RefCell::new(None),
            #[cfg(test)]
            item_size_fault: RefCell::new(None),
            #[cfg(test)]
            schema_change_fault: RefCell::new(None),
            #[cfg(test)]
            index_copy_fault: RefCell::new(None),
            #[cfg(test)]
            open_hook: RefCell::new(None),
            clock: Arc::new(SystemClock),
            journal_time: JournalTime::new(),
        };
        storage
            .open_checked()
            .map_err(Self::maybe_encrypted_error)?;
        storage.conn.busy_timeout(REQUEST_BUSY_TIMEOUT)?;
        Ok(storage)
    }

    /// Let `successes` GSI inserts through, then fail every one after that, so
    /// a write fails part way through its index fan-out. Nothing else can
    /// produce that: a fan-out either runs to completion or the whole write
    /// was rejected before it started. Pass 0 to fail the first insert.
    #[cfg(test)]
    pub(crate) fn fail_gsi_insert_after(&self, successes: u32) {
        *self.gsi_insert_fault.borrow_mut() = Some(successes);
    }

    /// Consume one step of the armed countdown, erroring when it reaches zero.
    #[cfg(test)]
    pub(crate) fn check_gsi_insert_fault(&self) -> Result<()> {
        Self::count_down(&self.gsi_insert_fault, "injected GSI insert failure")
    }

    /// `sql`, or once the schema change countdown runs out, a statement SQLite
    /// refuses for a reason other than a column already being there or a
    /// table being missing, which an error from the backend would report as a
    /// deleted table.
    #[cfg(test)]
    fn schema_change_or_fault<'a>(&self, sql: &'a str) -> &'a str {
        if Self::count_down(&self.schema_change_fault, "").is_err() {
            "SELECT injected_schema_change_failure()"
        } else {
            sql
        }
    }

    /// Consume one step of the index copy countdown, erroring when it
    /// reaches zero.
    #[cfg(test)]
    pub(crate) fn check_index_copy_fault(&self) -> Result<()> {
        Self::count_down(&self.index_copy_fault, "injected index copy failure")
    }

    /// Run the test's open hook if it waits for `point`.
    #[cfg(test)]
    fn reach_open_point(&self, point: OpenPoint) {
        let due = matches!(&*self.open_hook.borrow(), Some((at, _)) if *at == point);
        if due && let Some((_, hook)) = self.open_hook.borrow_mut().take() {
            hook();
        }
    }

    #[cfg(test)]
    fn count_down(fault: &RefCell<Option<u32>>, message: &str) -> Result<()> {
        let mut fault = fault.borrow_mut();
        match fault.as_mut() {
            Some(0) => Err(crate::errors::DynoxideError::InternalServerError(
                message.to_string(),
            )),
            Some(remaining) => {
                *remaining -= 1;
                Ok(())
            }
            None => Ok(()),
        }
    }

    /// Replace the [`Clock`] used by the stream and TTL paths. Returns `self`
    /// so callers can chain construction (`Storage::memory()?.with_clock(c)`).
    ///
    /// Default for every constructor is [`SystemClock`]. Tests use this to
    /// inject a `ManualClock`.
    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.journal_time.set_clock(Arc::clone(&clock));
        self.clock = clock;
        self
    }

    /// Borrow the active [`Clock`]. Used by stream and TTL paths.
    pub(crate) fn clock(&self) -> &dyn Clock {
        self.clock.as_ref()
    }

    /// If a SQLite error is SQLITE_NOTADB, return a clearer error message
    /// suggesting the database may be encrypted.
    fn maybe_encrypted_error(err: DynoxideError) -> DynoxideError {
        if let DynoxideError::SqliteError(ref sqlite_err) = err
            && let Some(rusqlite::ErrorCode::NotADatabase) = sqlite_err.sqlite_error_code()
        {
            return DynoxideError::InternalServerError(
                "Database file is encrypted or not a valid SQLite database. \
                     If encrypted, enable the `encryption` or `encryption-cc` feature \
                     and use Database::new_encrypted() with the correct key."
                    .to_string(),
            );
        }
        err
    }

    /// Open or create an encrypted persistent database at the given path.
    ///
    /// The key is passed to SQLCipher via `PRAGMA key`. The database file is
    /// encrypted at rest using AES-256-CBC. A database opened without calling
    /// `PRAGMA key` is treated as a normal unencrypted database by SQLCipher.
    #[cfg(feature = "_has-encryption")]
    pub fn new_encrypted(path: &str, key: &str) -> Result<Self> {
        use zeroize::Zeroize;

        let conn = Connection::open(path)?;
        conn.set_prepared_statement_cache_capacity(STATEMENT_CACHE_CAPACITY);
        conn.busy_timeout(OPEN_BUSY_TIMEOUT)?;
        // Safety: key is validated to be exactly 64 hex characters [0-9a-fA-F]
        // by Database::new_encrypted(), so no injection is possible in the
        // x'...' hex literal format. Note: pragma_update does NOT use parameter
        // binding for the PRAGMA value: hex validation is the sole injection defense.
        let mut pragma_val = format!("x'{key}'");
        conn.pragma_update(None, "key", &pragma_val)?;
        pragma_val.zeroize();
        // Verify the key works by reading from the database
        conn.execute_batch("SELECT count(*) FROM sqlite_master;")?;
        let mut storage = Self {
            conn,
            metadata_cache: RefCell::new(HashMap::new()),
            metadata_version: Cell::new(None),
            no_other_connection: false,
            physical_name_columns: Cell::new(false),
            columns_added_in_transaction: Cell::new(false),
            #[cfg(test)]
            gsi_insert_fault: RefCell::new(None),
            #[cfg(test)]
            item_size_fault: RefCell::new(None),
            #[cfg(test)]
            schema_change_fault: RefCell::new(None),
            #[cfg(test)]
            index_copy_fault: RefCell::new(None),
            #[cfg(test)]
            open_hook: RefCell::new(None),
            clock: Arc::new(SystemClock),
            journal_time: JournalTime::new(),
        };
        storage.open_checked()?;
        storage.conn.busy_timeout(REQUEST_BUSY_TIMEOUT)?;
        Ok(storage)
    }

    /// Open a database file without creating anything or running any
    /// migration, for tests that look at a file as an open would find it.
    #[cfg(test)]
    pub(crate) fn unmigrated(path: &str) -> Result<Self> {
        let storage = Self {
            conn: Connection::open(path)?,
            metadata_cache: RefCell::new(HashMap::new()),
            metadata_version: Cell::new(None),
            no_other_connection: false,
            physical_name_columns: Cell::new(false),
            columns_added_in_transaction: Cell::new(false),
            gsi_insert_fault: RefCell::new(None),
            item_size_fault: RefCell::new(None),
            schema_change_fault: RefCell::new(None),
            index_copy_fault: RefCell::new(None),
            open_hook: RefCell::new(None),
            clock: Arc::new(SystemClock),
            journal_time: JournalTime::new(),
        };
        storage.journal_time.register(&storage.conn)?;
        storage.reload_metadata_columns()?;
        Ok(storage)
    }

    /// Open an in-memory database (for tests and ephemeral use).
    pub fn memory() -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        conn.set_prepared_statement_cache_capacity(STATEMENT_CACHE_CAPACITY);
        let mut storage = Self {
            conn,
            metadata_cache: RefCell::new(HashMap::new()),
            metadata_version: Cell::new(None),
            no_other_connection: true,
            physical_name_columns: Cell::new(false),
            columns_added_in_transaction: Cell::new(false),
            #[cfg(test)]
            gsi_insert_fault: RefCell::new(None),
            #[cfg(test)]
            item_size_fault: RefCell::new(None),
            #[cfg(test)]
            schema_change_fault: RefCell::new(None),
            #[cfg(test)]
            index_copy_fault: RefCell::new(None),
            #[cfg(test)]
            open_hook: RefCell::new(None),
            clock: Arc::new(SystemClock),
            journal_time: JournalTime::new(),
        };
        storage.initialize()?;
        Ok(storage)
    }

    /// Initialise a database file, with no checkpoint as the connection
    /// closes until the open is accepted. A file refused when it is first
    /// read then keeps its `-wal` as it was, for the next open to recover,
    /// rather than having it written into the main file by a connection that
    /// was turned away. (An open that fails later may already have
    /// checkpointed as its steps committed.) An accepted open closes as
    /// usual.
    fn open_checked(&mut self) -> Result<()> {
        use rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE;
        self.conn
            .set_db_config(SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)?;
        self.initialize()?;
        self.conn
            .set_db_config(SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, false)?;
        Ok(())
    }

    /// Initialize the database: WAL mode, metadata tables, config.
    fn initialize(&mut self) -> Result<()> {
        self.journal_time.register(&self.conn)?;
        // Ahead of everything here that writes, the journal mode included, so
        // a file a newer build wrote is refused as it was found.
        refuse_newer_schema(&self.conn)?;
        // Enable WAL mode for better concurrency
        self.switch_to_wal()
            .and_then(|()| self.migrate_to_current())
            .map_err(|e| self.read_only_refusal(e))?;
        #[cfg(test)]
        OPENED_WITH_BUSY_TIMEOUT_MS.set(Some(self.conn.query_row(
            "PRAGMA busy_timeout",
            [],
            |r| r.get(0),
        )?));
        Ok(())
    }

    /// `err`, or the refusal a read-only open gives when what failed was a
    /// write the open had to make. The steps that check for a read-only file
    /// refuse it in their own words before writing; this covers the writes
    /// that come before them, such as the steps below schema version 11, which
    /// record their version whatever they find, and a column the stream
    /// record table gains. Each runs in a transaction that rolls back, so the
    /// file is left as it was.
    fn read_only_refusal(&self, err: DynoxideError) -> DynoxideError {
        // A step run through the storage backend hands the error on as text,
        // so SQLite's wording for `SQLITE_READONLY` is what both routes share.
        let write_refused = err
            .to_string()
            .contains("attempt to write a readonly database");
        if write_refused && self.conn.is_readonly(rusqlite::MAIN_DB).unwrap_or(false) {
            let message = if self.read_only_by_request() {
                crate::storage_backend::schema::read_only_needs_upgrade_by_request()
            } else {
                crate::storage_backend::schema::read_only_needs_upgrade()
            };
            return DynoxideError::InternalServerError(message);
        }
        err
    }

    /// Whether this connection is read-only because a read-only open was
    /// asked for, rather than forced by the file's permissions: the file is
    /// writable on disk, so only the open's mode can account for it.
    fn read_only_by_request(&self) -> bool {
        self.conn
            .path()
            .and_then(|path| std::fs::metadata(path).ok())
            .is_some_and(|meta| !meta.permissions().readonly())
    }

    /// Switch the database to WAL mode, unless it is in WAL mode already.
    ///
    /// The switch needs the file's exclusive lock. When two connections open
    /// a file that is not yet in WAL mode at once, both can hold a shared lock
    /// and want that lock, and SQLite then fails one of them at once with
    /// `SQLITE_BUSY` without calling the busy handler, so the busy timeout
    /// does not cover it. The switch is tried again until the connection's
    /// busy timeout has run out, and the last error is returned after that.
    /// Each try waits under the busy handler only for the time left, so the
    /// whole switch, the check of the current mode included, gives up within
    /// one busy timeout. Everything else the open writes takes its lock with
    /// `BEGIN IMMEDIATE`, which waits under the busy handler.
    fn switch_to_wal(&self) -> Result<()> {
        let timeout_ms: u32 = self
            .conn
            .query_row("PRAGMA busy_timeout", [], |r| r.get(0))?;
        let timeout = std::time::Duration::from_millis(timeout_ms.into());
        let deadline = std::time::Instant::now() + timeout;
        let mode: String = self
            .conn
            .query_row("PRAGMA journal_mode", [], |r| r.get(0))?;
        if mode.eq_ignore_ascii_case("wal") {
            return Ok(());
        }
        // Changing the journal mode is a write. A read-only connection reads
        // the file in the mode it is in, which is how a snapshot or any other
        // `VACUUM INTO` copy is found: in rollback mode, not WAL.
        if self.conn.is_readonly(rusqlite::MAIN_DB)? {
            return Ok(());
        }
        if timeout.is_zero() {
            // No busy timeout to wait within, so one try, as SQLite would.
            self.conn.pragma_update(None, "journal_mode", "WAL")?;
            return Ok(());
        }
        let switched = self.switch_to_wal_by(deadline);
        // Put the connection's own busy timeout back however the switch ended.
        let restored = self.conn.busy_timeout(timeout);
        switched?;
        restored?;
        Ok(())
    }

    /// Try the switch to WAL until it succeeds, fails with anything but
    /// `SQLITE_BUSY`, or `deadline` passes. Each try's busy timeout is the
    /// time left, so no try waits past `deadline`.
    fn switch_to_wal_by(&self, deadline: std::time::Instant) -> rusqlite::Result<()> {
        const RETRY_INTERVAL: std::time::Duration = std::time::Duration::from_millis(5);
        loop {
            self.conn
                .busy_timeout(deadline.saturating_duration_since(std::time::Instant::now()))?;
            match self.conn.pragma_update(None, "journal_mode", "WAL") {
                Err(rusqlite::Error::SqliteFailure(e, _))
                    if e.code == rusqlite::ErrorCode::DatabaseBusy
                        && std::time::Instant::now() < deadline =>
                {
                    std::thread::sleep(
                        RETRY_INTERVAL
                            .min(deadline.saturating_duration_since(std::time::Instant::now())),
                    );
                }
                result => return result,
            }
        }
    }

    /// Create the metadata tables if they are missing and run every migration
    /// the recorded schema version calls for. Runs on open, and on the scratch
    /// copy a restore brings up to date before it replaces this database.
    fn migrate_to_current(&self) -> Result<()> {
        // A database with tables and no recorded version, which the browser
        // build wrote from Dynoxide 0.10 to 0.13, runs every step; a version
        // that isn't one was refused before this. Each step is safe on a
        // database that already has what it adds: a column already there is
        // left alone, an index is created only where it is missing, only a
        // table without an id is given one, and the steps from version 10 on
        // rebuild from the base table.
        let version = self.create_metadata_tables()?.unwrap_or(1);

        // Each step runs in its own write transaction (see `native_step`).
        let steps: [(u32, NativeStep); 8] = [
            (2, Self::migrate_v1_to_v2),
            (3, Self::migrate_v2_to_v3),
            (4, Self::migrate_v3_to_v4),
            (5, Self::migrate_v4_to_v5),
            (6, Self::migrate_v5_to_v6),
            (7, Self::migrate_v6_to_v7),
            (8, Self::migrate_v7_to_v8),
            (9, Self::migrate_v8_to_v9),
        ];
        for (step_version, step) in steps {
            if version < step_version {
                self.native_step(step_version, step)?;
            }
        }
        #[cfg(test)]
        self.reach_open_point(OpenPoint::SharedSteps);
        // The steps from version 10 on are shared with the wasm backend and run
        // each in its own write transaction. The native futures never suspend,
        // so `block_on` returns as soon as they do.
        let mut plan = crate::storage_backend::schema::open_migrations(Some(version));
        plan.read_only = self.conn.is_readonly(rusqlite::MAIN_DB)?;
        let by_request = plan.read_only && self.read_only_by_request();
        pollster::block_on(crate::actions::schema_migrations::run_open_migrations(
            self, plan,
        ))
        .map_err(|err| {
            if by_request {
                refusal_by_request(err)
            } else {
                err
            }
        })
    }

    /// Create the metadata tables if they are missing and, on a new database,
    /// record this build's version, in one write transaction, so another
    /// process opening the same file never finds the tables without the
    /// version. Returns the version recorded once that is done.
    fn create_metadata_tables(&self) -> Result<Option<u32>> {
        #[cfg(test)]
        self.reach_open_point(OpenPoint::MetadataLock);
        let transaction = rusqlite::Transaction::new_unchecked(
            &self.conn,
            rusqlite::TransactionBehavior::Immediate,
        )?;
        // A newer build may have written the file since the open first checked
        // it; now that this open holds the write lock, nothing can change it
        // before this reads, and nothing has been written yet.
        refuse_newer_schema(&self.conn)?;
        let new_database = !table_exists(&self.conn, "_tables")?;
        // The metadata tables, shared with the wasm backend. An existing
        // database gains the stream history in the step to schema version 14,
        // not here, so one below it that is open read-only is never written.
        self.conn.execute_batch(if new_database {
            sql_builders::INIT_SCHEMA
        } else {
            sql_builders::METADATA_SCHEMA
        })?;
        // A database recorded before schema version 13 has no physical name
        // columns until its step adds them, so reads select NULL for them.
        self.reload_metadata_columns()?;
        // A stream record table made before records carried a user identity
        // gains the column.
        self.add_column("ALTER TABLE _stream_records ADD COLUMN user_identity TEXT")?;
        // Likewise the event id; records written before it existed keep the
        // id they always reported.
        let has_event_id: bool =
            self.conn
                .query_row(sql_builders::STREAM_RECORDS_HAVE_EVENT_ID, [], |row| {
                    row.get(0)
                })?;
        if !has_event_id {
            self.conn
                .execute_batch(sql_builders::ADD_STREAM_EVENT_ID_COLUMN)?;
            self.conn
                .execute_batch(sql_builders::BACKFILL_STREAM_EVENT_IDS)?;
        }
        if new_database {
            let (sql, params) = sql_builders::init_schema_version(SCHEMA_VERSION);
            self.conn
                .execute(&sql, rusqlite::params_from_iter(params.iter()))?;
        }
        let recorded = self.recorded_schema_version()?;
        transaction.commit()?;
        Ok(recorded)
    }

    /// Run the native migration step to `version` and record that version, in
    /// one write transaction.
    ///
    /// The recorded version is read again once the transaction holds the
    /// write lock (`BEGIN IMMEDIATE`), as the shared steps from version 10 on
    /// do: a step another process has finished in the meantime is skipped, so
    /// the recorded version never goes down, and a version a newer build
    /// recorded in the meantime is refused. A step that fails part way rolls
    /// back and leaves the old version recorded, so the next open runs it
    /// again from the start.
    fn native_step(&self, version: u32, step: NativeStep) -> Result<()> {
        #[cfg(test)]
        self.reach_open_point(OpenPoint::Step(version));
        let transaction = rusqlite::Transaction::new_unchecked(
            &self.conn,
            rusqlite::TransactionBehavior::Immediate,
        )?;
        let recorded = self.recorded_schema_version()?;
        crate::storage_backend::schema::refuse_newer_mid_migration(recorded)
            .map_err(DynoxideError::InternalServerError)?;
        if recorded.is_some_and(|recorded| recorded >= version) {
            return Ok(());
        }
        step(self)?;
        self.record_schema_version(version)?;
        transaction.commit()?;
        Ok(())
    }

    /// Run an `ALTER TABLE ... ADD COLUMN`, treating a column that is already
    /// there as done: a step re-run after it added the column but before its
    /// version was recorded finds it. Any other failure is returned.
    fn add_column(&self, sql: &str) -> Result<()> {
        #[cfg(test)]
        let sql = self.schema_change_or_fault(sql);
        match self.conn.execute_batch(sql) {
            Err(e) if sql_builders::is_duplicate_column_error(&e.to_string()) => Ok(()),
            result => Ok(result?),
        }
    }

    /// Run a schema change with no failure to tolerate, returning any: one
    /// safe to repeat as written, such as `CREATE INDEX IF NOT EXISTS`, or
    /// one a step runs only where it has checked it is needed.
    fn change_schema(&self, sql: &str) -> Result<()> {
        #[cfg(test)]
        let sql = self.schema_change_or_fault(sql);
        Ok(self.conn.execute_batch(sql)?)
    }

    /// Whether the data table of a listed table is there (see
    /// `StorageBackend::data_table_exists`).
    pub(crate) fn data_table_exists(&self, table: DataTable<'_>) -> Result<bool> {
        table_exists(&self.conn, table.name())
    }

    /// The name of every table SQLite holds (see
    /// `StorageBackend::sqlite_table_names`).
    pub(crate) fn sqlite_table_names(&self) -> Result<Vec<String>> {
        let mut stmt = self.conn.prepare(sql_builders::SQLITE_TABLE_NAMES)?;
        let names = stmt
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(names)
    }

    /// Add the `physical_name` and `index_tables` columns to `_tables`,
    /// leaving one that is already there alone (see
    /// `StorageBackend::add_physical_name_columns`).
    pub(crate) fn add_physical_name_columns(&self) -> Result<()> {
        self.columns_added_in_transaction.set(true);
        self.add_column(sql_builders::ADD_PHYSICAL_NAME_COLUMN)?;
        self.add_column(sql_builders::ADD_INDEX_TABLES_COLUMN)
    }

    /// Record where a table's data and index tables are stored (see
    /// `StorageBackend::set_physical_names`).
    pub(crate) fn set_index_tables(
        &self,
        table_name: &str,
        table_id: Option<&str>,
        index_tables: Option<&str>,
    ) -> Result<bool> {
        let (sql, params) = sql_builders::set_index_tables(table_name, table_id, index_tables);
        let changed = self
            .conn
            .execute(&sql, rusqlite::params_from_iter(params.iter()))?;
        self.metadata_cache.borrow_mut().remove(table_name);
        Ok(changed > 0)
    }

    pub(crate) fn set_physical_names(
        &self,
        table_name: &str,
        physical_name: Option<&str>,
        index_tables: Option<&str>,
    ) -> Result<()> {
        let (sql, params) =
            sql_builders::set_physical_names(table_name, physical_name, index_tables);
        self.conn
            .execute(&sql, rusqlite::params_from_iter(params.iter()))?;
        self.metadata_cache.borrow_mut().remove(table_name);
        Ok(())
    }

    /// Ask again whether `_tables` has the physical name columns, and forget
    /// every cached metadata row (see
    /// `StorageBackend::reload_metadata_columns`).
    pub(crate) fn reload_metadata_columns(&self) -> Result<()> {
        let present: bool =
            self.conn
                .query_row(sql_builders::PHYSICAL_NAME_COLUMNS_EXIST, [], |row| {
                    row.get(0)
                })?;
        self.physical_name_columns.set(present);
        self.forget_metadata();
        Ok(())
    }

    /// Whether an index table has a column (see
    /// `StorageBackend::table_has_column`).
    pub(crate) fn table_has_column(&self, index: &IndexTable<'_>, column: &str) -> Result<bool> {
        Ok(self.conn.query_row(
            sql_builders::TABLE_HAS_COLUMN,
            [index.name(), column],
            |row| row.get(0),
        )?)
    }

    /// Set an earlier build's index table aside and make it again, empty, as
    /// this build makes one, with the table its digests are kept in (see
    /// `StorageBackend::begin_index_rekey`).
    pub(crate) fn begin_index_rekey(
        &self,
        index: &IndexTable<'_>,
        kind: crate::storage_backend::IndexKind,
    ) -> Result<()> {
        for sql in sql_builders::set_index_table_aside(index) {
            self.change_schema(&sql)?;
        }
        let [table, _] = sql_builders::index_table_ddl(index, kind);
        self.change_schema(&table)?;
        for sql in sql_builders::MAKE_TIE_DIGESTS {
            self.conn.execute_batch(sql)?;
        }
        Ok(())
    }

    /// Copy the rows of the index table `begin_index_rekey` set aside, make
    /// the new table's base-key index and drop the old table (see
    /// `StorageBackend::finish_index_rekey`).
    pub(crate) fn finish_index_rekey(
        &self,
        index: &IndexTable<'_>,
        kind: crate::storage_backend::IndexKind,
    ) -> Result<()> {
        #[cfg(test)]
        self.check_index_copy_fault()?;
        self.conn.execute(
            &sql_builders::copy_index_rows_with_tie_hash(index, kind),
            [],
        )?;
        let [_, base_key_index] = sql_builders::index_table_ddl(index, kind);
        self.change_schema(&base_key_index)?;
        self.conn.execute_batch(sql_builders::DROP_TIE_DIGESTS)?;
        self.change_schema(&sql_builders::drop_index_table_set_aside(index))
    }

    /// The page cache size (see `StorageBackend::page_cache_size`).
    pub(crate) fn page_cache_size(&self) -> Result<i64> {
        Ok(self
            .conn
            .query_row(sql_builders::CACHE_SIZE, [], |row| row.get(0))?)
    }

    /// Set the page cache size (see `StorageBackend::set_page_cache_size`).
    pub(crate) fn set_page_cache_size(&self, size: i64) -> Result<()> {
        Ok(self
            .conn
            .execute_batch(&sql_builders::set_cache_size(size))?)
    }

    /// Write the write-ahead log into the database file and cut it back to
    /// nothing (see `StorageBackend::truncate_log`). The pragma answers with
    /// a row on any database, one in another journal mode included.
    ///
    /// The cut back waits for every reader of the log to finish, so it runs
    /// with no busy timeout: with another connection reading, it writes what
    /// it can and leaves the log as it is, rather than holding the open up
    /// for the connection's busy timeout. That timeout is put back however
    /// the pragma ends.
    pub(crate) fn truncate_log(&self) -> Result<()> {
        let timeout_ms: u32 = self
            .conn
            .query_row("PRAGMA busy_timeout", [], |r| r.get(0))?;
        self.conn.busy_timeout(std::time::Duration::ZERO)?;
        let truncated = self
            .conn
            .query_row(sql_builders::TRUNCATE_LOG, [], |_| Ok(()));
        let restored = self
            .conn
            .busy_timeout(std::time::Duration::from_millis(timeout_ms.into()));
        truncated?;
        restored?;
        Ok(())
    }

    /// The tables `_tables` lists whose data table is there. A table whose
    /// data table is missing is one an interrupted CreateTable or DeleteTable
    /// left behind, which neither runs in a transaction; the steps leave it
    /// alone rather than fail every open of the file.
    ///
    /// Only the steps before schema version 13 call this, so every table is
    /// stored under its own name.
    fn tables_with_data(&self) -> Result<Vec<String>> {
        let mut stmt = self.conn.prepare("SELECT table_name FROM _tables")?;
        let names = stmt
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let mut present = Vec::with_capacity(names.len());
        for name in names {
            // A row named like one of Dynoxide's own tables, or a name SQLite
            // keeps for itself, was left by a CreateTable before 1.8.1 that
            // failed part way, and the SQLite table of its name isn't its
            // own. Step 13 gives it tables of its own.
            if sql_builders::is_reserved_table_name(&name) {
                continue;
            }
            if table_exists(&self.conn, &name)? {
                present.push(name);
            }
        }
        Ok(present)
    }

    /// Migrate from schema v1 to v2: add `cached_at REAL` column to all data tables.
    fn migrate_v1_to_v2(&self) -> Result<()> {
        for table_name in self.tables_with_data()? {
            let escaped = DataTable::pre_19(&table_name).escaped();
            self.add_column(&format!(
                "ALTER TABLE \"{escaped}\" ADD COLUMN cached_at REAL"
            ))?;
        }
        Ok(())
    }

    /// Migrate from schema v2 to v3: add `tags TEXT` column to `_tables`.
    fn migrate_v2_to_v3(&self) -> Result<()> {
        self.add_column("ALTER TABLE _tables ADD COLUMN tags TEXT")
    }

    /// Migrate from schema v3 to v4: add SSE, table class, and deletion protection columns.
    fn migrate_v3_to_v4(&self) -> Result<()> {
        self.add_column("ALTER TABLE _tables ADD COLUMN sse_specification TEXT")?;
        self.add_column("ALTER TABLE _tables ADD COLUMN table_class TEXT")?;
        self.add_column(
            "ALTER TABLE _tables ADD COLUMN deletion_protection_enabled INTEGER DEFAULT 0",
        )
    }

    /// Migrate from schema v4 to v5: add secondary indexes on GSI and LSI
    /// base-key columns. An index table that is missing, as an interrupted
    /// CreateTable or DeleteTable can leave, is left alone.
    fn migrate_v4_to_v5(&self) -> Result<()> {
        let mut stmt = self
            .conn
            .prepare("SELECT table_name, gsi_definitions, lsi_definitions FROM _tables")?;
        let tables: Vec<(String, Option<String>, Option<String>)> = stmt
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
            .collect::<std::result::Result<Vec<_>, _>>()?;

        for (table_name, gsi_json, lsi_json) in &tables {
            // Not this row's tables: see `tables_with_data`.
            if sql_builders::is_reserved_table_name(table_name) {
                continue;
            }
            for (definitions, kind, columns) in [
                (gsi_json, IndexKind::Gsi, "table_pk, table_sk"),
                (lsi_json, IndexKind::Lsi, "base_pk, base_sk"),
            ] {
                let Some(json) = definitions else { continue };
                let Ok(indexes) = serde_json::from_str::<Vec<serde_json::Value>>(json) else {
                    continue;
                };
                for index in &indexes {
                    let Some(idx) = index.get("IndexName").and_then(|v| v.as_str()) else {
                        continue;
                    };
                    // A file below schema version 5 stores every index under
                    // the name builds before 1.9.0 gave it.
                    let index_table = IndexTable::pre_19(table_name, kind, idx);
                    if !table_exists(&self.conn, index_table.name())? {
                        continue;
                    }
                    let escaped_table = index_table.escaped();
                    let idx_name = format!("{escaped_table}::base_key");
                    self.change_schema(&format!(
                        "CREATE INDEX IF NOT EXISTS \"{idx_name}\" ON \"{escaped_table}\" ({columns})"
                    ))?;
                }
            }
        }
        Ok(())
    }

    /// Migrate from schema v5 to v6: add `hash_prefix TEXT` column to all data tables.
    fn migrate_v5_to_v6(&self) -> Result<()> {
        for table_name in self.tables_with_data()? {
            let escaped = DataTable::pre_19(&table_name).escaped();
            self.add_column(&format!(
                "ALTER TABLE \"{escaped}\" ADD COLUMN hash_prefix TEXT NOT NULL DEFAULT ''"
            ))?;
        }
        Ok(())
    }

    /// Migrate from schema v6 to v7: add `on_demand_throughput TEXT` column to `_tables`.
    fn migrate_v6_to_v7(&self) -> Result<()> {
        self.add_column("ALTER TABLE _tables ADD COLUMN on_demand_throughput TEXT")
    }

    /// Migrate from schema v7 to v8: add a `table_id TEXT` column to `_tables`
    /// and backfill existing tables with a one-time random UUID.
    ///
    /// TableId must stay stable between reads of the same table (#55). New
    /// tables get their id at insert time; tables created before this column
    /// existed are assigned a persisted id here, once.
    fn migrate_v7_to_v8(&self) -> Result<()> {
        self.add_column("ALTER TABLE _tables ADD COLUMN table_id TEXT")?;

        let names: Vec<String> = {
            let mut stmt = self
                .conn
                .prepare("SELECT table_name FROM _tables WHERE table_id IS NULL")?;
            let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
            rows.collect::<rusqlite::Result<Vec<String>>>()?
        };
        for name in names {
            let id = uuid::Uuid::new_v4().to_string();
            self.conn.execute(
                "UPDATE _tables SET table_id = ?1 WHERE table_name = ?2",
                params![id, name],
            )?;
        }
        Ok(())
    }

    /// Migrate from schema v8 to v9: add a `vector_index_definitions TEXT`
    /// column to `_tables`.
    fn migrate_v8_to_v9(&self) -> Result<()> {
        self.add_column(sql_builders::ADD_VECTOR_INDEX_DEFINITIONS_COLUMN)
    }

    /// Get a reference to the underlying connection (for transactions, etc.).
    pub fn conn(&self) -> &Connection {
        &self.conn
    }

    /// Get a mutable reference to the underlying connection.
    pub fn conn_mut(&mut self) -> &mut Connection {
        &mut self.conn
    }

    // -----------------------------------------------------------------------
    // Table metadata
    // -----------------------------------------------------------------------

    /// Insert a row into the `_tables` metadata table.
    pub fn insert_table_metadata(&self, m: &CreateTableMetadata) -> Result<()> {
        let table_name = m.table_name;
        let (sql, params) = sql_builders::insert_table_metadata(m);
        self.conn
            .execute(&sql, rusqlite::params_from_iter(params.iter()))?;
        self.metadata_cache.borrow_mut().remove(table_name);
        Ok(())
    }

    /// Get metadata for a table. Returns None if the table doesn't exist.
    ///
    /// Results are cached in memory. This connection drops a row from the
    /// cache when it changes it, through `insert_table_metadata`,
    /// `delete_table_metadata`, `enable_stream`, `update_ttl_config` and the
    /// rest. Another connection's change is seen through the data version: a
    /// cached row is answered only while no other connection has committed to
    /// the file since the cache was filled, and otherwise the whole cache is
    /// dropped and the row read again.
    pub fn get_table_metadata(&self, table_name: &str) -> Result<Option<TableMetadata>> {
        // The first row into an empty cache notes the data version first, so
        // a commit by another connection after it is seen as a change.
        let version = match self.metadata_version.get() {
            Some(seen) => {
                let version = self.data_version()?;
                if version == seen {
                    if let Some(cached) = self.metadata_cache.borrow().get(table_name) {
                        return Ok(Some(cached.clone()));
                    }
                } else {
                    self.forget_metadata();
                }
                version
            }
            None => self.data_version()?,
        };
        let found = self.read_metadata(|columns| {
            let (sql, params) = sql_builders::get_table_metadata(table_name, columns);
            let mut stmt = self.conn.prepare(&sql)?;
            match stmt.query_row(rusqlite::params_from_iter(params.iter()), row_to_metadata) {
                Ok(meta) => Ok(Some(meta)),
                Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
                Err(e) => Err(DynoxideError::from(e)),
            }
        })?;
        if let Some(meta) = &found {
            self.metadata_cache
                .borrow_mut()
                .insert(table_name.to_string(), meta.clone());
            self.metadata_version.set(Some(version));
        }
        Ok(found)
    }

    /// `PRAGMA data_version`: a number that changes when another connection,
    /// in this process or another, commits to the file, and not when this one
    /// does.
    ///
    /// A database no other connection can reach is not asked: its version
    /// stays at 0.
    fn data_version(&self) -> Result<i64> {
        if self.no_other_connection {
            return Ok(0);
        }
        Ok(self
            .conn
            .prepare_cached(sql_builders::DATA_VERSION)?
            .query_row([], |row| row.get(0))?)
    }

    /// Run `read`, a read of `_tables` rows, told whether to select the
    /// physical name columns.
    ///
    /// A handle opened read-only on a file below schema version 13 selects
    /// NULL in their place. Another process can bring the file up to date
    /// while the handle is open, and the rows it then records name tables a
    /// NULL would read wrongly: a `users` created beside `Users` would be read
    /// from `Users`. So such a handle asks again after each read whether the
    /// columns are there, and when they now are, reads again with them.
    fn read_metadata<T>(&self, read: impl Fn(bool) -> Result<T>) -> Result<T> {
        let columns = self.physical_name_columns.get();
        let found = read(columns)?;
        if columns || !self.physical_name_columns_appeared()? {
            return Ok(found);
        }
        read(true)
    }

    /// Whether the physical name columns, absent when this handle last
    /// looked, are there now. When they are, the handle selects them from now
    /// on and forgets every cached row.
    fn physical_name_columns_appeared(&self) -> Result<bool> {
        let present: bool =
            self.conn
                .query_row(sql_builders::PHYSICAL_NAME_COLUMNS_EXIST, [], |row| {
                    row.get(0)
                })?;
        if present {
            self.reload_metadata_columns()?;
        }
        Ok(present)
    }

    /// [`Self::get_table_metadata`], with a table that isn't there as
    /// `ResourceNotFoundException`.
    pub(crate) fn require_table_metadata(&self, table_name: &str) -> Result<TableMetadata> {
        self.get_table_metadata(table_name)?.ok_or_else(|| {
            DynoxideError::ResourceNotFoundException(format!(
                "Requested resource not found: Table: {table_name} not found"
            ))
        })
    }

    /// Delete metadata for a table.
    pub fn delete_table_metadata(&self, table_name: &str) -> Result<bool> {
        let (sql, params) = sql_builders::delete_table_metadata(table_name);
        let affected = self
            .conn
            .execute(&sql, rusqlite::params_from_iter(params.iter()))?;
        self.metadata_cache.borrow_mut().remove(table_name);
        Ok(affected > 0)
    }

    /// Update attribute definitions and GSI definitions for a table.
    pub fn update_table_metadata(
        &self,
        table_name: &str,
        attribute_definitions: &str,
        gsi_definitions: Option<&str>,
    ) -> Result<()> {
        let (sql, params) =
            sql_builders::update_table_metadata(table_name, attribute_definitions, gsi_definitions);
        self.conn
            .execute(&sql, rusqlite::params_from_iter(params.iter()))?;
        self.metadata_cache.borrow_mut().remove(table_name);
        Ok(())
    }

    /// Update vector index definitions for a table; `None` clears the column.
    pub fn update_vector_index_definitions(
        &self,
        table_name: &str,
        vector_index_definitions: Option<&str>,
    ) -> Result<()> {
        let (sql, params) =
            sql_builders::update_vector_index_definitions(table_name, vector_index_definitions);
        self.conn
            .execute(&sql, rusqlite::params_from_iter(params.iter()))?;
        self.metadata_cache.borrow_mut().remove(table_name);
        Ok(())
    }

    /// Update provisioned throughput for a table.
    pub fn update_provisioned_throughput(
        &self,
        table_name: &str,
        provisioned_throughput: &str,
    ) -> Result<()> {
        let (sql, params) =
            sql_builders::update_provisioned_throughput(table_name, provisioned_throughput);
        self.conn
            .execute(&sql, rusqlite::params_from_iter(params.iter()))?;
        self.metadata_cache.borrow_mut().remove(table_name);
        Ok(())
    }

    /// Clear provisioned throughput for a table (sets to SQL NULL).
    pub fn clear_provisioned_throughput(&self, table_name: &str) -> Result<()> {
        let (sql, params) = sql_builders::clear_provisioned_throughput(table_name);
        self.conn
            .execute(&sql, rusqlite::params_from_iter(params.iter()))?;
        self.metadata_cache.borrow_mut().remove(table_name);
        Ok(())
    }

    /// Clear on-demand throughput ceilings for a table (sets to SQL NULL).
    pub fn clear_on_demand_throughput(&self, table_name: &str) -> Result<()> {
        let (sql, params) = sql_builders::clear_on_demand_throughput(table_name);
        self.conn
            .execute(&sql, rusqlite::params_from_iter(params.iter()))?;
        self.metadata_cache.borrow_mut().remove(table_name);
        Ok(())
    }

    /// Update billing mode for a table.
    pub fn update_billing_mode(&self, table_name: &str, billing_mode: &str) -> Result<()> {
        let (sql, params) = sql_builders::update_billing_mode(table_name, billing_mode);
        self.conn
            .execute(&sql, rusqlite::params_from_iter(params.iter()))?;
        self.metadata_cache.borrow_mut().remove(table_name);
        Ok(())
    }

    /// Update the table class for a table.
    pub fn update_table_class(&self, table_name: &str, table_class: &str) -> Result<()> {
        let (sql, params) = sql_builders::update_table_class(table_name, table_class);
        self.conn
            .execute(&sql, rusqlite::params_from_iter(params.iter()))?;
        self.metadata_cache.borrow_mut().remove(table_name);
        Ok(())
    }

    /// The record stored under `key` in `_config`, as JSON. `None` when there
    /// is none, and when what is stored can't be read as text: the query
    /// passes over a value of another type, and text that isn't UTF-8 is
    /// passed over here. Keys come from [`sql_builders::record_key`].
    pub fn get_record(&self, key: &str) -> Result<Option<String>> {
        use rusqlite::OptionalExtension;
        let (sql, params) = sql_builders::get_record(key);
        Ok(self
            .conn
            .query_row(&sql, rusqlite::params_from_iter(params.iter()), |row| {
                Ok(row.get_ref(0)?.as_str().ok().map(str::to_owned))
            })
            .optional()?
            .flatten())
    }

    /// Store a record under `key`, or remove it with `None`.
    pub fn set_record(&self, key: &str, value: Option<&str>) -> Result<()> {
        let (sql, params) = match value {
            Some(value) => sql_builders::set_record(key, value),
            None => sql_builders::delete_records(&[key.to_string()]),
        };
        self.conn
            .execute(&sql, rusqlite::params_from_iter(params.iter()))?;
        Ok(())
    }

    /// Remove the records under each of `keys` in one statement.
    pub fn delete_records(&self, keys: &[String]) -> Result<()> {
        if keys.is_empty() {
            return Ok(());
        }
        let (sql, params) = sql_builders::delete_records(keys);
        self.conn
            .execute(&sql, rusqlite::params_from_iter(params.iter()))?;
        Ok(())
    }

    /// Every record of `kind`, as `(key, JSON)` in key order. A value that
    /// isn't UTF-8 text is passed over.
    pub fn list_records(&self, kind: &str) -> Result<Vec<(String, String)>> {
        let (sql, params) = sql_builders::list_records(kind);
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(params.iter()), |row| {
            Ok((
                row.get_ref(0)?.as_str().ok().map(str::to_owned),
                row.get_ref(1)?.as_str().ok().map(str::to_owned),
            ))
        })?;
        let mut records = Vec::new();
        for row in rows {
            if let (Some(key), Some(value)) = row? {
                records.push((key, value));
            }
        }
        Ok(records)
    }

    /// Update the on-demand throughput (stored as JSON) for a table.
    pub fn update_on_demand_throughput(
        &self,
        table_name: &str,
        on_demand_throughput: &str,
    ) -> Result<()> {
        let (sql, params) =
            sql_builders::update_on_demand_throughput(table_name, on_demand_throughput);
        self.conn
            .execute(&sql, rusqlite::params_from_iter(params.iter()))?;
        self.metadata_cache.borrow_mut().remove(table_name);
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Tag operations
    // -----------------------------------------------------------------------

    /// Get tags for a table.
    pub fn get_tags(&self, table_name: &str) -> Result<Vec<crate::types::Tag>> {
        let (sql, params) = sql_builders::table_tags(table_name);
        let tags_json: Option<String> =
            self.conn
                .query_row(&sql, rusqlite::params_from_iter(params.iter()), |row| {
                    row.get(0)
                })?;

        match tags_json {
            Some(json) => serde_json::from_str(&json)
                .map_err(|e| DynoxideError::InternalServerError(format!("Bad tags JSON: {e}"))),
            None => Ok(Vec::new()),
        }
    }

    /// Set (merge) tags on a table. New keys overwrite existing keys.
    pub fn set_tags(&self, table_name: &str, new_tags: &[crate::types::Tag]) -> Result<()> {
        let merged = merge_tags(self.get_tags(table_name)?, new_tags)?;

        let json = serde_json::to_string(&merged)
            .map_err(|e| DynoxideError::InternalServerError(e.to_string()))?;

        let (sql, params) = sql_builders::set_table_tags(table_name, Some(&json));
        self.conn
            .execute(&sql, rusqlite::params_from_iter(params.iter()))?;
        Ok(())
    }

    /// Update the deletion protection setting for a table.
    pub fn update_deletion_protection(&self, table_name: &str, enabled: bool) -> Result<()> {
        let (sql, params) = sql_builders::update_deletion_protection(table_name, enabled);
        self.conn
            .execute(&sql, rusqlite::params_from_iter(params.iter()))?;
        self.metadata_cache.borrow_mut().remove(table_name);
        Ok(())
    }

    /// Remove tags by key from a table.
    pub fn remove_tags(&self, table_name: &str, keys: &[String]) -> Result<()> {
        let mut tags = self.get_tags(table_name)?;
        tags.retain(|t| !keys.contains(&t.key));

        let json = if tags.is_empty() {
            None
        } else {
            Some(
                serde_json::to_string(&tags)
                    .map_err(|e| DynoxideError::InternalServerError(e.to_string()))?,
            )
        };

        let (sql, params) = sql_builders::set_table_tags(table_name, json.as_deref());
        self.conn
            .execute(&sql, rusqlite::params_from_iter(params.iter()))?;
        Ok(())
    }

    /// List all table names.
    pub fn list_table_names(&self) -> Result<Vec<String>> {
        let (sql, params) = sql_builders::list_table_names();
        let mut stmt = self.conn.prepare(&sql)?;
        let names = stmt
            .query_map(rusqlite::params_from_iter(params.iter()), |row| row.get(0))?
            .collect::<std::result::Result<Vec<String>, _>>()?;
        Ok(names)
    }

    /// Check if a table exists in metadata.
    pub fn table_exists(&self, table_name: &str) -> Result<bool> {
        let (sql, params) = sql_builders::table_exists(table_name);
        let count: i32 =
            self.conn
                .query_row(&sql, rusqlite::params_from_iter(params.iter()), |row| {
                    row.get(0)
                })?;
        Ok(count > 0)
    }

    /// Invalidate the cached metadata for a specific table.
    pub(crate) fn invalidate_metadata_cache(&self, table_name: &str) {
        self.metadata_cache.borrow_mut().remove(table_name);
    }

    // -----------------------------------------------------------------------
    // Dynamic data tables
    // -----------------------------------------------------------------------

    /// Create a data table for a DynamoDB table.
    pub fn create_data_table(&self, table: DataTable<'_>) -> Result<()> {
        let (sql, _) = sql_builders::create_data_table(table);
        self.conn.execute_batch(&sql)?;
        Ok(())
    }

    /// Make the index a Scan reads a data table by, where it is missing (see
    /// `StorageBackend::create_scan_order_index`).
    pub(crate) fn create_scan_order_index(&self, table: DataTable<'_>) -> Result<()> {
        let [_, scan_order] = sql_builders::data_table_ddl(table);
        self.change_schema(&scan_order)
    }

    /// Drop a data table.
    /// Copy every item of `from` into the new backup table `backup`, and
    /// return how many items it holds and their total size.
    pub fn copy_into_backup(
        &self,
        backup: &crate::storage_backend::BackupTable,
        from: DataTable<'_>,
    ) -> Result<(i64, i64)> {
        let (sql, params) = sql_builders::copy_into_backup(backup, from);
        self.conn
            .execute(&sql, rusqlite::params_from_iter(params.iter()))?;
        let (sql, params) = sql_builders::backup_count_and_size(backup);
        Ok(self
            .conn
            .query_row(&sql, rusqlite::params_from_iter(params.iter()), |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?)
    }

    /// Up to `limit` of a backup's items after row `after`, in row order.
    pub fn backup_items_page(
        &self,
        backup: &crate::storage_backend::BackupTable,
        after: i64,
        limit: usize,
    ) -> Result<Vec<crate::storage_backend::BackupItemRow>> {
        let (sql, params) = sql_builders::backup_items_page(backup, after, limit);
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(params.iter()), |row| {
            Ok(crate::storage_backend::BackupItemRow {
                rowid: row.get(0)?,
                pk: row.get(1)?,
                sk: row.get(2)?,
                item_json: row.get(3)?,
                item_size: row.get(4)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// Drop a backup's table.
    pub fn drop_backup_table(&self, backup: &crate::storage_backend::BackupTable) -> Result<()> {
        let (sql, params) = sql_builders::drop_backup_table(backup);
        self.conn
            .execute(&sql, rusqlite::params_from_iter(params.iter()))?;
        Ok(())
    }

    /// Up to `limit` of a data table's items after row `after`, in row order.
    pub fn data_items_page(
        &self,
        table: DataTable<'_>,
        after: i64,
        limit: usize,
    ) -> Result<Vec<crate::storage_backend::BackupItemRow>> {
        let (sql, params) = sql_builders::data_items_page(table, after, limit);
        let mut stmt = self.conn.prepare_cached(&sql)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(params.iter()), |row| {
            Ok(crate::storage_backend::BackupItemRow {
                rowid: row.get(0)?,
                pk: row.get(1)?,
                sk: row.get(2)?,
                item_json: row.get(3)?,
                item_size: row.get(4)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// Create `table`'s journal triggers (see
    /// `StorageBackend::create_journal_triggers`).
    pub fn create_journal_triggers(&self, table: DataTable<'_>, table_id: &str) -> Result<()> {
        let (sql, _) = sql_builders::create_journal_triggers(table, table_id);
        Ok(self.conn.execute_batch(&sql)?)
    }

    /// Remove `table_id`'s journal rows, and `table`'s triggers (see
    /// `StorageBackend::stop_journal`).
    pub fn stop_journal(&self, table: Option<DataTable<'_>>, table_id: &str) -> Result<()> {
        let (sql, _) = sql_builders::stop_journal(table, table_id);
        Ok(self.conn.execute_batch(&sql)?)
    }

    /// Drop every journal trigger the database holds (see
    /// `StorageBackend::drop_every_journal_trigger`).
    pub fn drop_every_journal_trigger(&self) -> Result<usize> {
        let names = {
            let mut stmt = self.conn.prepare(sql_builders::JOURNAL_TRIGGER_NAMES)?;
            stmt.query_map([], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<String>>>()?
        };
        for name in &names {
            let (sql, _) = sql_builders::drop_trigger(name);
            self.conn.execute_batch(&sql)?;
        }
        Ok(names.len())
    }

    /// How many of its two journal triggers `table` has.
    pub fn journal_triggers_on(&self, table: DataTable<'_>) -> Result<u32> {
        let (sql, params) = sql_builders::journal_triggers_on(table);
        Ok(self
            .conn
            .query_row(&sql, rusqlite::params_from_iter(params.iter()), |row| {
                row.get(0)
            })?)
    }

    /// The journal's cut for `table_id` at `at_ms` (see
    /// `StorageBackend::journal_cut`).
    pub fn journal_cut(&self, table_id: &str, at_ms: i64) -> Result<i64> {
        let (sql, params) = sql_builders::journal_cut(table_id, at_ms);
        Ok(self
            .conn
            .query_row(&sql, rusqlite::params_from_iter(params.iter()), |row| {
                row.get(0)
            })?)
    }

    /// Remove `table_id`'s journal rows up to `cut` (see
    /// `StorageBackend::trim_journal`).
    pub fn trim_journal(&self, table_id: &str, cut: i64) -> Result<Option<i64>> {
        let (sql, params) = sql_builders::journal_latest_up_to(table_id, cut);
        let latest: Option<i64> =
            self.conn
                .query_row(&sql, rusqlite::params_from_iter(params.iter()), |row| {
                    row.get(0)
                })?;
        let (sql, params) = sql_builders::trim_journal(table_id, cut);
        self.conn
            .execute(&sql, rusqlite::params_from_iter(params.iter()))?;
        Ok(latest)
    }

    /// `table_id`'s journal rows after sequence number `after` (see
    /// `StorageBackend::journal_rows_page`).
    pub fn journal_rows_page(
        &self,
        table_id: &str,
        after: i64,
        limit: usize,
    ) -> Result<Vec<crate::storage_backend::JournalChange>> {
        let (sql, params) = sql_builders::journal_rows_page(table_id, after, limit);
        let mut stmt = self.conn.prepare_cached(&sql)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(params.iter()), |row| {
            Ok(crate::storage_backend::JournalChange {
                seq: row.get(0)?,
                pk: row.get(1)?,
                sk: row.get(2)?,
                previous: row.get(3)?,
                previous_size: row.get::<_, Option<i64>>(4)?.unwrap_or(0),
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub fn drop_data_table(&self, table: DataTable<'_>) -> Result<()> {
        let (sql, params) = sql_builders::drop_data_table(table);
        self.conn
            .execute(&sql, rusqlite::params_from_iter(params.iter()))?;
        Ok(())
    }

    /// Create a GSI table.
    pub fn create_gsi_table(&self, index: &IndexTable<'_>) -> Result<()> {
        let (sql, _) = sql_builders::create_gsi_table(index);
        self.conn.execute_batch(&sql)?;
        Ok(())
    }

    /// Drop a GSI table.
    pub fn drop_gsi_table(&self, index: &IndexTable<'_>) -> Result<()> {
        let (sql, params) = sql_builders::drop_gsi_table(index);
        self.conn
            .execute(&sql, rusqlite::params_from_iter(params.iter()))?;
        Ok(())
    }

    // -----------------------------------------------------------------------
    // GSI item operations
    // -----------------------------------------------------------------------

    /// Insert an item into a GSI table. `tie_hash` is the digest that orders
    /// the row among rows sharing its index key, from `IndexDef::tie_hash`,
    /// and `partition_hash` the digest of its index partition key, which a
    /// Scan of the index orders and places it by, from
    /// `IndexDef::partition_hash`.
    #[allow(clippy::too_many_arguments)]
    pub fn insert_gsi_item(
        &self,
        index: &IndexTable<'_>,
        gsi_pk: &str,
        gsi_sk: &str,
        tie_hash: &str,
        table_pk: &str,
        table_sk: &str,
        item_json: &str,
        partition_hash: &str,
    ) -> Result<()> {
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
        self.conn
            .prepare_cached(&sql)?
            .execute(rusqlite::params_from_iter(params.iter()))?;
        Ok(())
    }

    /// Bulk-insert many rows into one GSI table using a single cached
    /// prepared statement. Equivalent to calling [`Self::insert_gsi_item`]
    /// once per row, but reuses the statement across the batch.
    pub fn insert_gsi_items(
        &self,
        index: &IndexTable<'_>,
        rows: &[crate::storage_backend::GsiItemRow],
    ) -> Result<()> {
        let sql = sql_builders::gsi_insert_sql(index);
        let mut stmt = self.conn.prepare_cached(&sql)?;
        for row in rows {
            let params = sql_builders::gsi_insert_params(
                &row.gsi_pk,
                &row.gsi_sk,
                &row.tie_hash,
                &row.table_pk,
                &row.table_sk,
                &row.item_json,
                &row.partition_hash,
            );
            stmt.execute(rusqlite::params_from_iter(params.iter()))?;
        }
        Ok(())
    }

    /// Delete an item from a GSI table by base table primary key.
    pub fn delete_gsi_item(
        &self,
        index: &IndexTable<'_>,
        table_pk: &str,
        table_sk: &str,
    ) -> Result<()> {
        let (sql, params) = sql_builders::delete_gsi_item(index, table_pk, table_sk);
        self.conn
            .prepare_cached(&sql)?
            .execute(rusqlite::params_from_iter(params.iter()))?;
        Ok(())
    }

    /// Query items from a GSI table.
    pub fn query_gsi_items(
        &self,
        index: &IndexTable<'_>,
        gsi_pk: &str,
        params: &QueryParams,
    ) -> Result<Vec<(String, String, String)>> {
        sql_builders::check_index_cursor(
            params.exclusive_start_tie_hash,
            params.exclusive_start_base_pk,
            params.exclusive_start_base_sk,
        )
        .map_err(DynoxideError::InternalServerError)?;
        let (sql, params_vec) = sql_builders::query_gsi_items(index, gsi_pk, params);
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt
            .query_map(rusqlite::params_from_iter(params_vec.iter()), |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;

        Ok(rows)
    }

    /// Scan all items from a GSI table, in index key order, or in the order
    /// a DynamoDB Scan reads when parallel (see [`ScanOrder`]).
    pub fn scan_gsi_items(
        &self,
        index: &IndexTable<'_>,
        params: &ScanParams,
    ) -> Result<Vec<(String, String, String)>> {
        self.scan_gsi_items_in(index, params, ScanOrder::Key)
            .map(without_digests)
    }

    /// Scan a GSI table in `order`, each row with the digest of its partition
    /// key (see `StorageBackend::scan_gsi_items_by_digest`).
    pub(crate) fn scan_gsi_items_in(
        &self,
        index: &IndexTable<'_>,
        params: &ScanParams,
        order: ScanOrder,
    ) -> Result<Vec<ScannedRow>> {
        sql_builders::check_scan_cursor(params, order, true)
            .map_err(DynoxideError::InternalServerError)?;
        self.scanned_rows(sql_builders::scan_gsi_items_in(index, params, order))
    }

    /// The rows of a scan statement, each `(key, sort key, item_json,
    /// digest)`.
    fn scanned_rows(&self, (sql, params): (String, Vec<SqlParam<'_>>)) -> Result<Vec<ScannedRow>> {
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt
            .query_map(rusqlite::params_from_iter(params.iter()), |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    // -----------------------------------------------------------------------
    // LSI table operations
    // -----------------------------------------------------------------------

    /// Create an LSI table for a given base table and index name.
    pub fn create_lsi_table(&self, index: &IndexTable<'_>) -> Result<()> {
        let (sql, _) = sql_builders::create_lsi_table(index);
        self.conn.execute_batch(&sql)?;
        Ok(())
    }

    /// Create a vector index shadow table.
    pub fn create_vector_table(&self, index: &IndexTable<'_>) -> Result<()> {
        let (sql, _) = sql_builders::create_vector_table(index);
        self.conn.execute_batch(&sql)?;
        Ok(())
    }

    /// Bulk-insert many rows into one vector shadow table using a single
    /// cached prepared statement, mirroring [`Self::insert_gsi_items`].
    pub fn insert_vector_items(
        &self,
        index: &IndexTable<'_>,
        rows: &[crate::storage_backend::VectorItemRow],
    ) -> Result<()> {
        let sql = sql_builders::vector_insert_sql(index);
        let mut stmt = self.conn.prepare_cached(&sql)?;
        for row in rows {
            let params = sql_builders::vector_insert_params(
                &row.table_pk,
                &row.table_sk,
                &row.hash_value,
                &row.vector_json,
                &row.filter_json,
                &row.item_json,
                row.entry_bytes,
            );
            stmt.execute(rusqlite::params_from_iter(params.iter()))?;
        }
        Ok(())
    }

    /// Delete a vector shadow-table row by base table primary key, mirroring
    /// [`Self::delete_gsi_item`].
    pub fn delete_vector_item(
        &self,
        index: &IndexTable<'_>,
        table_pk: &str,
        table_sk: &str,
    ) -> Result<()> {
        let (sql, params) = sql_builders::delete_vector_item(index, table_pk, table_sk);
        self.conn
            .prepare_cached(&sql)?
            .execute(rusqlite::params_from_iter(params.iter()))?;
        Ok(())
    }

    /// Load vector shadow-table candidate rows for a search, optionally
    /// scoped to one SearchSchema HASH value. Ordered by base-table primary
    /// key (see the builder) so equal scores tie-break deterministically.
    pub fn query_vector_candidates(
        &self,
        index: &IndexTable<'_>,
        hash_value: Option<&str>,
    ) -> Result<Vec<crate::storage_backend::VectorCandidateRow>> {
        let (sql, params) = sql_builders::query_vector_candidates(index, hash_value);
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt
            .query_map(rusqlite::params_from_iter(params.iter()), |row| {
                Ok(crate::storage_backend::VectorCandidateRow {
                    table_pk: row.get(0)?,
                    table_sk: row.get(1)?,
                    vector_json: row.get(2)?,
                    filter_json: row.get(3)?,
                    entry_bytes: row.get(4)?,
                })
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// Load the projected entries for the keys a search returns.
    pub fn vector_items_for_keys(
        &self,
        index: &IndexTable<'_>,
        keys: &[(String, String)],
    ) -> Result<Vec<(String, String, String)>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let (sql, params) = sql_builders::vector_items_for_keys(index, keys);
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt
            .query_map(rusqlite::params_from_iter(params.iter()), |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// Drop a vector index shadow table.
    pub fn drop_vector_table(&self, index: &IndexTable<'_>) -> Result<()> {
        let (sql, params) = sql_builders::drop_vector_table(index);
        self.conn
            .execute(&sql, rusqlite::params_from_iter(params.iter()))?;
        Ok(())
    }

    /// Drop an LSI table.
    pub fn drop_lsi_table(&self, index: &IndexTable<'_>) -> Result<()> {
        let (sql, params) = sql_builders::drop_lsi_table(index);
        self.conn
            .execute(&sql, rusqlite::params_from_iter(params.iter()))?;
        Ok(())
    }

    // -----------------------------------------------------------------------
    // LSI item operations
    // -----------------------------------------------------------------------

    /// Insert an item into an LSI table. `tie_hash` and `partition_hash` are
    /// as on [`Self::insert_gsi_item`]; an LSI's partition key is the table's.
    #[allow(clippy::too_many_arguments)]
    pub fn insert_lsi_item(
        &self,
        index: &IndexTable<'_>,
        pk: &str,
        sk: &str,
        tie_hash: &str,
        base_pk: &str,
        base_sk: &str,
        item_json: &str,
        partition_hash: &str,
    ) -> Result<()> {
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
        self.conn
            .prepare_cached(&sql)?
            .execute(rusqlite::params_from_iter(params.iter()))?;
        Ok(())
    }

    /// Delete an item from an LSI table by base table primary key.
    pub fn delete_lsi_item(
        &self,
        index: &IndexTable<'_>,
        base_pk: &str,
        base_sk: &str,
    ) -> Result<()> {
        let (sql, params) = sql_builders::delete_lsi_item(index, base_pk, base_sk);
        self.conn
            .prepare_cached(&sql)?
            .execute(rusqlite::params_from_iter(params.iter()))?;
        Ok(())
    }

    /// Query items from an LSI table.
    pub fn query_lsi_items(
        &self,
        index: &IndexTable<'_>,
        pk: &str,
        params: &QueryParams,
    ) -> Result<Vec<(String, String, String)>> {
        sql_builders::check_index_cursor(
            params.exclusive_start_tie_hash,
            params.exclusive_start_base_pk,
            params.exclusive_start_base_sk,
        )
        .map_err(DynoxideError::InternalServerError)?;
        let (sql, params_vec) = sql_builders::query_lsi_items(index, pk, params);
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt
            .query_map(rusqlite::params_from_iter(params_vec.iter()), |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;

        Ok(rows)
    }

    /// Scan all items from an LSI table, in index key order, or in the order
    /// a DynamoDB Scan reads when parallel (see [`ScanOrder`]).
    pub fn scan_lsi_items(
        &self,
        index: &IndexTable<'_>,
        params: &ScanParams,
    ) -> Result<Vec<(String, String, String)>> {
        self.scan_lsi_items_in(index, params, ScanOrder::Key)
            .map(without_digests)
    }

    /// Scan an LSI table in `order`, each row with the digest of its
    /// partition key (see `StorageBackend::scan_lsi_items_by_digest`).
    pub(crate) fn scan_lsi_items_in(
        &self,
        index: &IndexTable<'_>,
        params: &ScanParams,
        order: ScanOrder,
    ) -> Result<Vec<ScannedRow>> {
        sql_builders::check_scan_cursor(params, order, true)
            .map_err(DynoxideError::InternalServerError)?;
        self.scanned_rows(sql_builders::scan_lsi_items_in(index, params, order))
    }

    // -----------------------------------------------------------------------
    // Transaction support
    // -----------------------------------------------------------------------

    /// Begin an immediate SQLite transaction.
    ///
    /// The journal's time is fixed for the transaction only once it has
    /// begun, so a begin that fails leaves it as it was: free when no
    /// transaction is open, as when another connection held the write lock,
    /// and the open transaction's when one is.
    pub fn begin_transaction(&self) -> Result<()> {
        self.conn.execute_batch(sql_builders::BEGIN)?;
        self.journal_time.begin();
        Ok(())
    }

    /// Commit the current transaction.
    pub fn commit(&self) -> Result<()> {
        #[cfg(test)]
        self.check_index_copy_fault()?;
        self.journal_time.end();
        self.conn.execute_batch(sql_builders::COMMIT)?;
        self.columns_added_in_transaction.set(false);
        Ok(())
    }

    /// Rollback the current transaction.
    pub fn rollback(&self) -> Result<()> {
        self.journal_time.end();
        // A row read or changed inside the transaction may be one the rollback
        // undoes, so the cache forgets every row rather than keep one that
        // names tables no longer there.
        self.forget_metadata();
        let rolled_back = self.conn.execute_batch(sql_builders::ROLLBACK);
        // The transaction added the physical name columns, and a read inside
        // it may have seen them, so ask again whether they are there now it
        // is undone, even when SQLite had already ended it.
        if self.columns_added_in_transaction.replace(false) {
            self.reload_metadata_columns()?;
        }
        rolled_back?;
        Ok(())
    }

    /// Forget every cached metadata row, so the next read of each goes to
    /// `_tables`.
    pub(crate) fn forget_metadata(&self) {
        self.metadata_cache.borrow_mut().clear();
        self.metadata_version.set(None);
    }

    /// The schema version the database records, or `None` when it records
    /// none. A value that isn't a whole number, or is too large to be a
    /// version, is an error.
    pub(crate) fn recorded_schema_version(&self) -> Result<Option<u32>> {
        use rusqlite::OptionalExtension;
        let value: Option<String> = self
            .conn
            .query_row(sql_builders::GET_SCHEMA_VERSION, [], |r| r.get(0))
            .optional()?;
        crate::storage_backend::schema::parse_recorded(value.as_deref())
            .map_err(DynoxideError::InternalServerError)
    }

    /// Record `version` as the database's schema version, replacing any
    /// recorded one.
    pub(crate) fn record_schema_version(&self, version: u32) -> Result<()> {
        #[cfg(test)]
        self.check_index_copy_fault()?;
        let (sql, params) = sql_builders::set_schema_version(version);
        self.conn
            .execute(&sql, rusqlite::params_from_iter(params.iter()))?;
        Ok(())
    }

    /// Set aggressive PRAGMAs for bulk loading.
    ///
    /// Disables fsync, increases cache, and enables memory-mapped I/O.
    /// Only safe when data loss on crash is acceptable (e.g., fresh import
    /// that can be re-run).
    pub fn enable_bulk_loading(&self) -> Result<()> {
        self.conn.execute_batch(
            "PRAGMA synchronous = OFF;
             PRAGMA cache_size = -64000;
             PRAGMA temp_store = MEMORY;
             PRAGMA mmap_size = 268435456;",
        )?;
        Ok(())
    }

    /// Restore normal PRAGMAs after bulk loading.
    pub fn disable_bulk_loading(&self) -> Result<()> {
        self.conn.execute_batch(
            "PRAGMA synchronous = NORMAL;
             PRAGMA cache_size = -2000;
             PRAGMA temp_store = DEFAULT;
             PRAGMA mmap_size = 0;",
        )?;
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Item CRUD
    // -----------------------------------------------------------------------

    /// Insert or replace an item, returning the item it replaced. The row
    /// stores the digest of its partition key that a Scan orders it by,
    /// worked out from `pk`.
    pub fn put_item(
        &self,
        table: DataTable<'_>,
        pk: &str,
        sk: &str,
        item_json: &str,
        item_size: usize,
    ) -> Result<Option<String>> {
        // First, try to get the old item for return value
        let old_item = self.get_item(table, pk, sk)?;

        // Cached: SQLite compiles the upkeep of every index on the table into
        // the statement, so preparing it on each write costs more than running it.
        let (sql, params) = sql_builders::put_item(table, pk, sk, item_json, item_size);
        self.conn
            .prepare_cached(&sql)?
            .execute(rusqlite::params_from_iter(params.iter()))?;

        Ok(old_item)
    }

    /// Bulk-insert many base-table rows using a single cached prepared
    /// statement (`INSERT OR REPLACE`). Unlike [`Self::put_item`], which
    /// preserves any existing `cached_at`, this writes `cached_at` verbatim
    /// from each row, matching the import flow's semantics. Each row stores
    /// the digest of its partition key, as [`Self::put_item`] stores it.
    pub fn put_base_items(
        &self,
        table: DataTable<'_>,
        rows: &[crate::storage_backend::BaseItemRow],
    ) -> Result<()> {
        let mut stmt = self
            .conn
            .prepare_cached(&sql_builders::put_base_item(table))?;
        for row in rows {
            stmt.execute(rusqlite::params_from_iter(
                sql_builders::put_base_item_params(row).iter(),
            ))?;
        }
        Ok(())
    }

    /// Get a single item by primary key.
    pub fn get_item(&self, table: DataTable<'_>, pk: &str, sk: &str) -> Result<Option<String>> {
        let (sql, params) = sql_builders::get_item(table, pk, sk);
        let result = self
            .conn
            .prepare_cached(&sql)?
            .query_row(rusqlite::params_from_iter(params.iter()), |row| row.get(0));

        match result {
            Ok(json) => Ok(Some(json)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(DynoxideError::from(e)),
        }
    }

    /// Return the total item_size for all items sharing the given partition key.
    pub fn get_partition_size(&self, table: DataTable<'_>, pk: &str) -> Result<i64> {
        let (sql, params) = sql_builders::get_partition_size(table, pk);
        let size: i64 =
            self.conn
                .query_row(&sql, rusqlite::params_from_iter(params.iter()), |row| {
                    row.get(0)
                })?;
        Ok(size)
    }

    /// Return the total size of LSI items for a given partition key.
    /// LSI items are stored as JSON text, so we use length(item_json).
    pub fn get_lsi_partition_size(&self, index: &IndexTable<'_>, pk: &str) -> Result<i64> {
        let (sql, params) = sql_builders::get_lsi_partition_size(index, pk);
        let size: i64 =
            self.conn
                .query_row(&sql, rusqlite::params_from_iter(params.iter()), |row| {
                    row.get(0)
                })?;
        Ok(size)
    }

    /// Delete an item by primary key. Returns the old item_json if it existed.
    pub fn delete_item(&self, table: DataTable<'_>, pk: &str, sk: &str) -> Result<Option<String>> {
        let old_item = self.get_item(table, pk, sk)?;

        let (sql, params) = sql_builders::delete_item(table, pk, sk);
        self.conn
            .prepare_cached(&sql)?
            .execute(rusqlite::params_from_iter(params.iter()))?;

        Ok(old_item)
    }

    /// Query items by partition key with optional sort key condition.
    ///
    /// `sk_condition` is a SQL fragment like `AND sk > ?` with `sk_params` providing values.
    /// Returns `(items, has_more)` where items is a vec of `(pk, sk, item_json)`.
    pub fn query_items(
        &self,
        table: DataTable<'_>,
        pk: &str,
        params: &QueryParams,
    ) -> Result<Vec<(String, String, String)>> {
        let (sql, params_vec) = sql_builders::query_items(table, pk, params);
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt
            .query_map(rusqlite::params_from_iter(params_vec.iter()), |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;

        Ok(rows)
    }

    /// Scan items from a table with pagination, as `(pk, sk, item_json)`
    /// tuples in key order, or in the order a DynamoDB Scan reads when
    /// parallel (see [`ScanOrder`]).
    pub fn scan_items(
        &self,
        table: DataTable<'_>,
        params: &ScanParams,
    ) -> Result<Vec<(String, String, String)>> {
        self.scan_items_in(table, params, ScanOrder::Key)
            .map(without_digests)
    }

    /// Scan a data table in `order`, each row with the digest of its
    /// partition key (see `StorageBackend::scan_items_by_digest`).
    pub(crate) fn scan_items_in(
        &self,
        table: DataTable<'_>,
        params: &ScanParams,
        order: ScanOrder,
    ) -> Result<Vec<ScannedRow>> {
        self.scanned_rows(sql_builders::scan_items_in(table, params, order))
    }

    /// Count the rows of an index table.
    pub(crate) fn count_index_rows(&self, index: &IndexTable<'_>) -> Result<i64> {
        #[cfg(test)]
        self.reach_open_point(OpenPoint::IndexRowCount);
        let (sql, _) = sql_builders::count_index_rows(index);
        Ok(self.conn.query_row(&sql, [], |row| row.get(0))?)
    }

    /// Count items in a table.
    pub fn count_items(&self, table: DataTable<'_>) -> Result<i64> {
        let (sql, params) = sql_builders::count_items(table);
        let count: i64 =
            self.conn
                .query_row(&sql, rusqlite::params_from_iter(params.iter()), |row| {
                    row.get(0)
                })?;
        Ok(count)
    }

    /// Count items in a table and total their stored sizes, in one query.
    pub fn item_count_and_size(&self, table: DataTable<'_>) -> Result<(i64, i64)> {
        let (sql, params) = sql_builders::item_count_and_size(table);
        let stats: (i64, i64) =
            self.conn
                .query_row(&sql, rusqlite::params_from_iter(params.iter()), |row| {
                    Ok((row.get(0)?, row.get(1)?))
                })?;
        Ok(stats)
    }

    /// Count a GSI's entries and total their projected sizes. See
    /// [`StorageBackend::gsi_item_count_and_size`](crate::storage_backend::StorageBackend::gsi_item_count_and_size).
    pub fn gsi_item_count_and_size(
        &self,
        table: DataTable<'_>,
        index: &IndexTable<'_>,
        whole_items: bool,
    ) -> Result<(i64, i64)> {
        if whole_items {
            self.count_and_size(sql_builders::gsi_count_and_size_from_base(table, index))
        } else {
            self.count_and_size_entries(sql_builders::gsi_entries_item_json(index))
        }
    }

    /// Count an LSI's entries and total their projected sizes. See
    /// [`StorageBackend::lsi_item_count_and_size`](crate::storage_backend::StorageBackend::lsi_item_count_and_size).
    pub fn lsi_item_count_and_size(
        &self,
        table: DataTable<'_>,
        index: &IndexTable<'_>,
        whole_items: bool,
    ) -> Result<(i64, i64)> {
        if whole_items {
            self.count_and_size(sql_builders::lsi_count_and_size_from_base(table, index))
        } else {
            self.count_and_size_entries(sql_builders::lsi_entries_item_json(index))
        }
    }

    /// Count a vector index's entries and total their stored billable sizes.
    /// See [`StorageBackend::vector_item_count_and_size`](crate::storage_backend::StorageBackend::vector_item_count_and_size).
    pub fn vector_item_count_and_size(&self, index: &IndexTable<'_>) -> Result<(i64, i64)> {
        self.count_and_size(sql_builders::vector_count_and_size(index))
    }

    /// Rewrite the stored `item_size` of the given rows. See
    /// [`StorageBackend::set_item_sizes`](crate::storage_backend::StorageBackend::set_item_sizes).
    pub fn set_item_sizes(
        &self,
        table: DataTable<'_>,
        sizes: &[(String, String, usize)],
    ) -> Result<()> {
        for (pk, sk, size) in sizes {
            #[cfg(test)]
            Self::count_down(&self.item_size_fault, "injected item size write failure")?;
            let (sql, params) = sql_builders::set_item_size(table, pk, sk, *size);
            self.conn
                .prepare_cached(&sql)?
                .execute(rusqlite::params_from_iter(params.iter()))?;
        }
        Ok(())
    }

    fn count_and_size(
        &self,
        (sql, params): (String, Vec<sql_builders::SqlParam<'static>>),
    ) -> Result<(i64, i64)> {
        Ok(self
            .conn
            .query_row(&sql, rusqlite::params_from_iter(params.iter()), |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?)
    }

    fn count_and_size_entries(
        &self,
        (sql, params): (String, Vec<sql_builders::SqlParam<'static>>),
    ) -> Result<(i64, i64)> {
        let mut stmt = self.conn.prepare(&sql)?;
        let mut rows = stmt.query(rusqlite::params_from_iter(params.iter()))?;
        let (mut count, mut bytes) = (0i64, 0i64);
        while let Some(row) = rows.next()? {
            let json: String = row.get(0)?;
            count += 1;
            bytes += crate::storage_backend::projected_entry_size(&json)
                .map_err(|e| DynoxideError::InternalServerError(e.to_string()))?;
        }
        Ok((count, bytes))
    }

    // -----------------------------------------------------------------------
    // Introspection
    // -----------------------------------------------------------------------

    /// Get the database file path, or `None` for in-memory databases.
    pub fn db_path(&self) -> Option<String> {
        self.conn
            .path()
            .filter(|p| !p.is_empty())
            .map(|p| p.to_owned())
    }

    /// Get the total database size in bytes.
    pub fn db_size_bytes(&self) -> Result<u64> {
        let size: i64 = self.conn.query_row(
            "SELECT page_count * page_size FROM pragma_page_count(), pragma_page_size()",
            [],
            |row| row.get(0),
        )?;
        Ok(size as u64)
    }

    /// Count the number of DynamoDB tables.
    pub fn table_count(&self) -> Result<usize> {
        let count: i64 = self
            .conn
            .query_row("SELECT COUNT(*) FROM _tables", [], |row| row.get(0))?;
        Ok(count as usize)
    }

    /// Get per-table statistics: name, item count, and approximate size in bytes.
    ///
    /// Uses a single query per table (COUNT + SUM combined) instead of separate queries.
    pub fn table_stats(&self) -> Result<Vec<TableStats>> {
        let table_names = self.list_table_names()?;
        let mut stats = Vec::with_capacity(table_names.len());
        for name in table_names {
            // Deleted since the listing, by another process.
            let Some(meta) = self.get_table_metadata(&name)? else {
                continue;
            };
            let (item_count, size_bytes) = match self.data_count_and_size(&meta) {
                Ok(counts) => counts,
                // The cached row names a table another process has since
                // deleted, or deleted and created again under other names:
                // read the row afresh, once, and skip a table that has gone.
                Err(e) if is_missing_table(&e) => {
                    self.invalidate_metadata_cache(&name);
                    let Some(meta) = self.get_table_metadata(&name)? else {
                        continue;
                    };
                    match self.data_count_and_size(&meta) {
                        Ok(counts) => counts,
                        Err(e) if is_missing_table(&e) => continue,
                        Err(e) => return Err(e.into()),
                    }
                }
                Err(e) => return Err(e.into()),
            };
            stats.push(TableStats {
                table_name: name,
                item_count,
                size_bytes: size_bytes as u64,
            });
        }
        Ok(stats)
    }

    /// The item count and total item size of `meta`'s data table.
    fn data_count_and_size(&self, meta: &TableMetadata) -> rusqlite::Result<(i64, i64)> {
        let (sql, _) = sql_builders::item_count_and_size(meta.data_table());
        self.conn
            .query_row(&sql, [], |row| Ok((row.get(0)?, row.get(1)?)))
    }

    /// Get combined database info in a single call for atomic consistency.
    ///
    /// Returns all introspection data that `get_database_info` tools need
    /// without releasing the lock between queries.
    pub fn database_info(&self) -> Result<DatabaseInfo> {
        let path = self.db_path();
        let size_bytes = self.db_size_bytes()?;
        let table_count = self.table_count()?;
        let stats = self.table_stats()?;

        let mut table_details = Vec::with_capacity(stats.len());
        for s in stats {
            let metadata = self.get_table_metadata(&s.table_name)?;
            table_details.push(TableInfoEntry { stats: s, metadata });
        }

        Ok(DatabaseInfo {
            path,
            size_bytes,
            table_count,
            tables: table_details,
        })
    }

    // -----------------------------------------------------------------------
    // Snapshot operations
    // -----------------------------------------------------------------------

    /// Create a snapshot of the database by copying it to the given path.
    /// Uses `VACUUM INTO` which works for both in-memory and file-backed databases.
    pub fn vacuum_into(&self, path: &str) -> Result<()> {
        if path.contains('\0') {
            return Err(DynoxideError::ValidationException(
                "path contains null byte".to_string(),
            ));
        }
        self.conn
            .execute_batch(&format!("VACUUM INTO '{}'", path.replace('\'', "''")))?;
        Ok(())
    }

    /// Run VACUUM to compact the database file in place.
    pub fn vacuum(&self) -> Result<()> {
        self.conn.execute_batch("VACUUM")?;
        Ok(())
    }

    /// Restore the database from a snapshot file using SQLite's backup API.
    /// This replaces the current database contents with the snapshot contents.
    /// Works for both in-memory and file-backed databases.
    ///
    /// The snapshot is opened read-only, so it is never written to. A snapshot
    /// in WAL mode (every file Dynoxide creates is) may be left with its
    /// `-wal` and `-shm` files beside it afterwards, as reading a WAL database
    /// creates them and a read-only connection can't remove them on close.
    pub fn restore_from(&mut self, path: &str) -> Result<()> {
        // Read-only and without CREATE: a mistyped path is an error, rather
        // than a new, empty file backed up over this database, and the
        // snapshot itself is never written to.
        let source = Connection::open_with_flags(
            path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY
                | rusqlite::OpenFlags::SQLITE_OPEN_URI
                | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        self.restore_from_connection(&source)
    }

    /// Backup the current database to a new in-memory SQLite connection.
    ///
    /// Used for in-memory snapshot storage: the returned connection holds
    /// a complete copy of the database without touching the filesystem.
    pub fn backup_to_memory(&self) -> Result<Connection> {
        let mut dest = Connection::open_in_memory()?;
        self.journal_time.register(&dest)?;
        {
            let backup = rusqlite::backup::Backup::new(&self.conn, &mut dest)?;
            run_backup(&backup)?;
        }
        Ok(dest)
    }

    /// Restore the database from another SQLite connection using the backup API.
    ///
    /// A source with no Dynoxide metadata (an empty or zero-byte file,
    /// `:memory:`, or another program's database) is refused as not a
    /// snapshot. Otherwise the source is copied into a private temporary
    /// database and brought up to date there, as an open would bring a file
    /// an earlier build wrote; only then does the copy replace this database's
    /// contents and the metadata cache get cleared. A copy or migration that
    /// fails leaves this database as it was. SQLite keeps the temporary copy
    /// in its page cache and spills it to a temporary file as it grows, so a
    /// large snapshot doesn't need its own size in memory. Builds with
    /// encryption are the exception: SQLCipher is compiled to keep temporary
    /// databases in memory (`SQLITE_TEMP_STORE=2`), so there the copy does take
    /// its own size in memory, and never reaches the disk unencrypted.
    pub fn restore_from_connection(&mut self, source: &Connection) -> Result<()> {
        ensure_snapshot(source)?;
        refuse_newer_schema(source)?;
        let staged = self.staged_copy(source)?;
        {
            let backup = rusqlite::backup::Backup::new(&staged.conn, &mut self.conn)?;
            run_backup(&backup)?;
        }
        self.forget_metadata();
        Ok(())
    }

    /// Copy `source` into a fresh private temporary database and run every
    /// migration its recorded schema version calls for, leaving this database
    /// untouched.
    fn staged_copy(&self, source: &Connection) -> Result<Storage> {
        let mut staged = Storage {
            // An empty path opens a private temporary database: on disk once
            // it outgrows the page cache (in memory throughout on encryption
            // builds, whose SQLCipher keeps temporary databases there), and
            // deleted when it is closed.
            conn: Connection::open("")?,
            metadata_cache: RefCell::new(HashMap::new()),
            metadata_version: Cell::new(None),
            no_other_connection: true,
            physical_name_columns: Cell::new(false),
            columns_added_in_transaction: Cell::new(false),
            // A countdown armed on this database fires in the migration that
            // stands in for it.
            #[cfg(test)]
            gsi_insert_fault: RefCell::new(self.gsi_insert_fault.take()),
            #[cfg(test)]
            item_size_fault: RefCell::new(self.item_size_fault.take()),
            #[cfg(test)]
            schema_change_fault: RefCell::new(None),
            #[cfg(test)]
            index_copy_fault: RefCell::new(None),
            #[cfg(test)]
            open_hook: RefCell::new(None),
            clock: Arc::clone(&self.clock),
            journal_time: Arc::clone(&self.journal_time),
        };
        staged.journal_time.register(&staged.conn)?;
        let copied = match rusqlite::backup::Backup::new(source, &mut staged.conn) {
            Ok(backup) => run_backup(&backup),
            Err(e) => Err(e.into()),
        };
        let migrated = copied.and_then(|()| staged.migrate_to_current());
        #[cfg(test)]
        {
            *self.gsi_insert_fault.borrow_mut() = staged.gsi_insert_fault.take();
            *self.item_size_fault.borrow_mut() = staged.item_size_fault.take();
        }
        migrated.map(|()| staged)
    }

    /// Get the database size in bytes for an arbitrary connection.
    pub fn connection_size_bytes(conn: &Connection) -> Result<u64> {
        let size: i64 = conn.query_row(
            "SELECT page_count * page_size FROM pragma_page_count(), pragma_page_size()",
            [],
            |row| row.get(0),
        )?;
        Ok(size as u64)
    }

    // -----------------------------------------------------------------------
    // Stream operations
    // -----------------------------------------------------------------------

    /// Enable a new stream on a table, under `label`.
    ///
    /// A stream the table has enabled is ended first. The new stream starts
    /// after every sequence number the table name has used, so it starts
    /// empty and every earlier stream keeps its own records. When the table
    /// name has had a stream with `label` (two changes in the same instant,
    /// or a table created again under a pinned clock), the stream takes the
    /// first label after it that the name hasn't had, so each stream keeps an
    /// ARN of its own; `_tables` records the label taken. A table that
    /// doesn't exist is left alone. The steps take effect together or not at
    /// all, inside a transaction or outside one.
    pub fn enable_stream(&self, table_name: &str, view_type: &str, label: &str) -> Result<()> {
        let result = self.change_streams(|| {
            // Ending the open stream comes first: it is a write, so the reads
            // below are made under the write lock however this was called.
            self.run(sql_builders::close_open_stream(table_name))?;
            let (sql, params) = sql_builders::table_key_schema(table_name);
            use rusqlite::OptionalExtension;
            let key_schema: Option<String> = self
                .conn
                .query_row(&sql, rusqlite::params_from_iter(params.iter()), |row| {
                    row.get(0)
                })
                .optional()?;
            let Some(key_schema) = key_schema else {
                return Ok(());
            };
            let mut label = label.to_string();
            while self.stream_label_taken(table_name, &label)? {
                label = crate::streams::next_stream_label(&label);
            }
            let created_at = self.clock().now_unix_secs() as i64;
            self.run(sql_builders::open_stream(
                table_name,
                &label,
                view_type,
                &key_schema,
                created_at,
            ))?;
            self.run(sql_builders::enable_table_stream(
                table_name, view_type, &label,
            ))?;
            Ok(())
        });
        self.metadata_cache.borrow_mut().remove(table_name);
        result
    }

    /// Disable the stream on a table.
    ///
    /// The stream ends at the last record it holds, and stays, with its
    /// records and its tags, as the table's latest stream: `_tables` keeps its
    /// label and view type.
    pub fn disable_stream(&self, table_name: &str) -> Result<()> {
        let result = self.change_streams(|| {
            self.run(sql_builders::close_open_stream(table_name))?;
            self.run(sql_builders::disable_table_stream(table_name))?;
            Ok(())
        });
        self.metadata_cache.borrow_mut().remove(table_name);
        result
    }

    /// End the stream a table has enabled, if it has one, at the last record
    /// it holds, and leave `_tables` as it is. DeleteTable calls this in the
    /// write transaction that removes the table's row, so the stream outlives
    /// the table: still described, listed and read, as disabled.
    pub fn close_stream(&self, table_name: &str) -> Result<()> {
        self.change_streams(|| {
            self.run(sql_builders::close_open_stream(table_name))?;
            Ok(())
        })
    }

    /// Every stream a table name has had, newest first, a deleted table's
    /// included. A name that never had one has none.
    ///
    /// Read from the file each time, not from the metadata cache, so a stream
    /// another process enabled or disabled is reported as it is now.
    pub fn table_streams(&self, table_name: &str) -> Result<Vec<TableStream>> {
        let (sql, params) = sql_builders::table_streams(table_name);
        self.read_streams(&sql, rusqlite::params_from_iter(params.iter()))
    }

    /// Every stream of every table name, by table name (as bytes) and,
    /// within one, newest first.
    pub fn all_streams(&self) -> Result<Vec<TableStream>> {
        self.read_streams(&sql_builders::all_streams(), [])
    }

    /// Set (merge) tags on one stream of a table, as [`Self::set_tags`] does
    /// on the table. Returns `false`, changing nothing, when the table name
    /// has had no stream with that label.
    pub fn set_stream_tags(
        &self,
        table_name: &str,
        label: &str,
        new_tags: &[crate::types::Tag],
    ) -> Result<bool> {
        self.change_stream_tags(table_name, label, |existing| merge_tags(existing, new_tags))
    }

    /// Remove tags by key from one stream of a table. Returns `false`,
    /// changing nothing, when the table name has had no stream with that
    /// label.
    pub fn remove_stream_tags(
        &self,
        table_name: &str,
        label: &str,
        keys: &[String],
    ) -> Result<bool> {
        self.change_stream_tags(table_name, label, |mut existing| {
            existing.retain(|tag| !keys.contains(&tag.key));
            Ok(existing)
        })
    }

    /// How many tables `_tables` gives a stream, enabled or disabled. See
    /// `StorageBackend::streams_to_record`.
    pub(crate) fn streams_to_record(&self) -> Result<usize> {
        let count: i64 = self
            .conn
            .query_row(sql_builders::TABLES_WITH_A_STREAM, [], |row| row.get(0))?;
        Ok(usize::try_from(count).unwrap_or(0))
    }

    /// Create the stream history afresh and record each table's stream in
    /// it. See `StorageBackend::record_stream_history`.
    pub(crate) fn recreate_restore_journal(&self) -> Result<()> {
        Ok(self
            .conn
            .execute_batch(sql_builders::RECREATE_RESTORE_JOURNAL)?)
    }

    /// Give the stream records their millisecond column and their index,
    /// each where it is missing (see `StorageBackend::index_stream_records`).
    pub(crate) fn index_stream_records(&self) -> Result<()> {
        let has_column: bool =
            self.conn
                .query_row(sql_builders::STREAM_RECORDS_HAVE_CREATED_AT_MS, [], |row| {
                    row.get(0)
                })?;
        if !has_column {
            self.change_schema(sql_builders::ADD_STREAM_RECORD_CREATED_AT_MS)?;
        }
        self.change_schema(sql_builders::CREATE_STREAM_RECORDS_INDEX)
    }

    pub(crate) fn record_stream_history(&self) -> Result<usize> {
        self.conn
            .execute_batch(sql_builders::RECREATE_STREAM_HISTORY)?;
        Ok(self
            .conn
            .execute(sql_builders::BACKFILL_STREAM_HISTORY, [])?)
    }

    /// Whether a table name has had a stream with `label`.
    fn stream_label_taken(&self, table_name: &str, label: &str) -> Result<bool> {
        let (sql, params) = sql_builders::stream_label_taken(table_name, label);
        Ok(self
            .conn
            .query_row(&sql, rusqlite::params_from_iter(params.iter()), |row| {
                row.get(0)
            })?)
    }

    /// Run a stream history read. A file below schema version 14 opened
    /// read-only has no history table, and opened only because no table in it
    /// has a stream, so it has none to read.
    fn read_streams(&self, sql: &str, params: impl rusqlite::Params) -> Result<Vec<TableStream>> {
        let mut stmt = match self.conn.prepare(sql) {
            Ok(stmt) => stmt,
            Err(e) if is_stream_history_missing(&e) => return Ok(Vec::new()),
            Err(e) => return Err(e.into()),
        };
        let rows = stmt
            .query_map(params, |row| {
                Ok((
                    TableStream {
                        table_name: row.get(0)?,
                        label: row.get(1)?,
                        view_type: row.get(2)?,
                        key_schema: row.get(3)?,
                        starts_after: row.get(4)?,
                        ends_at: row.get(5)?,
                        created_at: row.get(6)?,
                        tags: Vec::new(),
                    },
                    row.get::<_, Option<String>>(7)?,
                ))
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        rows.into_iter()
            .map(|(mut stream, tags)| {
                if let Some(json) = tags {
                    stream.tags = serde_json::from_str(&json).map_err(|e| {
                        DynoxideError::InternalServerError(format!("Bad tags JSON: {e}"))
                    })?;
                }
                Ok(stream)
            })
            .collect()
    }

    /// Replace one stream's tags with what `change` makes of them, the read
    /// and the write under one write lock.
    fn change_stream_tags(
        &self,
        table_name: &str,
        label: &str,
        change: impl FnOnce(Vec<crate::types::Tag>) -> Result<Vec<crate::types::Tag>>,
    ) -> Result<bool> {
        self.change_streams(|| {
            let (sql, params) = sql_builders::stream_tags(table_name, label);
            use rusqlite::OptionalExtension;
            let stored: Option<Option<String>> = match self
                .conn
                .query_row(&sql, rusqlite::params_from_iter(params.iter()), |row| {
                    row.get(0)
                })
                .optional()
            {
                Ok(stored) => stored,
                // A file below schema version 14 opened read-only has no
                // stream history, and so no stream to tag, as `read_streams`
                // answers for it.
                Err(e) if is_stream_history_missing(&e) => None,
                Err(e) => return Err(e.into()),
            };
            let Some(stored) = stored else {
                return Ok(false);
            };
            let existing = match stored {
                Some(json) => serde_json::from_str(&json).map_err(|e| {
                    DynoxideError::InternalServerError(format!("Bad tags JSON: {e}"))
                })?,
                None => Vec::new(),
            };
            let tags = change(existing)?;
            let json = if tags.is_empty() {
                None
            } else {
                Some(
                    serde_json::to_string(&tags)
                        .map_err(|e| DynoxideError::InternalServerError(e.to_string()))?,
                )
            };
            self.run(sql_builders::set_stream_tags(
                table_name,
                label,
                json.as_deref(),
            ))?;
            Ok(true)
        })
    }

    /// Run one statement a builder made, returning how many rows it changed.
    fn run(&self, (sql, params): (String, Vec<sql_builders::SqlParam<'_>>)) -> Result<usize> {
        Ok(self
            .conn
            .execute(&sql, rusqlite::params_from_iter(params.iter()))?)
    }

    /// Run `body`, whose statements change a table's streams, so that they
    /// take effect together or not at all, with the write lock held from the
    /// start. With no transaction open (a caller of this type's own methods)
    /// that is a `BEGIN IMMEDIATE` transaction of its own; inside one
    /// (CreateTable, UpdateTable and DeleteTable each hold one) it is a
    /// savepoint.
    fn change_streams<T>(&self, body: impl FnOnce() -> Result<T>) -> Result<T> {
        if self.conn.is_autocommit() {
            let transaction = rusqlite::Transaction::new_unchecked(
                &self.conn,
                rusqlite::TransactionBehavior::Immediate,
            )?;
            let value = body()?;
            transaction.commit()?;
            return Ok(value);
        }
        self.conn.execute_batch(sql_builders::STREAM_CHANGE_BEGIN)?;
        match body() {
            Ok(value) => {
                self.conn.execute_batch(sql_builders::STREAM_CHANGE_KEEP)?;
                Ok(value)
            }
            Err(e) => {
                // Best effort: when the transaction around the savepoint has
                // gone, so has everything the body did.
                let _ = self.conn.execute_batch(sql_builders::STREAM_CHANGE_UNDO);
                Err(e)
            }
        }
    }

    /// Insert a stream record written at `created_at`, in whole seconds. It
    /// holds no write time in milliseconds, so GetShardIterator's
    /// AT_TIMESTAMP counts it as written at the last millisecond of its
    /// second. Dynoxide's own writes go through
    /// `StorageBackend::insert_stream_record_at_ms`.
    #[allow(clippy::too_many_arguments)]
    pub fn insert_stream_record(
        &self,
        table_name: &str,
        event_name: &str,
        keys_json: &str,
        new_image: Option<&str>,
        old_image: Option<&str>,
        sequence_number: &str,
        shard_id: &str,
        created_at: i64,
    ) -> Result<()> {
        self.insert_stream_record_with_identity(
            table_name,
            event_name,
            keys_json,
            new_image,
            old_image,
            sequence_number,
            shard_id,
            created_at,
            None,
        )
    }

    /// Insert a stream record with optional user identity (for TTL deletions).
    #[allow(clippy::too_many_arguments)]
    pub fn insert_stream_record_with_identity(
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
    ) -> Result<()> {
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
    }

    /// Insert a stream record written at `created_at_ms`, in milliseconds
    /// since the epoch (see `StorageBackend::insert_stream_record_at_ms`).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn insert_stream_record_at_ms(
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
    ) -> Result<()> {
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
    }

    #[allow(clippy::too_many_arguments)]
    fn insert_stream_record_row(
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
    ) -> Result<()> {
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
        self.conn
            .prepare_cached(sql)?
            .execute(rusqlite::params_from_iter(params.iter()))?;
        Ok(())
    }

    /// Get the next sequence number for a table's stream: one past the last
    /// the table name has used, for a record or as the start or end of a
    /// stream, and never below the clock's floor.
    pub fn next_stream_sequence_number(&self, table_name: &str) -> Result<i64> {
        let (sql, params) = sql_builders::next_stream_sequence_number(table_name);
        let result: std::result::Result<i64, _> =
            self.conn
                .query_row(&sql, rusqlite::params_from_iter(params.iter()), |row| {
                    row.get(0)
                });
        let next = result.unwrap_or(1);
        Ok(next.max(crate::streams::sequence_number_floor(self.clock())))
    }

    /// The stream a write to `table_name` records in: its view type and the
    /// sequence number the next record takes, never below the clock's floor,
    /// or `None` when the table has no enabled stream. Called inside the
    /// write's transaction.
    ///
    /// The table's cached row answers when no other connection has committed
    /// since the cache was filled, which `PRAGMA data_version` says: the row
    /// is then as `_tables` holds it, and `_tables` changes with the stream
    /// history in one transaction. Otherwise another process may have
    /// enabled, disabled or replaced the stream, so the cache is dropped and
    /// the stream history answers.
    pub(crate) fn stream_for_write(&self, table_name: &str) -> Result<Option<(String, i64)>> {
        let version = self.data_version()?;
        match self.metadata_version.get() {
            Some(seen) if seen == version => {
                let cached = self.metadata_cache.borrow().get(table_name).map(|meta| {
                    meta.stream_enabled.then(|| {
                        meta.stream_view_type
                            .clone()
                            .unwrap_or_else(|| "NEW_AND_OLD_IMAGES".to_string())
                    })
                });
                if let Some(view_type) = cached {
                    return match view_type {
                        Some(view_type) => Ok(Some((
                            view_type,
                            self.next_stream_sequence_number(table_name)?,
                        ))),
                        None => Ok(None),
                    };
                }
            }
            Some(_) => self.forget_metadata(),
            None => {}
        }
        self.stream_from_history(table_name)
    }

    /// As [`Self::stream_for_write`], read from the stream history. A file
    /// below schema version 14 opened read-only has no history and no stream.
    fn stream_from_history(&self, table_name: &str) -> Result<Option<(String, i64)>> {
        use rusqlite::OptionalExtension;
        let mut stmt = match self.conn.prepare_cached(sql_builders::STREAM_FOR_WRITE) {
            Ok(stmt) => stmt,
            Err(e) if is_stream_history_missing(&e) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let stream = stmt
            .query_row([table_name], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
            })
            .optional()?;
        let floor = crate::streams::sequence_number_floor(self.clock());
        Ok(stream.map(|(view_type, next)| (view_type, next.max(floor))))
    }

    /// Get stream records for a shard starting after a given sequence number.
    pub fn get_stream_records(
        &self,
        table_name: &str,
        shard_id: &str,
        after_sequence: i64,
        limit: usize,
    ) -> Result<Vec<StreamRecord>> {
        Ok(self
            .stream_records_with_event_ids(table_name, shard_id, after_sequence, limit)?
            .into_iter()
            .map(|(record, _)| record)
            .collect())
    }

    /// As [`Self::get_stream_records`], with each record's stored event id.
    /// The id is `None` only on a row an older build wrote to the file since
    /// this one opened it.
    pub(crate) fn stream_records_with_event_ids(
        &self,
        table_name: &str,
        shard_id: &str,
        after_sequence: i64,
        limit: usize,
    ) -> Result<Vec<(StreamRecord, Option<String>)>> {
        self.stream_records_between(table_name, shard_id, after_sequence, None, limit)
    }

    /// As [`Self::stream_records_with_event_ids`], stopping at `up_to`, the
    /// last sequence number of a stream that has ended, when one is given.
    pub(crate) fn stream_records_between(
        &self,
        table_name: &str,
        shard_id: &str,
        after_sequence: i64,
        up_to: Option<i64>,
        limit: usize,
    ) -> Result<Vec<(StreamRecord, Option<String>)>> {
        let (sql, params) =
            sql_builders::stream_records(table_name, shard_id, after_sequence, up_to, limit);
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt
            .query_map(rusqlite::params_from_iter(params.iter()), |row| {
                let record = StreamRecord {
                    event_name: row.get(0)?,
                    keys_json: row.get(1)?,
                    new_image: row.get(2)?,
                    old_image: row.get(3)?,
                    sequence_number: row.get(4)?,
                    created_at: row.get(5)?,
                    user_identity: row.get(6)?,
                };
                Ok((record, row.get(7)?))
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// List tables that have streams enabled.
    pub fn list_stream_enabled_tables(&self) -> Result<Vec<TableMetadata>> {
        self.read_metadata(|columns| {
            let mut stmt = self
                .conn
                .prepare(&sql_builders::stream_enabled_tables(columns))?;
            let rows = stmt
                .query_map([], row_to_metadata)?
                .collect::<std::result::Result<Vec<_>, _>>()?;
            Ok(rows)
        })
    }

    // -----------------------------------------------------------------------
    // TTL operations
    // -----------------------------------------------------------------------

    /// Update TTL configuration for a table.
    pub fn update_ttl_config(
        &self,
        table_name: &str,
        attribute_name: Option<&str>,
        enabled: bool,
    ) -> Result<()> {
        let (sql, params) = sql_builders::update_ttl_config(table_name, attribute_name, enabled);
        self.conn
            .execute(sql, rusqlite::params_from_iter(params.iter()))?;
        self.metadata_cache.borrow_mut().remove(table_name);
        Ok(())
    }

    /// List tables that have TTL enabled.
    pub fn list_ttl_enabled_tables(&self) -> Result<Vec<TableMetadata>> {
        self.read_metadata(|columns| {
            let mut stmt = self
                .conn
                .prepare(&sql_builders::ttl_enabled_tables(columns))?;
            let rows = stmt
                .query_map([], row_to_metadata)?
                .collect::<std::result::Result<Vec<_>, _>>()?;
            Ok(rows)
        })
    }

    /// Get the min and max sequence numbers for a shard.
    pub fn get_shard_sequence_range(
        &self,
        table_name: &str,
        shard_id: &str,
    ) -> Result<(Option<String>, Option<String>)> {
        let (sql, params) = sql_builders::shard_sequence_range(table_name, shard_id);
        let result: std::result::Result<(Option<String>, Option<String>), _> =
            self.conn
                .query_row(sql, rusqlite::params_from_iter(params.iter()), |row| {
                    let min: Option<i64> = row.get(0)?;
                    let max: Option<i64> = row.get(1)?;
                    Ok((min.map(|n| n.to_string()), max.map(|n| n.to_string())))
                });
        match result {
            Ok(range) => Ok(range),
            Err(_) => Ok((None, None)),
        }
    }

    /// Where an AT_TIMESTAMP iterator starts (see
    /// `StorageBackend::stream_position_at`).
    pub(crate) fn stream_position_at(
        &self,
        table_name: &str,
        shard_id: &str,
        after: i64,
        up_to: Option<i64>,
        at_ms: i64,
        with_ms_column: bool,
    ) -> Result<(Option<i64>, Option<i64>)> {
        let (sql, params) = sql_builders::stream_position_at(
            table_name,
            shard_id,
            after,
            up_to,
            at_ms,
            with_ms_column,
        );
        Ok(self
            .conn
            .query_row(&sql, rusqlite::params_from_iter(params.iter()), |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?)
    }

    // -----------------------------------------------------------------------
    // Cache tracking (cached_at)
    // -----------------------------------------------------------------------

    /// Update the `cached_at` timestamp for a single item.
    pub fn touch_cached_at(
        &self,
        table: DataTable<'_>,
        pk: &str,
        sk: &str,
        timestamp: f64,
    ) -> Result<()> {
        let sql = format!(
            "UPDATE \"{}\" SET cached_at = ?1 WHERE pk = ?2 AND sk = ?3",
            table.escaped()
        );
        self.conn.execute(&sql, params![timestamp, pk, sk])?;
        Ok(())
    }

    /// Get items ordered by `cached_at` (oldest first) for LRU eviction.
    ///
    /// Returns `(pk, sk, item_size)` tuples. Items with NULL `cached_at`
    /// are excluded (they were never cached from a remote source).
    pub fn get_lru_items(
        &self,
        table: DataTable<'_>,
        limit: usize,
    ) -> Result<Vec<(String, String, i64)>> {
        let sql = format!(
            "SELECT pk, sk, item_size FROM \"{}\" WHERE cached_at IS NOT NULL ORDER BY cached_at ASC LIMIT ?1",
            table.escaped()
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt
            .query_map(params![limit as i64], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(rows)
    }
}

/// Name `--read-only` in a refusal that a read-only open of a writable file
/// gets in the file's words, which tell the user to make the file writable.
/// Only the messages the open's steps give for a file that needs a write are
/// changed; any other error is returned as it is.
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
fn refusal_by_request(err: DynoxideError) -> DynoxideError {
    use crate::storage_backend::schema as s;
    let DynoxideError::InternalServerError(message) = &err else {
        return err;
    };
    let requested = [
        (
            s::read_only_needs_hash_prefixes(),
            s::read_only_needs_hash_prefixes_by_request(),
        ),
        (
            s::read_only_needs_physical_names(),
            s::read_only_needs_physical_names_by_request(),
        ),
        (
            s::read_only_needs_stream_history(),
            s::read_only_needs_stream_history_by_request(),
        ),
    ];
    match requested.into_iter().find(|(file, _)| file == message) {
        Some((_, request)) => DynoxideError::InternalServerError(request),
        None => err,
    }
}

/// A stream record from the `_stream_records` table.
#[derive(Debug, Clone)]
pub struct StreamRecord {
    pub event_name: String,
    pub keys_json: String,
    pub new_image: Option<String>,
    pub old_image: Option<String>,
    pub sequence_number: String,
    pub created_at: i64,
    pub user_identity: Option<String>,
}

/// One stream a table name has had, enabled or disabled, as
/// `Storage::table_streams` returns it. A stream outlives its table: one whose
/// table was deleted is still here, ended.
///
/// The stream's records are those of its table name with a sequence number
/// after `starts_after` and, once it has ended, up to and including `ends_at`.
/// Both are in the stored form, which `_stream_records` holds, not the
/// 21-digit form the API returns.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct TableStream {
    pub table_name: String,
    /// The last part of the stream's ARN. Empty for a stream from a release
    /// that stored no label.
    pub label: String,
    /// The view type the stream was enabled with, which its records carry.
    pub view_type: String,
    /// The key schema of the stream's table, as JSON.
    pub key_schema: String,
    /// The sequence number the stream's records come after.
    pub starts_after: i64,
    /// The last sequence number the stream holds, once it has ended: on a
    /// disable, or when its table was deleted. `None` while it is enabled.
    pub ends_at: Option<i64>,
    /// When the stream was enabled, in seconds since the epoch. For a stream
    /// enabled before Dynoxide 1.9.0, its table's creation time.
    pub created_at: i64,
    /// The stream's own tags, which are not its table's.
    pub tags: Vec<crate::types::Tag>,
}

impl TableStream {
    /// Whether this is the stream its table writes to now. At most one of a
    /// table's streams is.
    pub fn is_enabled(&self) -> bool {
        self.ends_at.is_none()
    }

    /// Whether a sequence number is one of this stream's: after its start and
    /// at or before its end.
    pub fn holds(&self, sequence_number: i64) -> bool {
        sequence_number > self.starts_after && self.ends_at.is_none_or(|end| sequence_number <= end)
    }
}

/// `new_tags` merged over `existing`, in key order. A key in both takes the
/// new value. More than 50 tags is refused, in TagResource's words. The
/// actions count the tags before they get here, so only a caller using
/// a backend directly is refused by this check. Shared by both backends.
pub(crate) fn merge_tags(
    existing: Vec<crate::types::Tag>,
    new_tags: &[crate::types::Tag],
) -> crate::errors::Result<Vec<crate::types::Tag>> {
    use std::collections::BTreeMap;

    let mut tag_map: BTreeMap<String, String> =
        existing.into_iter().map(|t| (t.key, t.value)).collect();

    for tag in new_tags {
        tag_map.insert(tag.key.clone(), tag.value.clone());
    }

    if tag_map.len() > crate::actions::tag_resource::MAX_TAGS {
        return Err(crate::actions::tag_resource::too_many_tags());
    }

    Ok(tag_map
        .into_iter()
        .map(|(k, v)| crate::types::Tag { key: k, value: v })
        .collect())
}

/// Per-table statistics returned by `Storage::table_stats()`.
#[derive(Debug, Clone)]
pub struct TableStats {
    pub table_name: String,
    pub item_count: i64,
    pub size_bytes: u64,
}

/// Combined database introspection info returned by `Storage::database_info()`.
#[derive(Debug, Clone)]
pub struct DatabaseInfo {
    pub path: Option<String>,
    pub size_bytes: u64,
    pub table_count: usize,
    pub tables: Vec<TableInfoEntry>,
}

/// Per-table stats + metadata for `DatabaseInfo`.
#[derive(Debug, Clone)]
pub struct TableInfoEntry {
    pub stats: TableStats,
    pub metadata: Option<TableMetadata>,
}

/// Metadata row from the `_tables` table.
///
/// Note: The `tags` column is intentionally excluded. Tags are not on the hot
/// path for item operations and are accessed via separate `get_tags`/`set_tags`
/// methods to keep the metadata cache lean.
///
/// Non-exhaustive, so a column added later is not a breaking change: read it
/// from [`Storage::get_table_metadata`] rather than building one.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct TableMetadata {
    pub table_name: String,
    pub key_schema: String,
    pub attribute_definitions: String,
    pub gsi_definitions: Option<String>,
    pub lsi_definitions: Option<String>,
    pub stream_enabled: bool,
    pub stream_view_type: Option<String>,
    pub stream_label: Option<String>,
    pub ttl_attribute: Option<String>,
    pub ttl_enabled: bool,
    pub created_at: i64,
    pub table_status: String,
    pub billing_mode: Option<String>,
    pub provisioned_throughput: Option<String>,
    pub sse_specification: Option<String>,
    pub table_class: Option<String>,
    pub deletion_protection_enabled: bool,
    pub on_demand_throughput: Option<String>,
    /// Stable per-table identifier assigned at create time (#55). `None` only
    /// for rows that predate the v8 migration's backfill.
    pub table_id: Option<String>,
    /// Vector index definitions as request-shaped JSON, following the
    /// `gsi_definitions` convention. `None` when the table has none.
    pub vector_index_definitions: Option<String>,
    /// The SQLite table the table's items are stored in. `None` means the
    /// table's own name, as every table created before schema version 13 is
    /// stored.
    pub physical_name: Option<String>,
    /// A JSON object from `{kind}:{index}` (`gsi`, `lsi` or `vector`) to the
    /// SQLite table that index is stored in. For a row with no
    /// `physical_name`, `None` or an index the object leaves out means
    /// `{table}::{kind}::{index}`, as every index created before schema
    /// version 13 is stored. A row with a `physical_name` records every one of
    /// its indexes. Read both through [`Self::data_table`] and
    /// [`Self::index_table`].
    pub index_tables: Option<String>,
}

impl TableMetadata {
    /// The SQLite table this table's items are stored in.
    pub fn data_table(&self) -> crate::storage_backend::DataTable<'_> {
        crate::storage_backend::names::data_table(&self.table_name, self.physical_name.as_deref())
    }

    /// The SQLite table this table's `kind` index `index` is stored in. An
    /// error when the row records names for its tables but none for this
    /// index, which only a damaged row can do.
    pub fn index_table(
        &self,
        kind: crate::storage_backend::IndexKind,
        index: &str,
    ) -> crate::errors::Result<crate::storage_backend::IndexTable<'_>> {
        crate::storage_backend::names::index_table(
            &self.table_name,
            self.physical_name.as_deref(),
            self.index_tables.as_deref(),
            kind,
            index,
        )
    }
}

/// Map a row from the _tables SELECT to a TableMetadata struct.
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
fn row_to_metadata(row: &rusqlite::Row) -> rusqlite::Result<TableMetadata> {
    Ok(TableMetadata {
        table_name: row.get(0)?,
        key_schema: row.get(1)?,
        attribute_definitions: row.get(2)?,
        gsi_definitions: row.get(3)?,
        lsi_definitions: row.get(4)?,
        stream_enabled: row.get::<_, i32>(5)? != 0,
        stream_view_type: row.get(6)?,
        stream_label: row.get(7)?,
        ttl_attribute: row.get(8)?,
        ttl_enabled: row.get::<_, i32>(9)? != 0,
        created_at: row.get(10)?,
        table_status: row.get(11)?,
        billing_mode: row.get(12)?,
        provisioned_throughput: row.get(13)?,
        sse_specification: row.get(14)?,
        table_class: row.get(15)?,
        deletion_protection_enabled: row.get::<_, i32>(16).unwrap_or(0) != 0,
        on_demand_throughput: row.get(17)?,
        table_id: row.get(18)?,
        vector_index_definitions: row.get(19)?,
        physical_name: row.get(20)?,
        index_tables: row.get(21)?,
    })
}

/// How long a backup waits between attempts on a database another
/// connection has busy or locked, and after the copy starts over.
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
const BACKUP_LOCK_PAUSE: std::time::Duration = std::time::Duration::from_millis(10);

/// How long a backup keeps retrying a busy or locked database before giving
/// up, by the clock: the same patience as an open connection's busy timeout,
/// [`REQUEST_BUSY_TIMEOUT`]. Tests use it unchanged, so a test that waits out
/// a brief lock has a wide margin on a slow machine.
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
const BACKUP_LOCK_PATIENCE: std::time::Duration = REQUEST_BUSY_TIMEOUT;

/// How many times a backup starts over, because another connection changed
/// the database being copied, before it gives up.
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
const BACKUP_RESTART_LIMIT: u32 = 50;

/// What one backup step reported, as far as [`BackupWatch`] cares.
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
#[derive(Clone, Copy, Debug, PartialEq)]
enum BackupStep {
    Done,
    /// Pages copied and more to go; `remaining` is what's left to copy.
    More {
        remaining: i32,
    },
    /// The database was busy or locked.
    Busy,
}

/// What [`run_backup`] does next.
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
#[derive(Clone, Copy, Debug, PartialEq)]
enum BackupNext {
    Finish,
    Step,
    Pause,
    GiveUpLocked,
    GiveUpRestarting,
}

/// The bookkeeping behind [`run_backup`]: how long the database has been
/// busy, by the clock, and how often the copy has started over.
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
#[derive(Default)]
struct BackupWatch {
    busy_since: Option<std::time::Instant>,
    last_remaining: Option<i32>,
    restarts: u32,
}

#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
impl BackupWatch {
    /// Decide what follows a step that started at `started` and ended at `now`.
    ///
    /// A busy spell is timed from the start of the first step that found the
    /// database busy, so the time SQLite's own busy handler spends inside that
    /// step counts towards the patience. Progress ends the spell. A copy whose
    /// remaining page count doesn't fall has started over, which SQLite does
    /// when another connection changes the database being copied: the pages it
    /// copies again leave the same count remaining as the step before, or more
    /// if the database grew. A restart pauses before the next step, so a short
    /// burst of writes to the source doesn't use the limit up at once.
    fn observe(
        &mut self,
        step: BackupStep,
        started: std::time::Instant,
        now: std::time::Instant,
        patience: std::time::Duration,
    ) -> BackupNext {
        match step {
            BackupStep::Done => BackupNext::Finish,
            BackupStep::More { remaining } => {
                self.busy_since = None;
                let restarted = self.last_remaining.is_some_and(|last| remaining >= last);
                self.last_remaining = Some(remaining);
                if !restarted {
                    return BackupNext::Step;
                }
                self.restarts += 1;
                if self.restarts > BACKUP_RESTART_LIMIT {
                    BackupNext::GiveUpRestarting
                } else {
                    BackupNext::Pause
                }
            }
            BackupStep::Busy => {
                let since = *self.busy_since.get_or_insert(started);
                if now.saturating_duration_since(since) >= patience {
                    BackupNext::GiveUpLocked
                } else {
                    BackupNext::Pause
                }
            }
        }
    }
}

/// Copy every remaining page through `backup`.
///
/// Steps run back to back while they make progress. A busy or locked database
/// is retried every [`BACKUP_LOCK_PAUSE`] until it has been busy for
/// [`BACKUP_LOCK_PATIENCE`] by the clock, then reported as locked. A step can
/// overrun that by a busy-timeout wait of its own inside SQLite, on each
/// database it found locked. A copy that keeps starting over because the
/// database being copied keeps changing waits the same pause after each
/// restart and gives up after [`BACKUP_RESTART_LIMIT`] of them.
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
fn run_backup(backup: &rusqlite::backup::Backup<'_, '_>) -> Result<()> {
    let mut watch = BackupWatch::default();
    loop {
        let started = std::time::Instant::now();
        let step = backup_step(backup)?;
        match watch.observe(
            step,
            started,
            std::time::Instant::now(),
            BACKUP_LOCK_PATIENCE,
        ) {
            BackupNext::Finish => return Ok(()),
            BackupNext::Step => {}
            BackupNext::Pause => std::thread::sleep(BACKUP_LOCK_PAUSE),
            BackupNext::GiveUpLocked => {
                return Err(rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY),
                    Some("database is locked".to_string()),
                )
                .into());
            }
            BackupNext::GiveUpRestarting => {
                return Err(rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY),
                    Some(format!(
                        "the database being copied kept changing; gave up after {BACKUP_RESTART_LIMIT} restarts"
                    )),
                )
                .into());
            }
        }
    }
}

/// Copy the next hundred pages through `backup` and say what happened.
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
fn backup_step(backup: &rusqlite::backup::Backup<'_, '_>) -> Result<BackupStep> {
    use rusqlite::backup::StepResult;
    Ok(match backup.step(100)? {
        StepResult::Done => BackupStep::Done,
        StepResult::More => BackupStep::More {
            remaining: backup.progress().remaining,
        },
        // Busy, Locked and any later variant: wait and retry, within limits.
        _ => BackupStep::Busy,
    })
}

/// Refuse a restore source that holds no Dynoxide metadata.
///
/// An empty or zero-byte file, `:memory:` or another program's database
/// opens without complaint, and restoring one would replace this database
/// with an empty one.
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
fn ensure_snapshot(source: &Connection) -> Result<()> {
    if table_exists(source, "_tables")? {
        Ok(())
    } else {
        Err(DynoxideError::ValidationException(
            "not a Dynoxide snapshot: it has no table metadata".to_string(),
        ))
    }
}

/// Whether the database at `conn` holds a table called `name`.
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
fn table_exists(conn: &Connection, name: &str) -> Result<bool> {
    Ok(conn.query_row(sql_builders::TABLE_EXISTS, [name], |row| row.get(0))?)
}

/// Whether `err` is SQLite reporting that a data or index table isn't there.
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
fn is_missing_table(err: &rusqlite::Error) -> bool {
    let rusqlite::Error::SqliteFailure(_, Some(message)) = err else {
        return false;
    };
    crate::storage_backend::error::missing_table(message).is_some()
}

/// Whether `err` is SQLite reporting that the stream history table isn't
/// there, as on a file below schema version 14 opened read-only.
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
fn is_stream_history_missing(err: &rusqlite::Error) -> bool {
    matches!(err, rusqlite::Error::SqliteFailure(_, Some(message))
        if message == sql_builders::STREAM_HISTORY_MISSING)
}

/// Refuse a database a newer build wrote, reading it and nothing more: a
/// version it records must be one this build knows. An open and a restore
/// check this before they write anything, so a refused file, or a refused
/// snapshot and the database it would have replaced, is left as it was.
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
fn refuse_newer_schema(conn: &Connection) -> Result<()> {
    use rusqlite::OptionalExtension;
    if !table_exists(conn, "_config")? {
        return Ok(());
    }
    let value: Option<String> = conn
        .query_row(sql_builders::GET_SCHEMA_VERSION, [], |row| row.get(0))
        .optional()?;
    crate::storage_backend::schema::accept_recorded(value.as_deref())
        .map(|_| ())
        .map_err(DynoxideError::InternalServerError)
}

#[cfg(all(test, any(feature = "native-sqlite", feature = "_has-encryption")))]
mod tests {
    use super::*;

    fn test_storage() -> Storage {
        Storage::memory().expect("Failed to create in-memory storage")
    }

    #[test]
    fn test_initialize_creates_metadata_tables() {
        let storage = test_storage();
        // _config and _tables should exist
        let version: String = storage
            .conn()
            .query_row(
                "SELECT value FROM _config WHERE key = 'schema_version'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(version, SCHEMA_VERSION.to_string());
    }

    #[test]
    fn test_migrate_v6_to_v7_adds_on_demand_throughput_column() {
        // Issue #44: the on_demand_throughput column must be added to existing
        // on-disk databases through the versioned migration chain, not just the
        // fresh CREATE: otherwise DescribeTable on a pre-existing table errors.
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let path = tmp.path().to_str().unwrap().to_string();

        // Build a v6-shape database by hand: _tables without on_demand_throughput,
        // schema_version pinned at 6, and one pre-existing table row.
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE _config (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                 CREATE TABLE _tables (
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
                    deletion_protection_enabled INTEGER DEFAULT 0
                 );",
            )
            .unwrap();
            conn.execute(
                "INSERT INTO _config (key, value) VALUES ('schema_version', '6')",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO _tables (table_name, key_schema, attribute_definitions, created_at) \
                 VALUES ('LegacyTable', ?1, ?2, 0)",
                params![
                    r#"[{"AttributeName":"pk","KeyType":"HASH"}]"#,
                    r#"[{"AttributeName":"pk","AttributeType":"S"}]"#,
                ],
            )
            .unwrap();
        }

        // Reopening runs the migration chain; v6 -> v7 adds the column, and the
        // chain continues to the current SCHEMA_VERSION.
        let storage = Storage::new(&path).unwrap();
        let version: String = storage
            .conn()
            .query_row(
                "SELECT value FROM _config WHERE key = 'schema_version'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(version, SCHEMA_VERSION.to_string());

        // The pre-existing row survives and reads back through row_to_metadata,
        // with the new column present and NULL.
        let meta = storage.get_table_metadata("LegacyTable").unwrap().unwrap();
        assert_eq!(meta.table_name, "LegacyTable");
        assert!(meta.on_demand_throughput.is_none());

        // A bare SELECT of the new column would error if the ALTER had not run.
        let col: Option<String> = storage
            .conn()
            .query_row(
                "SELECT on_demand_throughput FROM _tables WHERE table_name = 'LegacyTable'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(col.is_none());
    }

    /// A database with only `_config`, recording `version` as given.
    fn database_recording(path: &str, version: &str) {
        let conn = Connection::open(path).unwrap();
        conn.execute_batch("CREATE TABLE _config (key TEXT PRIMARY KEY, value TEXT NOT NULL);")
            .unwrap();
        conn.execute(
            "INSERT INTO _config (key, value) VALUES ('schema_version', ?1)",
            [version],
        )
        .unwrap();
    }

    #[test]
    fn a_recorded_version_that_isnt_one_this_build_reads_is_refused_untouched() {
        for (version, says) in [
            (
                "99999999999",
                "written by a newer version of Dynoxide (schema version 99999999999;",
            ),
            ("-1", "can't read (\"-1\")"),
            ("eleven", "can't read (\"eleven\")"),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("db").to_str().unwrap().to_string();
            database_recording(&path, version);
            let before = std::fs::read(&path).unwrap();
            let Err(err) = Storage::new(&path) else {
                panic!("{version} opened");
            };
            assert!(err.to_string().contains(says), "{version}: {err}");
            assert!(
                err.to_string().contains("The file has not been changed."),
                "{version}: {err}"
            );
            assert!(
                std::fs::read(&path).unwrap() == before,
                "{version} changed the file"
            );
        }
    }

    /// A version 1 database made by hand: `_config`, a `_tables` without the
    /// columns later versions add, and a `_stream_records` without
    /// `user_identity` and `event_id`. Each of `tables` is listed with the GSI
    /// and LSI definitions given; no data or index table is made for it.
    fn version_1_database(path: &str, tables: &[(&str, Option<&str>, Option<&str>)]) {
        let conn = Connection::open(path).unwrap();
        conn.execute_batch(
            "CREATE TABLE _config (key TEXT PRIMARY KEY, value TEXT NOT NULL);
             INSERT INTO _config (key, value) VALUES ('schema_version', '1');
             CREATE TABLE _tables (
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
                provisioned_throughput TEXT
             );
             CREATE TABLE _stream_records (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                table_name TEXT NOT NULL,
                event_name TEXT NOT NULL,
                keys_json TEXT NOT NULL,
                new_image TEXT,
                old_image TEXT,
                sequence_number TEXT NOT NULL,
                shard_id TEXT NOT NULL,
                created_at INTEGER NOT NULL
             );",
        )
        .unwrap();
        for (name, gsis, lsis) in tables {
            conn.execute(
                "INSERT INTO _tables (table_name, key_schema, attribute_definitions, \
                 gsi_definitions, lsi_definitions, created_at) VALUES (?1, ?2, ?3, ?4, ?5, 0)",
                params![
                    name,
                    r#"[{"AttributeName":"pk","KeyType":"HASH"}]"#,
                    r#"[{"AttributeName":"pk","AttributeType":"S"}]"#,
                    gsis,
                    lsis,
                ],
            )
            .unwrap();
        }
    }

    fn recorded(path: &str) -> String {
        Connection::open(path)
            .unwrap()
            .query_row(sql_builders::GET_SCHEMA_VERSION, [], |r| r.get(0))
            .unwrap()
    }

    fn has_column(path: &str, table: &str, column: &str) -> bool {
        Connection::open(path)
            .unwrap()
            .query_row(
                "SELECT EXISTS (SELECT 1 FROM pragma_table_info(?1) WHERE name = ?2)",
                [table, column],
                |r| r.get(0),
            )
            .unwrap()
    }

    #[test]
    fn a_schema_change_that_fails_fails_the_open_and_records_nothing() {
        // With no tables listed, the countdown's first change is the
        // `user_identity` ALTER the metadata step makes, the second version 2
        // to 3's, and the next three version 3 to 4's.
        for (successes, version) in [(0, "1"), (1, "2"), (2, "3"), (4, "3")] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("db").to_str().unwrap().to_string();
            version_1_database(&path, &[]);
            let Err(err) = open_with_hook(&path, Some(successes), None) else {
                panic!("opened with schema change {successes} failing");
            };
            assert!(
                err.to_string()
                    .contains("no such function: injected_schema_change_failure"),
                "{err}"
            );
            assert_eq!(recorded(&path), version, "schema change {successes}");
            // Version 3 to 4 added its first two columns before its third
            // failed, and they went with the step's transaction.
            if successes == 4 {
                assert!(!has_column(&path, "_tables", "sse_specification"));
                assert!(!has_column(&path, "_tables", "table_class"));
            }
        }
    }

    /// The step to schema version 18 adds a column and then an index in one
    /// transaction with the version it records, so an open stopped at either
    /// change leaves the file as it was, and the next open takes the step.
    #[test]
    fn a_stopped_stream_record_order_step_leaves_the_file_as_it_was() {
        use crate::actions::stream_record_order_tests::{
            BEFORE, file_before_the_step, index_and_column, recorded,
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db").to_str().unwrap().to_string();
        file_before_the_step(&path);
        let pristine = dir.path().join("pristine.db");
        std::fs::copy(&path, &pristine).unwrap();

        // Stop the open at each schema change in turn, until there is none
        // left to stop it at.
        let mut stopped = 0;
        loop {
            for suffix in ["", "-wal", "-shm"] {
                let _ = std::fs::remove_file(format!("{path}{suffix}"));
            }
            std::fs::copy(&pristine, &path).unwrap();
            match open_with_hook(&path, Some(stopped), None) {
                Ok(storage) => {
                    drop(storage);
                    break;
                }
                Err(err) => {
                    assert!(
                        err.to_string()
                            .contains("no such function: injected_schema_change_failure"),
                        "{err}"
                    );
                    assert_eq!(recorded(&path), BEFORE.to_string(), "stopped at {stopped}");
                    assert_eq!(
                        index_and_column(&path),
                        (false, false),
                        "stopped at {stopped}"
                    );
                }
            }
            stopped += 1;
            assert!(stopped < 20, "the open never finished");
        }
        assert_eq!(recorded(&path), SCHEMA_VERSION.to_string());
        assert_eq!(index_and_column(&path), (true, true));

        // An open of the file the step has taken makes two schema changes
        // fewer, so the stops above included the column and the index.
        let mut up_to_date = 0;
        while open_with_hook(&path, Some(up_to_date), None).is_err() {
            up_to_date += 1;
            assert!(up_to_date < 20, "the open never finished");
        }
        assert_eq!(stopped, up_to_date + 2);
    }

    #[test]
    fn a_failed_index_creation_fails_the_open_at_version_4() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db").to_str().unwrap().to_string();
        version_1_database(&path, &[("T", Some(r#"[{"IndexName":"byX"}]"#), None)]);
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                r#"CREATE TABLE "T" (pk TEXT, sk TEXT, item_json TEXT);
                   CREATE TABLE "T::gsi::byX" (table_pk TEXT, table_sk TEXT);"#,
            )
            .unwrap();
        }
        // user_identity, cached_at on T, tags and three for version 4 come
        // first; the seventh change is the index.
        let Err(err) = open_with_hook(&path, Some(6), None) else {
            panic!("opened");
        };
        assert!(
            err.to_string()
                .contains("no such function: injected_schema_change_failure"),
            "{err}"
        );
        assert_eq!(recorded(&path), "4");
    }

    #[test]
    fn a_table_an_interrupted_create_or_delete_left_listed_still_migrates() {
        // CreateTable lists a table before making its tables, and DeleteTable
        // drops them before unlisting it, neither in a transaction, so a file
        // can list a table, or index, whose table is gone.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db").to_str().unwrap().to_string();
        version_1_database(
            &path,
            &[(
                "Gone",
                Some(
                    r#"[{"IndexName":"byX","KeySchema":[{"AttributeName":"x","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}]"#,
                ),
                Some(
                    r#"[{"IndexName":"byY","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"y","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}]"#,
                ),
            )],
        );
        Storage::new(&path).unwrap();
        assert_eq!(recorded(&path), SCHEMA_VERSION.to_string());
    }

    #[test]
    fn an_orphaned_table_with_a_multi_attribute_gsi_still_migrates() {
        // The rebuild of multi-attribute GSIs, at version 10, reads each
        // listed table's items; a listed table whose data table is gone is
        // left alone.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db").to_str().unwrap().to_string();
        version_1_database(
            &path,
            &[(
                "Gone",
                Some(
                    r#"[{"IndexName":"byAB","KeySchema":[{"AttributeName":"a","KeyType":"HASH"},{"AttributeName":"b","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}]"#,
                ),
                None,
            )],
        );
        Storage::new(&path).unwrap();
        assert_eq!(recorded(&path), SCHEMA_VERSION.to_string());
    }

    #[test]
    fn an_orphaned_table_with_a_vector_index_still_migrates() {
        // The recount of vector index sizes, at version 11, reads each listed
        // table's items in the same way.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db").to_str().unwrap().to_string();
        drop(Storage::new(&path).unwrap());
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute(
                "INSERT INTO _tables (table_name, key_schema, attribute_definitions, \
                 vector_index_definitions, created_at) VALUES ('Gone', ?1, ?2, ?3, 0)",
                params![
                    r#"[{"AttributeName":"pk","KeyType":"HASH"}]"#,
                    r#"[{"AttributeName":"pk","AttributeType":"S"}]"#,
                    r#"[{"IndexName":"byV","VectorAttribute":{"AttributeName":"v","AttributeType":"VECTOR"},"Projection":{"ProjectionType":"ALL"},"Dimensions":3,"DistanceFunction":"COSINE"}]"#,
                ],
            )
            .unwrap();
            conn.execute(
                "UPDATE _config SET value = '10' WHERE key = 'schema_version'",
                [],
            )
            .unwrap();
        }
        Storage::new(&path).unwrap();
        assert_eq!(recorded(&path), SCHEMA_VERSION.to_string());
    }

    #[test]
    fn an_old_step_on_a_database_at_this_version_changes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db").to_str().unwrap().to_string();
        let storage = Storage::new(&path).unwrap();
        // A second process that read version 2 earlier would run this step.
        storage
            .native_step(3, |storage| {
                storage
                    .conn
                    .execute_batch("CREATE TABLE ran_the_step (x)")?;
                Ok(())
            })
            .unwrap();
        assert_eq!(recorded(&path), SCHEMA_VERSION.to_string());
        assert!(!table_exists(&storage.conn, "ran_the_step").unwrap());
    }

    #[test]
    fn two_opens_of_one_old_file_both_end_at_this_version() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db").to_str().unwrap().to_string();
        version_1_database(&path, &[]);
        // Every build switches a file to WAL as it opens it, and the mode
        // stays with the file.
        in_wal_mode(&path);
        let opens: Vec<_> = (0..2)
            .map(|_| {
                let path = path.clone();
                std::thread::spawn(move || Storage::new(&path).map(|_| ()))
            })
            .collect();
        for open in opens {
            open.join().unwrap().unwrap();
        }
        assert_eq!(recorded(&path), SCHEMA_VERSION.to_string());
    }

    fn in_wal_mode(path: &str) {
        Connection::open(path)
            .unwrap()
            .pragma_update(None, "journal_mode", "WAL")
            .unwrap();
    }

    /// Open one file from two threads released together, `runs` times, each
    /// time at a new path that `prepare` is given first. Returns how many runs
    /// had an open fail, and the first error seen. Each open that succeeds
    /// must leave the file in WAL mode at this build's version.
    fn racing_opens(
        runs: usize,
        prepare: impl Fn(&str),
        open: fn(&str) -> Result<Storage>,
    ) -> (usize, Option<String>) {
        let mut failed = 0;
        let mut first = None;
        for _ in 0..runs {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("db").to_str().unwrap().to_string();
            prepare(&path);
            let start = Arc::new(std::sync::Barrier::new(2));
            let opens: Vec<_> = (0..2)
                .map(|_| {
                    let (path, start) = (path.clone(), Arc::clone(&start));
                    std::thread::spawn(move || {
                        start.wait();
                        let storage = open(&path).map_err(|e| e.to_string())?;
                        let mode: String = storage
                            .conn
                            .query_row("PRAGMA journal_mode", [], |r| r.get(0))
                            .unwrap();
                        assert_eq!(mode, "wal");
                        assert_eq!(
                            storage.recorded_schema_version().unwrap(),
                            Some(SCHEMA_VERSION)
                        );
                        Ok::<(), String>(())
                    })
                })
                .collect();
            let errors: Vec<String> = opens
                .into_iter()
                .filter_map(|open| open.join().unwrap().err())
                .collect();
            if !errors.is_empty() {
                failed += 1;
                first.get_or_insert_with(|| errors[0].clone());
            }
        }
        (failed, first)
    }

    #[test]
    fn two_opens_of_a_new_file_at_once_both_succeed() {
        // Both find no file and both switch the new one to WAL, which SQLite
        // fails at once with SQLITE_BUSY for one of them unless that open
        // tries again. Unfixed, about one run in eight fails, so 200 runs
        // that all pass leave the chance of a missed failure below 1 in 10^11.
        // The metadata tables are created under the same race.
        let (failed, first) = racing_opens(200, |_| {}, Storage::new);
        assert_eq!(failed, 0, "{failed} of 200 runs failed, first: {first:?}");
    }

    #[test]
    fn two_opens_at_once_of_an_old_file_not_in_wal_mode_both_succeed() {
        // A version 1 file in the default rollback journal mode, so both opens
        // switch it to WAL and then race through every migration step.
        // Unfixed, about one run in four fails.
        let (failed, first) = racing_opens(100, |path| version_1_database(path, &[]), Storage::new);
        assert_eq!(failed, 0, "{failed} of 100 runs failed, first: {first:?}");
    }

    #[cfg(feature = "_has-encryption")]
    #[test]
    fn two_encrypted_opens_of_a_new_file_at_once_both_succeed() {
        const KEY: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";
        let (failed, first) = racing_opens(200, |_| {}, |path| Storage::new_encrypted(path, KEY));
        assert_eq!(failed, 0, "{failed} of 200 runs failed, first: {first:?}");
    }

    /// A connection to `path` with the given busy timeout, not yet initialised.
    fn unopened_storage(path: &str, busy_timeout: std::time::Duration) -> Storage {
        let conn = Connection::open(path).unwrap();
        conn.busy_timeout(busy_timeout).unwrap();
        Storage {
            conn,
            metadata_cache: RefCell::new(HashMap::new()),
            metadata_version: Cell::new(None),
            no_other_connection: false,
            physical_name_columns: Cell::new(false),
            columns_added_in_transaction: Cell::new(false),
            gsi_insert_fault: RefCell::new(None),
            item_size_fault: RefCell::new(None),
            schema_change_fault: RefCell::new(None),
            index_copy_fault: RefCell::new(None),
            open_hook: RefCell::new(None),
            clock: Arc::new(SystemClock),
            journal_time: JournalTime::new(),
        }
    }

    /// A file in the rollback journal mode with one table, `t`.
    fn rollback_mode_file() -> (tempfile::TempDir, String) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db").to_str().unwrap().to_string();
        Connection::open(&path)
            .unwrap()
            .execute_batch("CREATE TABLE t (v)")
            .unwrap();
        (dir, path)
    }

    fn is_busy(err: &DynoxideError) -> bool {
        matches!(err, DynoxideError::SqliteError(e)
            if e.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy))
    }

    const SWITCH_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);
    /// How far past its busy timeout a switch to WAL may give up: a share of
    /// the timeout, so the room on either side of the bound grows with it.
    const SWITCH_MARGIN: std::time::Duration =
        SWITCH_TIMEOUT.saturating_mul(7).checked_div(20).unwrap();

    #[test]
    fn a_switch_to_wal_gives_up_within_its_timeout_when_the_lock_changes_hands() {
        // Another connection holds the write lock, which fails each try at
        // once, then most of the way through the timeout takes the exclusive
        // lock and keeps it, so the next try waits in the busy handler. That
        // wait must end at the switch's deadline, not a whole timeout later.
        // Here it gave up after 2.04 to 2.07 s; with each try free to wait a
        // whole timeout, after 3.49 to 3.54 s. The bound is 2.7 s.
        let (_dir, path) = rollback_mode_file();
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let (exclusive_tx, exclusive_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let other = path.clone();
        let holder = std::thread::spawn(move || {
            let conn = Connection::open(&other).unwrap();
            conn.busy_timeout(std::time::Duration::from_secs(10))
                .unwrap();
            // Keep every lock taken until the connection closes.
            conn.execute_batch(
                "PRAGMA locking_mode = EXCLUSIVE; BEGIN IMMEDIATE; INSERT INTO t VALUES (1);",
            )
            .unwrap();
            ready_tx.send(()).unwrap();
            std::thread::sleep(SWITCH_TIMEOUT * 7 / 10);
            conn.execute_batch("COMMIT").unwrap();
            exclusive_tx.send(()).unwrap();
            let _ = release_rx.recv_timeout(std::time::Duration::from_secs(10));
        });
        ready_rx.recv().unwrap();
        let storage = unopened_storage(&path, SWITCH_TIMEOUT);
        let started = std::time::Instant::now();
        let result = storage.switch_to_wal();
        let took = started.elapsed();
        let lock_changed_hands = exclusive_rx.try_recv().is_ok();
        release_tx.send(()).unwrap();
        holder.join().unwrap();

        let err = result.expect_err("switched");
        assert!(is_busy(&err), "{err:?}");
        assert!(lock_changed_hands);
        assert!(
            took < SWITCH_TIMEOUT + SWITCH_MARGIN,
            "gave up after {took:?}"
        );
        assert_eq!(busy_timeout_ms(&storage.conn), 2000);
    }

    #[test]
    fn a_switch_to_wal_against_a_lock_held_throughout_gives_up_at_its_deadline() {
        // Every try fails at once, so the switch keeps trying until its
        // deadline. Here it gave up after 2.00 s.
        let (_dir, path) = rollback_mode_file();
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let other = path.clone();
        let holder = std::thread::spawn(move || {
            let conn = Connection::open(&other).unwrap();
            conn.execute_batch("BEGIN IMMEDIATE; INSERT INTO t VALUES (1);")
                .unwrap();
            ready_tx.send(()).unwrap();
            let _ = release_rx.recv_timeout(std::time::Duration::from_secs(10));
        });
        ready_rx.recv().unwrap();
        let storage = unopened_storage(&path, SWITCH_TIMEOUT);
        let started = std::time::Instant::now();
        let result = storage.switch_to_wal();
        let took = started.elapsed();
        release_tx.send(()).unwrap();
        holder.join().unwrap();

        let err = result.expect_err("switched");
        assert!(is_busy(&err), "{err:?}");
        assert!(took >= SWITCH_TIMEOUT, "gave up after {took:?}");
        assert!(
            took < SWITCH_TIMEOUT + SWITCH_MARGIN,
            "gave up after {took:?}"
        );
        assert_eq!(busy_timeout_ms(&storage.conn), 2000);
    }

    #[test]
    fn a_switch_to_wal_that_succeeds_after_retrying_restores_the_busy_timeout() {
        // Another connection holds the write lock for a while and then lets
        // it go, so the switch is tried again until it succeeds.
        let (_dir, path) = rollback_mode_file();
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let (released_tx, released_rx) = std::sync::mpsc::channel();
        let other = path.clone();
        let holder = std::thread::spawn(move || {
            let conn = Connection::open(&other).unwrap();
            conn.execute_batch("BEGIN IMMEDIATE; INSERT INTO t VALUES (1);")
                .unwrap();
            ready_tx.send(()).unwrap();
            std::thread::sleep(std::time::Duration::from_millis(300));
            released_tx.send(()).unwrap();
            conn.execute_batch("ROLLBACK").unwrap();
        });
        ready_rx.recv().unwrap();
        let storage = unopened_storage(&path, SWITCH_TIMEOUT);
        storage.switch_to_wal().unwrap();
        let waited_for_the_lock = released_rx.try_recv().is_ok();
        holder.join().unwrap();

        assert!(waited_for_the_lock);
        let mode: String = storage
            .conn
            .query_row("PRAGMA journal_mode", [], |r| r.get(0))
            .unwrap();
        assert_eq!(mode, "wal");
        assert_eq!(busy_timeout_ms(&storage.conn), 2000);
    }

    #[test]
    fn a_switch_to_wal_that_fails_for_another_reason_restores_the_busy_timeout() {
        // SQLite refuses the switch inside a transaction, with an error that
        // is not a busy one, so it is returned at once.
        let (_dir, path) = rollback_mode_file();
        let storage = unopened_storage(&path, SWITCH_TIMEOUT);
        storage.conn.execute_batch("BEGIN").unwrap();
        let err = storage.switch_to_wal().expect_err("switched");
        assert!(!is_busy(&err), "{err:?}");
        assert_eq!(busy_timeout_ms(&storage.conn), 2000);
    }

    /// Set for a copy of this test binary run by
    /// `two_processes_opening_one_file_at_once_both_succeed`: the file to open.
    const CHILD_OPEN_PATH: &str = "DYNOXIDE_TEST_CHILD_OPEN_PATH";
    /// The file the child creates once it is ready to open.
    const CHILD_READY_PATH: &str = "DYNOXIDE_TEST_CHILD_READY_PATH";
    /// The file whose creation releases the child to open.
    const CHILD_RELEASE_PATH: &str = "DYNOXIDE_TEST_CHILD_RELEASE_PATH";

    /// The open each child process makes. Does nothing in a normal run.
    #[test]
    fn open_on_release_in_a_child_process() {
        let (Ok(path), Ok(ready), Ok(release)) = (
            std::env::var(CHILD_OPEN_PATH),
            std::env::var(CHILD_READY_PATH),
            std::env::var(CHILD_RELEASE_PATH),
        ) else {
            return;
        };
        let release = std::path::Path::new(&release);
        let give_up = std::time::Instant::now() + std::time::Duration::from_secs(30);
        std::fs::write(ready, "").unwrap();
        while !release.exists() {
            assert!(std::time::Instant::now() < give_up, "never released");
            std::hint::spin_loop();
        }
        Storage::new(&path).unwrap();
    }

    /// Child processes that are killed and reaped if the test panics before
    /// it has waited for them.
    struct Children(Vec<std::process::Child>);

    impl Drop for Children {
        fn drop(&mut self) {
            for child in &mut self.0 {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
    }

    /// Start two copies of this test binary, each opening `path` with
    /// `Storage::new`, release both together once both are ready, and return
    /// the stdout of each that failed. `dir` holds the files they signal by.
    fn two_child_opens_at_once(dir: &std::path::Path, path: &str) -> Vec<String> {
        let exe = std::env::current_exe().unwrap();
        let release = dir.join("release");
        let ready: Vec<_> = (0..2).map(|i| dir.join(format!("ready-{i}"))).collect();
        // The guard owns each child as soon as it is spawned, so one that
        // fails to spawn leaves none behind.
        let mut children = Children(Vec::new());
        for ready in &ready {
            children.0.push(
                std::process::Command::new(&exe)
                    .args([
                        "--exact",
                        "storage::tests::open_on_release_in_a_child_process",
                    ])
                    .env(CHILD_OPEN_PATH, path)
                    .env(CHILD_READY_PATH, ready)
                    .env(CHILD_RELEASE_PATH, &release)
                    .stdout(std::process::Stdio::piped())
                    .stderr(std::process::Stdio::piped())
                    .spawn()
                    .unwrap(),
            );
        }
        let give_up = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while !ready.iter().all(|ready| ready.exists()) {
            // A child that exits before it is ready was filtered out or
            // failed to start.
            for child in &mut children.0 {
                assert!(child.try_wait().unwrap().is_none(), "a child exited early");
            }
            assert!(
                std::time::Instant::now() < give_up,
                "a child never got ready"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        std::fs::write(&release, "").unwrap();
        // Wait for both before looking at either.
        let outputs: Vec<_> = children
            .0
            .drain(..)
            .map(|child| child.wait_with_output())
            .collect();
        let mut failed = Vec::new();
        for output in outputs {
            let output = output.unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout).to_string();
            // A child whose filter matched nothing would pass too.
            assert!(stdout.contains("running 1 test"), "{stdout}");
            if !output.status.success() {
                failed.push(stdout);
            }
        }
        failed
    }

    #[test]
    fn two_processes_opening_one_file_at_once_both_succeed() {
        // Each run starts two copies of this test binary. Each says when it is
        // ready, and once both are, both are released to open the file
        // together, alternating a new file and an old one not in WAL mode.
        // Unfixed, 187 of 500 runs failed, and never fewer than 31 in 100, so
        // 50 runs that all pass leave the chance of a missed failure below 1
        // in 10^8.
        let runs = 50;
        let mut failed = Vec::new();
        let mut failed_runs = 0;
        for run in 0..runs {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("db").to_str().unwrap().to_string();
            if run % 2 == 1 {
                version_1_database(&path, &[]);
            }
            let failures = two_child_opens_at_once(dir.path(), &path);
            if !failures.is_empty() {
                failed_runs += 1;
            }
            if failures.len() < 2 {
                assert_eq!(recorded(&path), SCHEMA_VERSION.to_string());
            }
            failed.extend(failures.into_iter().map(|out| format!("run {run}: {out}")));
        }
        assert!(
            failed.is_empty(),
            "{failed_runs} of {runs} runs failed ({} opens), first: {}",
            failed.len(),
            failed[0]
        );
    }

    /// Two processes open one schema version 12 file at the same moment, in
    /// the rollback journal mode: one gives its damaged row a table of its own
    /// and records 13, and the other waits for it and finds the step done.
    #[test]
    fn two_processes_opening_one_schema_12_file_at_once_both_reach_13() {
        use crate::actions::pre_19_files::{
            OldTable, assert_physical_names_hold, contents, request, stored_names,
            write_pre_19_file,
        };
        let runs = 20;
        let mut failed = Vec::new();
        for run in 0..runs {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("db").to_str().unwrap().to_string();
            let items = (0..20)
                .map(|i| serde_json::json!({"pk": {"S": format!("k{i}")}}))
                .collect();
            write_pre_19_file(
                &path,
                12,
                &[
                    OldTable::new(request("Users", serde_json::json!({})), items),
                    OldTable::new(request("users", serde_json::json!({})), Vec::new()),
                ],
            );
            Connection::open(&path)
                .unwrap()
                .pragma_update(None, "journal_mode", "DELETE")
                .unwrap();
            let users = contents(&path)
                .into_iter()
                .find(|(name, _)| name == "Users")
                .unwrap();

            let failures = two_child_opens_at_once(dir.path(), &path);
            failed.extend(failures.into_iter().map(|out| format!("run {run}: {out}")));
            assert_eq!(recorded(&path), SCHEMA_VERSION.to_string(), "run {run}");
            assert_eq!(stored_names(&path, "Users"), (None, None), "run {run}");
            assert_eq!(
                stored_names(&path, "users").0,
                Some(sql_builders::encoded_table_name("users")),
                "run {run}"
            );
            assert_eq!(assert_physical_names_hold(&path), 2, "run {run}");
            assert!(contents(&path).contains(&users), "run {run}");
        }
        assert!(
            failed.is_empty(),
            "{} opens failed, first: {}",
            failed.len(),
            failed[0]
        );
    }

    #[test]
    fn a_step_another_process_holds_the_lock_for_reads_the_version_it_recorded() {
        // Another process takes the write lock just before this open's step to
        // version 4, brings the file up to this build's version, and commits.
        // The open waits for the lock, reads that version, and runs no more
        // steps. The countdown fails any schema change after the first two
        // (the metadata step's and version 2 to 3's), so a step that read the
        // version before it held the lock, and ran, would fail the open.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db").to_str().unwrap().to_string();
        version_1_database(&path, &[]);
        in_wal_mode(&path);
        let (locked_tx, locked_rx) = std::sync::mpsc::channel();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let other = path.clone();
        let hook: Box<dyn FnOnce() + Send> = Box::new(move || {
            std::thread::spawn(move || {
                let conn = Connection::open(&other).unwrap();
                conn.execute_batch("BEGIN IMMEDIATE").unwrap();
                locked_tx.send(()).unwrap();
                std::thread::sleep(std::time::Duration::from_millis(200));
                conn.execute(
                    "UPDATE _config SET value = ?1 WHERE key = 'schema_version'",
                    [SCHEMA_VERSION.to_string()],
                )
                .unwrap();
                conn.execute_batch("COMMIT").unwrap();
                done_tx.send(()).unwrap();
            });
            locked_rx.recv().unwrap();
        });
        open_with_hook(&path, Some(2), Some((OpenPoint::Step(4), hook))).unwrap();
        done_rx.recv().unwrap();
        assert_eq!(recorded(&path), SCHEMA_VERSION.to_string());
    }

    #[test]
    fn a_native_step_refuses_a_version_a_newer_build_recorded() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db").to_str().unwrap().to_string();
        let storage = Storage::new(&path).unwrap();
        record_elsewhere(&path, "999")();
        let err = storage
            .native_step(3, |_| panic!("the step ran"))
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("while this build was bringing it up to date"),
            "{err}"
        );
        assert_eq!(recorded(&path), "999");
    }

    /// Record `version` through a connection of its own, as another process
    /// would.
    fn record_elsewhere(path: &str, version: &'static str) -> Box<dyn FnOnce() + Send> {
        let path = path.to_string();
        Box::new(move || {
            Connection::open(&path)
                .unwrap()
                .execute(
                    "INSERT OR REPLACE INTO _config (key, value) VALUES ('schema_version', ?1)",
                    [version],
                )
                .unwrap();
        })
    }

    #[test]
    fn a_newer_build_writing_before_the_metadata_lock_is_refused_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db").to_str().unwrap().to_string();
        version_1_database(&path, &[]);
        let hook = (OpenPoint::MetadataLock, record_elsewhere(&path, "999"));
        let Err(err) = open_with_hook(&path, None, Some(hook)) else {
            panic!("opened");
        };
        assert!(err.to_string().contains("schema version 999;"), "{err}");
        assert_eq!(recorded(&path), "999");
        assert!(!has_column(&path, "_stream_records", "user_identity"));
        assert!(!has_column(&path, "_stream_records", "event_id"));
    }

    #[test]
    fn a_newer_build_writing_between_steps_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db").to_str().unwrap().to_string();
        version_1_database(&path, &[]);
        let hook = (OpenPoint::Step(5), record_elsewhere(&path, "999"));
        let Err(err) = open_with_hook(&path, None, Some(hook)) else {
            panic!("opened");
        };
        assert!(err.to_string().contains("schema version 999;"), "{err}");
        assert!(
            err.to_string()
                .contains("while this build was bringing it up to date"),
            "{err}"
        );
        assert_eq!(recorded(&path), "999");
    }

    #[test]
    fn a_refused_file_with_a_live_wal_is_left_as_it_was() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db").to_str().unwrap().to_string();
        let wal = format!("{path}-wal");
        {
            // A newer build's write that is still only in the `-wal`: its
            // connection closed without checkpointing.
            let conn = Connection::open(&path).unwrap();
            conn.pragma_update(None, "journal_mode", "WAL").unwrap();
            conn.execute_batch(
                "CREATE TABLE _config (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                 INSERT INTO _config (key, value) VALUES ('schema_version', '1');
                 PRAGMA wal_checkpoint(TRUNCATE);
                 PRAGMA wal_autocheckpoint = 0;",
            )
            .unwrap();
            conn.set_db_config(
                rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
                true,
            )
            .unwrap();
            conn.execute(
                "UPDATE _config SET value = '999' WHERE key = 'schema_version'",
                [],
            )
            .unwrap();
        }
        let before = std::fs::read(&path).unwrap();
        assert!(std::path::Path::new(&wal).exists());

        let Err(err) = Storage::new(&path) else {
            panic!("opened");
        };
        assert!(err.to_string().contains("schema version 999;"), "{err}");
        assert!(
            std::fs::read(&path).unwrap() == before,
            "the main file changed"
        );
        assert!(
            std::path::Path::new(&wal).exists(),
            "the -wal was checkpointed"
        );
    }

    #[test]
    fn an_accepted_open_still_checkpoints_as_it_closes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db").to_str().unwrap().to_string();
        drop(Storage::new(&path).unwrap());
        assert!(!std::path::Path::new(&format!("{path}-wal")).exists());
    }

    #[test]
    fn a_newer_build_writing_before_the_shared_steps_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db").to_str().unwrap().to_string();
        version_1_database(&path, &[]);
        let hook = (OpenPoint::SharedSteps, record_elsewhere(&path, "999"));
        let Err(err) = open_with_hook(&path, None, Some(hook)) else {
            panic!("opened");
        };
        assert!(err.to_string().contains("schema version 999;"), "{err}");
        assert!(
            err.to_string()
                .contains("while this build was bringing it up to date"),
            "{err}"
        );
        assert_eq!(recorded(&path), "999");
    }

    /// #55: the v7 -> v8 migration adds the `table_id` column and backfills any
    /// pre-existing table with a one-time random id, so a legacy table reports a
    /// stable TableId from then on.
    #[test]
    fn test_migrate_v7_to_v8_backfills_table_id() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let path = tmp.path().to_str().unwrap().to_string();

        // Build a v7-shape database by hand: _tables with on_demand_throughput
        // but no table_id, schema_version pinned at 7, one pre-existing row.
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE _config (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                 CREATE TABLE _tables (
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
                    on_demand_throughput TEXT
                 );",
            )
            .unwrap();
            conn.execute(
                "INSERT INTO _config (key, value) VALUES ('schema_version', '7')",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO _tables (table_name, key_schema, attribute_definitions, created_at) \
                 VALUES ('LegacyTable', ?1, ?2, 0)",
                params![
                    r#"[{"AttributeName":"pk","KeyType":"HASH"}]"#,
                    r#"[{"AttributeName":"pk","AttributeType":"S"}]"#,
                ],
            )
            .unwrap();
        }

        // Reopening runs the migration chain through v8.
        let storage = Storage::new(&path).unwrap();
        let version: String = storage
            .conn()
            .query_row(
                "SELECT value FROM _config WHERE key = 'schema_version'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(version, SCHEMA_VERSION.to_string());

        // The legacy row was backfilled with a non-empty table_id, and it reads
        // back through row_to_metadata.
        let meta = storage.get_table_metadata("LegacyTable").unwrap().unwrap();
        let id = meta.table_id.expect("legacy table should be backfilled");
        assert!(!id.is_empty());

        // Reopening again keeps the same id (stable, not regenerated).
        drop(storage);
        let storage2 = Storage::new(&path).unwrap();
        let meta2 = storage2.get_table_metadata("LegacyTable").unwrap().unwrap();
        assert_eq!(meta2.table_id.as_deref(), Some(id.as_str()));
    }

    /// Write a database at `path` whose stream record table predates the
    /// `event_id` column, holding records at sequence numbers 1 and 2.
    fn write_pre_event_id_database(path: &str) {
        let storage = Storage::new(path).unwrap();
        for seq in ["1", "2"] {
            storage
                .insert_stream_record("T", "INSERT", "{}", None, None, seq, "s", 0)
                .unwrap();
        }
        storage
            .conn()
            .execute_batch("ALTER TABLE _stream_records DROP COLUMN event_id")
            .unwrap();
    }

    fn stored_event_ids(storage: &Storage) -> Vec<Option<String>> {
        storage
            .stream_records_with_event_ids("T", "s", 0, 10)
            .unwrap()
            .into_iter()
            .map(|(_, event_id)| event_id)
            .collect()
    }

    /// Opening a database from before the `event_id` column adds it, and each
    /// old record keeps the id it always reported: its sequence number.
    #[test]
    fn stream_records_without_an_event_id_keep_their_sequence_number_on_open() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let path = tmp.path().to_str().unwrap().to_string();
        write_pre_event_id_database(&path);

        let expected = vec![Some("1".to_string()), Some("2".to_string())];
        let storage = Storage::new(&path).unwrap();
        assert_eq!(stored_event_ids(&storage), expected);

        // Once the column exists the backfill does not run again: a row an
        // older build writes without an id stays as written.
        storage
            .conn()
            .execute_batch("UPDATE _stream_records SET event_id = NULL WHERE sequence_number = '2'")
            .unwrap();
        drop(storage);
        let storage = Storage::new(&path).unwrap();
        assert_eq!(
            stored_event_ids(&storage),
            vec![Some("1".to_string()), None]
        );
    }

    /// A restored snapshot from before the `event_id` column is backfilled
    /// the same way.
    #[test]
    fn a_restored_snapshot_without_an_event_id_column_is_backfilled() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let path = tmp.path().to_str().unwrap().to_string();
        write_pre_event_id_database(&path);

        let mut storage = Storage::memory().unwrap();
        storage.restore_from(&path).unwrap();
        assert_eq!(
            stored_event_ids(&storage),
            vec![Some("1".to_string()), Some("2".to_string())]
        );
    }

    /// The v8 -> v9 migration adds the `vector_index_definitions` column, so a
    /// pre-upgrade database keeps working and its rows read back through
    /// row_to_metadata with the new column present and NULL.
    #[test]
    fn test_migrate_v8_to_v9_adds_vector_index_definitions_column() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let path = tmp.path().to_str().unwrap().to_string();

        // Build a v8-shape database by hand: _tables with table_id but no
        // vector_index_definitions, schema_version pinned at 8, one row.
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE _config (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                 CREATE TABLE _tables (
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
                    table_id TEXT
                 );",
            )
            .unwrap();
            conn.execute(
                "INSERT INTO _config (key, value) VALUES ('schema_version', '8')",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO _tables (table_name, key_schema, attribute_definitions, created_at, table_id) \
                 VALUES ('LegacyTable', ?1, ?2, 0, 'fixed-id')",
                params![
                    r#"[{"AttributeName":"pk","KeyType":"HASH"}]"#,
                    r#"[{"AttributeName":"pk","AttributeType":"S"}]"#,
                ],
            )
            .unwrap();
        }

        // Reopening runs the migration chain; v8 -> v9 adds the column.
        let storage = Storage::new(&path).unwrap();
        let version: String = storage
            .conn()
            .query_row(
                "SELECT value FROM _config WHERE key = 'schema_version'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(version, SCHEMA_VERSION.to_string());

        // The pre-existing row survives and reads back with the new column
        // present and NULL.
        let meta = storage.get_table_metadata("LegacyTable").unwrap().unwrap();
        assert_eq!(meta.table_name, "LegacyTable");
        assert!(meta.vector_index_definitions.is_none());

        // A bare SELECT of the new column would error if the ALTER had not run.
        let col: Option<String> = storage
            .conn()
            .query_row(
                "SELECT vector_index_definitions FROM _tables WHERE table_name = 'LegacyTable'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(col.is_none());
    }

    #[test]
    fn test_migrate_v9_to_v10_rebuilds_a_multi_attribute_gsi() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let path = tmp.path().to_str().unwrap().to_string();

        // A table with a one-plus-two-attribute GSI key, written by this build.
        {
            let db = crate::Database::new(&path).unwrap();
            db.create_table(
                serde_json::from_value(serde_json::json!({
                    "TableName": "Legacy",
                    "BillingMode": "PAY_PER_REQUEST",
                    "AttributeDefinitions": [
                        {"AttributeName": "pk", "AttributeType": "S"},
                        {"AttributeName": "h", "AttributeType": "S"},
                        {"AttributeName": "a", "AttributeType": "S"},
                        {"AttributeName": "b", "AttributeType": "S"}
                    ],
                    "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                    "GlobalSecondaryIndexes": [{
                        "IndexName": "byKey",
                        "KeySchema": [
                            {"AttributeName": "h", "KeyType": "HASH"},
                            {"AttributeName": "a", "KeyType": "RANGE"},
                            {"AttributeName": "b", "KeyType": "RANGE"}
                        ],
                        "Projection": {"ProjectionType": "ALL"}
                    }]
                }))
                .unwrap(),
            )
            .unwrap();
            for item in [
                serde_json::json!({"pk": {"S": "1"}, "h": {"S": "x"}, "a": {"S": "m"}, "b": {"S": "2"}}),
                serde_json::json!({"pk": {"S": "2"}, "h": {"S": "x"}, "a": {"S": "m"}, "b": {"S": "1"}}),
                serde_json::json!({"pk": {"S": "3"}, "h": {"S": "x"}, "a": {"S": "m"}}),
            ] {
                db.put_item(
                    serde_json::from_value(
                        serde_json::json!({"TableName": "Legacy", "Item": item}),
                    )
                    .unwrap(),
                )
                .unwrap();
            }
        }

        // Put the index back the way a v9 build left it: keyed on the first
        // sort key attribute alone, and holding the item that lacks `b`.
        {
            let conn = Connection::open(&path).unwrap();
            crate::actions::pre_19_files::store_under_old_names(&conn);
            gsi_table_before_tie_order(&conn, "byKey");
            conn.execute_batch(
                "DELETE FROM \"Legacy::gsi::byKey\";
                 INSERT INTO \"Legacy::gsi::byKey\" (gsi_pk, gsi_sk, table_pk, table_sk, item_json)
                    SELECT 'S:x', 'S:m', pk, sk, item_json FROM \"Legacy\";
                 UPDATE _config SET value = '9' WHERE key = 'schema_version';",
            )
            .unwrap();
        }

        let storage = Storage::new(&path).unwrap();
        let version: String = storage
            .conn()
            .query_row(
                "SELECT value FROM _config WHERE key = 'schema_version'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(version, SCHEMA_VERSION.to_string());
        let rows: Vec<(String, String)> = {
            let mut stmt = storage
                .conn()
                .prepare(
                    "SELECT table_pk, gsi_sk FROM \"Legacy::gsi::byKey\" ORDER BY gsi_sk, table_pk",
                )
                .unwrap();
            stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap()
        };
        let expected_key = |b: &str| {
            crate::actions::gsi::composite_key_string(&[
                &AttributeValue::S("m".into()),
                &AttributeValue::S(b.into()),
            ])
            .unwrap()
        };
        assert_eq!(
            rows,
            vec![
                ("S:2".to_string(), expected_key("1")),
                ("S:1".to_string(), expected_key("2")),
            ]
        );
    }

    /// Put a GSI table of table `Legacy` back the way a build before schema
    /// the tie digest made it, keeping its rows.
    fn gsi_table_before_tie_order(conn: &Connection, index: &str) {
        use crate::storage_backend::IndexKind;
        conn.execute_batch(&sql_builders::index_table_before_tie_order(
            &IndexTable::pre_19("Legacy", IndexKind::Gsi, index),
            IndexKind::Gsi,
        ))
        .unwrap();
    }

    /// The rows of the index tables an open copies into the tie order's
    /// layout are counted before it takes the write lock, so another process
    /// can drop one first, deleting its table. That table is counted as
    /// empty and passed over, and the open carries on.
    #[test]
    fn an_index_table_dropped_before_its_rows_are_counted_is_passed_over() {
        use crate::storage_backend::IndexKind;
        let (_dir, path) = v9_snapshot_path();
        {
            let db = crate::Database::new(&path).unwrap();
            db.create_table(
                serde_json::from_value(serde_json::json!({
                    "TableName": "Legacy",
                    "BillingMode": "PAY_PER_REQUEST",
                    "AttributeDefinitions": [
                        {"AttributeName": "pk", "AttributeType": "S"},
                        {"AttributeName": "g", "AttributeType": "S"}
                    ],
                    "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                    "GlobalSecondaryIndexes": [{
                        "IndexName": "byG",
                        "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                        "Projection": {"ProjectionType": "ALL"}
                    }]
                }))
                .unwrap(),
            )
            .unwrap();
            db.put_item(
                serde_json::from_value(serde_json::json!({
                    "TableName": "Legacy",
                    "Item": {"pk": {"S": "a"}, "g": {"S": "x"}}
                }))
                .unwrap(),
            )
            .unwrap();
        }
        let index_table = {
            let storage = Storage::new(&path).unwrap();
            let meta = storage.get_table_metadata("Legacy").unwrap().unwrap();
            crate::storage_backend::names::index_table(
                "Legacy",
                meta.physical_name.as_deref(),
                meta.index_tables.as_deref(),
                IndexKind::Gsi,
                "byG",
            )
            .unwrap()
            .into_owned()
        };
        Connection::open(&path)
            .unwrap()
            .execute_batch(&sql_builders::index_table_before_tie_order(
                &index_table,
                IndexKind::Gsi,
            ))
            .unwrap();

        let drop_path = path.clone();
        let name = index_table.name().to_string();
        let hook: OpenHook = (
            OpenPoint::IndexRowCount,
            Box::new(move || {
                Connection::open(&drop_path)
                    .unwrap()
                    .execute_batch(&format!("DROP TABLE \"{name}\""))
                    .unwrap();
            }),
        );
        let opened = open_with_hook(&path, None, Some(hook));
        assert!(opened.is_ok(), "{:?}", opened.err());
        assert_eq!(
            opened.unwrap().recorded_schema_version().unwrap(),
            Some(SCHEMA_VERSION)
        );
    }

    /// A path for a test database inside a fresh temporary directory, so the
    /// `-wal` and `-shm` files a WAL database (or a read-only restore from
    /// one) leaves beside it are removed with the directory.
    fn v9_snapshot_path() -> (tempfile::TempDir, String) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy.db").to_str().unwrap().to_string();
        (dir, path)
    }

    /// Write a database the way a v9 build left it at `path`. Table `Legacy`
    /// has three GSIs:
    ///
    /// - `byKey`, one HASH and two RANGE attributes, keyed on the first of
    ///   each kind and holding the item that lacks its second RANGE attribute;
    /// - `byTwoHash`, two HASH and one RANGE attribute, keyed on the first
    ///   HASH attribute alone;
    /// - `bySingle`, one attribute of each kind, keyed as every version
    ///   keys it.
    ///
    /// None of the three index tables has the tie digest, which came later.
    ///
    /// Three named items come first, then `extra` more carrying every key
    /// attribute. Table `Vec` has a vector index and one item whose stored size
    /// is deliberately stale, the billed size plus an arbitrary amount, so the
    /// size recompute has a row to rewrite.
    fn write_v9_database(path: &str, extra: usize) {
        {
            let db = crate::Database::new(path).unwrap();
            db.create_table(
                serde_json::from_value(serde_json::json!({
                    "TableName": "Legacy",
                    "BillingMode": "PAY_PER_REQUEST",
                    "AttributeDefinitions": [
                        {"AttributeName": "pk", "AttributeType": "S"},
                        {"AttributeName": "h", "AttributeType": "S"},
                        {"AttributeName": "h2", "AttributeType": "S"},
                        {"AttributeName": "a", "AttributeType": "S"},
                        {"AttributeName": "b", "AttributeType": "S"}
                    ],
                    "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                    "GlobalSecondaryIndexes": [
                        {
                            "IndexName": "byKey",
                            "KeySchema": [
                                {"AttributeName": "h", "KeyType": "HASH"},
                                {"AttributeName": "a", "KeyType": "RANGE"},
                                {"AttributeName": "b", "KeyType": "RANGE"}
                            ],
                            "Projection": {"ProjectionType": "ALL"}
                        },
                        {
                            "IndexName": "byTwoHash",
                            "KeySchema": [
                                {"AttributeName": "h", "KeyType": "HASH"},
                                {"AttributeName": "h2", "KeyType": "HASH"},
                                {"AttributeName": "a", "KeyType": "RANGE"}
                            ],
                            "Projection": {"ProjectionType": "ALL"}
                        },
                        {
                            "IndexName": "bySingle",
                            "KeySchema": [
                                {"AttributeName": "h", "KeyType": "HASH"},
                                {"AttributeName": "a", "KeyType": "RANGE"}
                            ],
                            "Projection": {"ProjectionType": "KEYS_ONLY"}
                        }
                    ]
                }))
                .unwrap(),
            )
            .unwrap();
            let named = [
                serde_json::json!({"pk": {"S": "1"}, "h": {"S": "x"}, "h2": {"S": "y"}, "a": {"S": "m"}, "b": {"S": "2"}}),
                serde_json::json!({"pk": {"S": "2"}, "h": {"S": "x"}, "h2": {"S": "y"}, "a": {"S": "m"}, "b": {"S": "1"}}),
                serde_json::json!({"pk": {"S": "3"}, "h": {"S": "x"}, "h2": {"S": "y"}, "a": {"S": "m"}}),
            ];
            let extras = (0..extra).map(|i| {
                serde_json::json!({
                    "pk": {"S": format!("e{i:05}")},
                    "h": {"S": "x"}, "h2": {"S": "y"}, "a": {"S": "m"},
                    "b": {"S": format!("{i:05}")}
                })
            });
            for item in named.into_iter().chain(extras) {
                db.put_item(
                    serde_json::from_value(
                        serde_json::json!({"TableName": "Legacy", "Item": item}),
                    )
                    .unwrap(),
                )
                .unwrap();
            }
            db.create_table(
                serde_json::from_value(serde_json::json!({
                    "TableName": "Vec",
                    "BillingMode": "PAY_PER_REQUEST",
                    "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                    "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                    "VectorIndexes": [{
                        "IndexName": "vix",
                        "VectorAttribute": {"AttributeName": "e"},
                        "Dimensions": 3,
                        "DistanceFunction": "COSINE",
                        "Projection": {"ProjectionType": "KEYS_ONLY"}
                    }]
                }))
                .unwrap(),
            )
            .unwrap();
            db.put_item(
                serde_json::from_value(serde_json::json!({
                    "TableName": "Vec",
                    "Item": {
                        "pk": {"S": "v"},
                        "e": {"L": [{"N": "0.125"}, {"N": "0.125"}, {"N": "0.125"}]}
                    }
                }))
                .unwrap(),
            )
            .unwrap();
        }
        let conn = Connection::open(path).unwrap();
        crate::actions::pre_19_files::store_under_old_names(&conn);
        for index in ["byKey", "byTwoHash", "bySingle"] {
            gsi_table_before_tie_order(&conn, index);
        }
        conn.execute_batch(
            "UPDATE \"Vec\" SET item_size = item_size + 7;
             DELETE FROM \"Legacy::gsi::byKey\";
             INSERT INTO \"Legacy::gsi::byKey\" (gsi_pk, gsi_sk, table_pk, table_sk, item_json)
                SELECT 'S:x', 'S:m', pk, sk, item_json FROM \"Legacy\";
             DELETE FROM \"Legacy::gsi::byTwoHash\";
             INSERT INTO \"Legacy::gsi::byTwoHash\" (gsi_pk, gsi_sk, table_pk, table_sk, item_json)
                SELECT 'S:x', 'S:m', pk, sk, item_json FROM \"Legacy\";
             UPDATE _config SET value = '9' WHERE key = 'schema_version';",
        )
        .unwrap();
    }

    /// Every column of every row of a GSI table, in base key order.
    fn table_has_column(conn: &Connection, table: &str, column: &str) -> bool {
        conn.query_row(sql_builders::TABLE_HAS_COLUMN, [table, column], |r| {
            r.get(0)
        })
        .unwrap()
    }

    fn gsi_rows(conn: &Connection, index: &str) -> Vec<[String; 5]> {
        let mut stmt = conn
            .prepare(&format!(
                "SELECT gsi_pk, gsi_sk, table_pk, table_sk, item_json \
                 FROM \"Legacy::gsi::{index}\" ORDER BY table_pk, table_sk"
            ))
            .unwrap();
        stmt.query_map([], |r| {
            Ok([r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?])
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
    }

    fn recorded_version(conn: &Connection) -> String {
        conn.query_row(
            "SELECT value FROM _config WHERE key = 'schema_version'",
            [],
            |r| r.get(0),
        )
        .unwrap()
    }

    /// Open `path` as [`Storage::new`] does, with the GSI insert and item
    /// size countdowns armed before the open's migrations run.
    fn open_with_faults(
        path: &str,
        gsi_insert: Option<u32>,
        item_size: Option<u32>,
    ) -> Result<Storage> {
        let mut storage = Storage {
            conn: Connection::open(path)?,
            metadata_cache: RefCell::new(HashMap::new()),
            metadata_version: Cell::new(None),
            no_other_connection: false,
            physical_name_columns: Cell::new(false),
            columns_added_in_transaction: Cell::new(false),
            gsi_insert_fault: RefCell::new(gsi_insert),
            item_size_fault: RefCell::new(item_size),
            schema_change_fault: RefCell::new(None),
            index_copy_fault: RefCell::new(None),
            open_hook: RefCell::new(None),
            clock: Arc::new(SystemClock),
            journal_time: JournalTime::new(),
        };
        storage.initialize()?;
        Ok(storage)
    }

    /// Open `path` as [`Storage::new`] does, with the schema change countdown
    /// armed and `hook` run when the open reaches its point.
    fn open_with_hook(
        path: &str,
        schema_change: Option<u32>,
        hook: Option<OpenHook>,
    ) -> Result<Storage> {
        let mut storage = Storage {
            conn: Connection::open(path)?,
            metadata_cache: RefCell::new(HashMap::new()),
            metadata_version: Cell::new(None),
            no_other_connection: false,
            physical_name_columns: Cell::new(false),
            columns_added_in_transaction: Cell::new(false),
            gsi_insert_fault: RefCell::new(None),
            item_size_fault: RefCell::new(None),
            schema_change_fault: RefCell::new(schema_change),
            index_copy_fault: RefCell::new(None),
            open_hook: RefCell::new(hook),
            clock: Arc::new(SystemClock),
            journal_time: JournalTime::new(),
        };
        storage.conn.busy_timeout(OPEN_BUSY_TIMEOUT)?;
        storage.initialize()?;
        Ok(storage)
    }

    #[test]
    fn an_interrupted_gsi_rebuild_leaves_the_database_as_it_was() {
        let (_dir, path) = v9_snapshot_path();
        write_v9_database(&path, 0);
        let before = {
            let conn = Connection::open(&path).unwrap();
            (gsi_rows(&conn, "byKey"), gsi_rows(&conn, "byTwoHash"))
        };

        // The first index insert of the rebuild fails, after the rebuild has
        // already dropped and recreated the index it was filling.
        assert!(open_with_faults(&path, Some(0), None).is_err());

        let conn = Connection::open(&path).unwrap();
        assert_eq!(recorded_version(&conn), "9");
        assert_eq!(
            (gsi_rows(&conn, "byKey"), gsi_rows(&conn, "byTwoHash")),
            before,
            "an interrupted rebuild must leave every index as it found it"
        );
        drop(conn);

        // The next open runs the rebuild from the start.
        let storage = Storage::new(&path).unwrap();
        assert_eq!(recorded_version(storage.conn()), SCHEMA_VERSION.to_string());
    }

    #[test]
    fn an_interrupted_size_recompute_leaves_the_database_as_it_was() {
        let (_dir, path) = v9_snapshot_path();
        {
            let db = crate::Database::new(&path).unwrap();
            db.create_table(
                serde_json::from_value(serde_json::json!({
                    "TableName": "Vec",
                    "BillingMode": "PAY_PER_REQUEST",
                    "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                    "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                    "VectorIndexes": [{
                        "IndexName": "vix",
                        "VectorAttribute": {"AttributeName": "e"},
                        "Dimensions": 3,
                        "DistanceFunction": "COSINE",
                        "Projection": {"ProjectionType": "KEYS_ONLY"}
                    }]
                }))
                .unwrap(),
            )
            .unwrap();
            for pk in ["a", "b", "c"] {
                db.put_item(
                    serde_json::from_value(serde_json::json!({
                        "TableName": "Vec",
                        "Item": {
                            "pk": {"S": pk},
                            "e": {"L": [{"N": "0.125"}, {"N": "0.125"}, {"N": "0.125"}]}
                        }
                    }))
                    .unwrap(),
                )
                .unwrap();
            }
        }
        // Back to how a v10 build stored them: a different size per row.
        let sizes = |conn: &Connection| -> Vec<(String, i64)> {
            let mut stmt = conn
                .prepare("SELECT pk, item_size FROM \"Vec\" ORDER BY pk")
                .unwrap();
            stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap()
        };
        let before = {
            let conn = Connection::open(&path).unwrap();
            crate::actions::pre_19_files::store_under_old_names(&conn);
            conn.execute_batch(
                "UPDATE \"Vec\" SET item_size = item_size + 7;
                 UPDATE _config SET value = '10' WHERE key = 'schema_version';",
            )
            .unwrap();
            sizes(&conn)
        };

        // One row is rewritten, then the second rewrite fails.
        assert!(open_with_faults(&path, None, Some(1)).is_err());

        let conn = Connection::open(&path).unwrap();
        assert_eq!(recorded_version(&conn), "10");
        assert_eq!(
            sizes(&conn),
            before,
            "an interrupted recompute must leave every stored size as it found it"
        );
    }

    fn vec_size(conn: &Connection) -> i64 {
        conn.query_row("SELECT item_size FROM \"Vec\" WHERE pk = 'S:v'", [], |r| {
            r.get(0)
        })
        .unwrap()
    }

    #[test]
    fn a_second_open_runs_no_migration() {
        let (_dir, path) = v9_snapshot_path();
        write_v9_database(&path, 0);
        drop(Storage::new(&path).unwrap());
        // The fixture gives each migration a row to write, and either would
        // fail at its first write, so an open that ran one fails.
        let storage = open_with_faults(&path, Some(0), Some(0)).unwrap();
        assert_eq!(recorded_version(storage.conn()), SCHEMA_VERSION.to_string());
    }

    /// Open `path` as [`Storage::new`] does, with the index copy countdown
    /// armed.
    fn open_with_copy_fault(path: &str, successes: u32) -> Result<Storage> {
        let mut storage = Storage {
            conn: Connection::open(path)?,
            metadata_cache: RefCell::new(HashMap::new()),
            metadata_version: Cell::new(None),
            no_other_connection: false,
            physical_name_columns: Cell::new(false),
            columns_added_in_transaction: Cell::new(false),
            gsi_insert_fault: RefCell::new(None),
            item_size_fault: RefCell::new(None),
            schema_change_fault: RefCell::new(None),
            index_copy_fault: RefCell::new(Some(successes)),
            open_hook: RefCell::new(None),
            clock: Arc::new(SystemClock),
            journal_time: JournalTime::new(),
        };
        storage.conn.busy_timeout(OPEN_BUSY_TIMEOUT)?;
        storage.initialize()?;
        Ok(storage)
    }

    /// The digest every row of an index of `Legacy` should hold, worked out
    /// here and not by the code under test: the table's key is `pk` alone, a
    /// string no index of it has in its own key, so the digest is the MD5 of
    /// `Outliers` and the string.
    fn legacy_digest(table_pk: &str) -> String {
        let pk = table_pk.strip_prefix("S:").unwrap();
        format!("{:x}", md5::compute(format!("Outliers{pk}")))
    }

    /// The `(table_pk, tie_hash)` of every row of an index of `Legacy`.
    fn gsi_digests(conn: &Connection, index: &str) -> Vec<(String, String)> {
        conn.prepare(&format!(
            "SELECT table_pk, tie_hash FROM \"Legacy::gsi::{index}\" ORDER BY table_pk"
        ))
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
    }

    /// Each index table an earlier build made is copied in a transaction of
    /// its own: the table is set aside and made again, its rows' digests are
    /// stored a page at a time, one statement copies the rows, the base-key
    /// index is made and the old table dropped. The first of those
    /// transactions also records this build's version.
    ///
    /// The open is failed at every one of those writes in turn, the commits
    /// included, from the same starting file each time. Whichever write
    /// fails, every index table is left whole: under its own name, with every
    /// row and its base-key index, as the earlier build made it or as this
    /// one does, and no table set aside. The tables copied before the failure
    /// stay copied. The earlier version is recorded until the first table's
    /// copy commits and this build's from then on, so a build that can't
    /// write the new layout is never left a file it would take for its own.
    /// The next open copies the tables that are left.
    #[test]
    fn an_interrupted_tie_digest_step_leaves_every_index_table_whole() {
        use crate::storage_backend::schema::{BEFORE_INDEX_TIE_ORDER, INDEX_TIE_ORDER};

        let (dir, path) = v9_snapshot_path();
        // More rows than one page of the copy.
        write_v9_database(&path, 1_005);
        drop(Storage::new(&path).unwrap());
        let indexes = ["byKey", "byTwoHash", "bySingle"];
        // The tables and indexes of one index table, as SQLite lists them.
        let objects = |conn: &Connection, index: &str| -> Vec<(String, String, Option<String>)> {
            conn.prepare(
                "SELECT type, name, sql FROM sqlite_master WHERE tbl_name = ?1 ORDER BY type, name",
            )
            .unwrap()
            .query_map([format!("Legacy::gsi::{index}")], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
        };
        let everything = |conn: &Connection| -> Vec<(String, String)> {
            conn.prepare("SELECT type, name FROM sqlite_master ORDER BY type, name")
                .unwrap()
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap()
        };

        let (rows, new_objects, all_names) = {
            let conn = Connection::open(&path).unwrap();
            (
                indexes.map(|index| gsi_rows(&conn, index)),
                indexes.map(|index| objects(&conn, index)),
                everything(&conn),
            )
        };
        assert!(rows.iter().all(|rows| rows.len() > 1_000));
        let old_objects = {
            let conn = Connection::open(&path).unwrap();
            for index in indexes {
                gsi_table_before_tie_order(&conn, index);
            }
            conn.execute(
                "UPDATE _config SET value = ?1 WHERE key = 'schema_version'",
                [BEFORE_INDEX_TIE_ORDER.to_string()],
            )
            .unwrap();
            indexes.map(|index| objects(&conn, index))
        };
        assert_ne!(old_objects, new_objects);
        // The file every failed open starts from. The last connection has
        // closed, so the file holds everything and has no `-wal` beside it.
        let pristine = dir.path().join("pristine.db");
        std::fs::copy(&path, &pristine).unwrap();
        let start_again = || {
            for suffix in ["", "-wal", "-shm"] {
                let _ = std::fs::remove_file(format!("{path}{suffix}"));
            }
            std::fs::copy(&pristine, &path).unwrap();
        };

        // What a failed open must leave: how many index tables it had copied.
        let check_whole = |what: &str| -> usize {
            let conn = Connection::open(&path).unwrap();
            let mut copied = 0;
            for (i, index) in indexes.iter().enumerate() {
                assert_eq!(gsi_rows(&conn, index), rows[i], "{what}: rows of {index}");
                let found = objects(&conn, index);
                if found == new_objects[i] {
                    assert_eq!(copied, i, "{what}: the tables are copied in order");
                    copied += 1;
                    for (table_pk, tie_hash) in gsi_digests(&conn, index) {
                        assert_eq!(tie_hash, legacy_digest(&table_pk), "{what}: {index}");
                    }
                } else {
                    assert_eq!(found, old_objects[i], "{what}: {index} is neither layout");
                }
            }
            // A table not yet copied has no index for a Scan to read it by,
            // as the earlier build made none.
            let expected: Vec<(String, String)> = all_names
                .iter()
                .filter(|(_, name)| {
                    !indexes[copied..]
                        .iter()
                        .any(|index| *name == format!("Legacy::gsi::{index}::scan_order"))
                })
                .cloned()
                .collect();
            let names = everything(&conn);
            assert_eq!(names, expected, "{what}: something was left behind");
            // The copy records its version with the first table, and the
            // next version once every item is done, after the last table,
            // then the restore journal's step and the stream records' step
            // each their own.
            let version = recorded_version(&conn);
            if copied == 0 {
                assert_eq!(version, BEFORE_INDEX_TIE_ORDER.to_string(), "{what}");
            } else if copied < indexes.len() {
                assert_eq!(version, INDEX_TIE_ORDER.to_string(), "{what}");
            } else {
                assert!(
                    [
                        INDEX_TIE_ORDER,
                        crate::storage_backend::schema::FULL_KEY_DIGESTS,
                        crate::storage_backend::schema::RESTORE_JOURNAL,
                        SCHEMA_VERSION
                    ]
                    .map(|v| v.to_string())
                    .contains(&version),
                    "{what}: {version}"
                );
            }
            copied
        };
        let check_finished = |what: &str| {
            drop(Storage::new(&path).unwrap());
            assert_eq!(check_whole(what), indexes.len(), "{what}");
            let conn = Connection::open(&path).unwrap();
            assert_eq!(
                recorded_version(&conn),
                SCHEMA_VERSION.to_string(),
                "{what}"
            );
        };

        // Every schema change of the open in turn.
        let mut schema_changes = 0;
        let mut copied_at_failure = Vec::new();
        loop {
            start_again();
            match open_with_hook(&path, Some(schema_changes), None) {
                Ok(storage) => {
                    drop(storage);
                    break;
                }
                Err(err) => {
                    let what = format!("schema change {schema_changes}");
                    assert!(
                        err.to_string()
                            .contains("no such function: injected_schema_change_failure"),
                        "{what}: {err}"
                    );
                    copied_at_failure.push(check_whole(&what));
                    check_finished(&what);
                    schema_changes += 1;
                    assert!(schema_changes < 100, "the open never got through");
                }
            }
        }
        check_finished("no failure");
        // Five for each index table: the rename, the dropped indexes, the new
        // table, its indexes and the drop. Any before them are the open's
        // own, made before the copy starts. The two after them make the index
        // a Scan reads each of the two data tables by, and the last is the
        // stream records' index (the file was written with their
        // `created_at_ms` column, so the step has no column to add).
        let own = schema_changes as usize - 5 * indexes.len() - 2 - 1;
        assert_eq!(
            copied_at_failure[own..],
            [0, 0, 0, 0, 0, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 3, 3, 3]
        );

        // Every other write of the copy in turn: for each table two pages of
        // digests, the statement that copies the rows and the commit, and
        // for the first table the version.
        let mut writes = 0;
        let mut copied_at_failure = Vec::new();
        loop {
            start_again();
            match open_with_copy_fault(&path, writes) {
                Ok(storage) => {
                    drop(storage);
                    break;
                }
                Err(err) => {
                    let what = format!("copy write {writes}");
                    let message = err.to_string();
                    assert!(message.contains("injected index copy failure"), "{message}");
                    let copied = check_whole(&what);
                    // Once every index is copied, the commits left are those
                    // of the items' key digests and their version.
                    if copied < indexes.len() {
                        assert!(
                            message.contains("upgrading this database stopped while copying index"),
                            "{message}"
                        );
                    }
                    copied_at_failure.push(copied);
                    check_finished(&what);
                    writes += 1;
                    assert!(writes < 100, "the open never got through");
                }
            }
        }
        assert_eq!(
            copied_at_failure[..13],
            [0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2],
            "pages, copy, version and commit of the first table, then pages, copy and \
             commit of each of the others"
        );
        assert!(
            copied_at_failure[13..].iter().all(|&copied| copied == 3),
            "{copied_at_failure:?}"
        );
    }

    /// The write-ahead log holds a whole index table by the time its copy
    /// commits. It is written into the database file and cut back to nothing
    /// once the copy is done, and when the copy fails for a reason other than
    /// a full disk, which can leave no room to write it back.
    #[test]
    fn the_log_is_cut_back_after_the_index_copy_and_after_a_failure_with_room_to_spare() {
        use crate::storage_backend::schema::BEFORE_INDEX_TIE_ORDER;

        let age = |path: &str| {
            let conn = Connection::open(path).unwrap();
            for index in ["byKey", "byTwoHash", "bySingle"] {
                gsi_table_before_tie_order(&conn, index);
            }
            conn.execute(
                "UPDATE _config SET value = ?1 WHERE key = 'schema_version'",
                [BEFORE_INDEX_TIE_ORDER.to_string()],
            )
            .unwrap();
        };
        let log_bytes = |path: &str| std::fs::metadata(format!("{path}-wal")).unwrap().len();

        let (_dir, path) = v9_snapshot_path();
        write_v9_database(&path, 3_000);
        drop(Storage::new(&path).unwrap());
        age(&path);
        // A second connection keeps the log from being removed as each open
        // closes, as a server's own connection keeps it while it runs.
        let other = Connection::open(&path).unwrap();
        let _: i64 = other
            .query_row("SELECT COUNT(*) FROM _tables", [], |r| r.get(0))
            .unwrap();

        // The second table's copy fails at its commit, with its rows written
        // to the log.
        assert!(open_with_copy_fault(&path, 9).is_err());
        assert_eq!(log_bytes(&path), 0, "after a copy that failed");

        let storage = Storage::new(&path).unwrap();
        assert_eq!(log_bytes(&path), 0, "after the copy");
        // The cache is back to what the connection opened with.
        let fresh: i64 = Connection::open_in_memory()
            .unwrap()
            .query_row("PRAGMA cache_size", [], |r| r.get(0))
            .unwrap();
        assert_eq!(storage.page_cache_size().unwrap(), fresh);
        drop(storage);
        drop(other);
    }

    /// A connection reading the file while the open copies its index tables
    /// keeps the log from being cut back. The open leaves the log as it is
    /// rather than wait for that reader, and keeps its busy timeout.
    #[test]
    fn a_reader_of_the_log_does_not_hold_the_open_up_after_the_copy() {
        use crate::storage_backend::schema::BEFORE_INDEX_TIE_ORDER;

        let (_dir, path) = v9_snapshot_path();
        write_v9_database(&path, 300);
        drop(Storage::new(&path).unwrap());
        {
            let conn = Connection::open(&path).unwrap();
            for index in ["byKey", "byTwoHash", "bySingle"] {
                gsi_table_before_tie_order(&conn, index);
            }
            conn.execute(
                "UPDATE _config SET value = ?1 WHERE key = 'schema_version'",
                [BEFORE_INDEX_TIE_ORDER.to_string()],
            )
            .unwrap();
        }
        let reader = Connection::open(&path).unwrap();
        reader.execute_batch("BEGIN").unwrap();
        let _: i64 = reader
            .query_row("SELECT COUNT(*) FROM _tables", [], |r| r.get(0))
            .unwrap();

        let started = std::time::Instant::now();
        let storage = Storage::new(&path).unwrap();
        let took = started.elapsed();
        assert!(
            took < std::time::Duration::from_secs(10),
            "the open waited {took:?} for the reader"
        );
        assert_eq!(
            OPENED_WITH_BUSY_TIMEOUT_MS.take(),
            Some(OPEN_BUSY_TIMEOUT.as_millis() as i64),
            "the open's busy timeout is put back"
        );
        assert_eq!(recorded_version(storage.conn()), SCHEMA_VERSION.to_string());
        reader.execute_batch("COMMIT").unwrap();
    }

    #[test]
    fn a_recompute_interrupted_after_the_rebuild_leaves_version_10() {
        let (_dir, path) = v9_snapshot_path();
        write_v9_database(&path, 0);
        let stale_size = vec_size(&Connection::open(&path).unwrap());

        // The GSI rebuild runs and commits; the size recompute then fails at
        // its first row.
        assert!(open_with_faults(&path, None, Some(0)).is_err());

        let conn = Connection::open(&path).unwrap();
        assert_eq!(
            recorded_version(&conn),
            "10",
            "the rebuild's step is kept and the recompute's is not"
        );
        assert_eq!(vec_size(&conn), stale_size, "the recompute is rolled back");
        let composite = crate::actions::gsi::composite_key_string(&[
            &AttributeValue::S("m".into()),
            &AttributeValue::S("2".into()),
        ])
        .unwrap();
        assert!(
            gsi_rows(&conn, "byKey")
                .iter()
                .any(|[_, gsi_sk, _, _, _]| *gsi_sk == composite),
            "the rebuilt index is kept"
        );
        // The rebuild makes the index as this build makes one, digest column
        // and all, while the file stays at a version Dynoxide 1.3.0 to 1.8.x
        // read: their writes to that index fail until an open finishes it.
        assert!(
            table_has_column(&conn, "Legacy::gsi::byKey", "tie_hash"),
            "the rebuilt index has the digest column"
        );
        assert!(
            !table_has_column(&conn, "Legacy::gsi::bySingle", "tie_hash"),
            "an index the rebuild leaves alone is still in the old layout"
        );
        drop(conn);

        // The next open runs only the recompute.
        let storage = open_with_faults(&path, Some(0), None).unwrap();
        assert_eq!(recorded_version(storage.conn()), SCHEMA_VERSION.to_string());
        assert_eq!(vec_size(storage.conn()), stale_size - 7);
    }

    #[test]
    fn the_rebuild_keeps_single_attribute_indexes_and_keys_every_hash_attribute() {
        let (_dir, path) = v9_snapshot_path();
        write_v9_database(&path, 0);
        let single_before = gsi_rows(&Connection::open(&path).unwrap(), "bySingle");

        let storage = Storage::new(&path).unwrap();
        assert_eq!(
            gsi_rows(storage.conn(), "bySingle"),
            single_before,
            "a single-attribute index is stored the same way and is left alone"
        );
        let two_hash = crate::actions::gsi::composite_key_string(&[
            &AttributeValue::S("x".into()),
            &AttributeValue::S("y".into()),
        ])
        .unwrap();
        let keys: Vec<(String, String)> = gsi_rows(storage.conn(), "byTwoHash")
            .into_iter()
            .map(|[gsi_pk, _, table_pk, _, _]| (gsi_pk, table_pk))
            .collect();
        assert_eq!(
            keys,
            ["S:1", "S:2", "S:3"]
                .map(|pk| (two_hash.clone(), pk.to_string()))
                .to_vec()
        );
    }

    #[test]
    fn the_rebuild_runs_past_the_first_backfill_batch() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let path = tmp.path().to_str().unwrap().to_string();
        // The backfill reads the base table 1,000 rows at a time.
        write_v9_database(&path, 1_005);

        let storage = Storage::new(&path).unwrap();
        // Every item but the one lacking `b` is in `byKey`; every item is in
        // `byTwoHash`.
        assert_eq!(gsi_rows(storage.conn(), "byKey").len(), 2 + 1_005);
        assert_eq!(gsi_rows(storage.conn(), "byTwoHash").len(), 3 + 1_005);
    }

    #[test]
    fn a_restored_snapshot_from_an_earlier_version_is_brought_up_to_date() {
        let (_dir, path) = v9_snapshot_path();
        write_v9_database(&path, 0);

        let mut storage = Storage::memory().unwrap();
        storage.restore_from(&path).unwrap();

        assert_eq!(recorded_version(storage.conn()), SCHEMA_VERSION.to_string());
        let sort_keys: Vec<String> = gsi_rows(storage.conn(), "byKey")
            .into_iter()
            .map(|[_, gsi_sk, _, _, _]| gsi_sk)
            .collect();
        let composite = |b: &str| {
            crate::actions::gsi::composite_key_string(&[
                &AttributeValue::S("m".into()),
                &AttributeValue::S(b.into()),
            ])
            .unwrap()
        };
        assert_eq!(sort_keys, vec![composite("2"), composite("1")]);
        // Every row of every index holds its tie digest. The snapshot's index
        // tables had no column for one, so a restore that left the last step
        // out would fail here on the column itself.
        for (index, count) in [("byKey", 2), ("byTwoHash", 3), ("bySingle", 3)] {
            let digests = gsi_digests(storage.conn(), index);
            assert_eq!(digests.len(), count, "{index}");
            for (table_pk, tie_hash) in digests {
                assert_eq!(tie_hash, legacy_digest(&table_pk), "{index} {table_pk}");
            }
        }
    }

    /// A table of this database's own, so a restore that should have left the
    /// database alone can be seen to have done so.
    fn mark_live(storage: &Storage) {
        storage
            .conn()
            .execute_batch(
                "CREATE TABLE live_marker (v TEXT); INSERT INTO live_marker VALUES ('live');",
            )
            .unwrap();
    }

    fn still_live(storage: &Storage) -> bool {
        storage
            .conn()
            .query_row("SELECT v FROM live_marker", [], |r| r.get::<_, String>(0))
            .map(|v| v == "live")
            .unwrap_or(false)
    }

    #[test]
    fn restoring_from_a_missing_file_errors_and_leaves_the_database_alone() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("no-such-snapshot.db");
        let missing = missing.to_str().unwrap();
        let mut storage = Storage::memory().unwrap();
        mark_live(&storage);

        assert!(storage.restore_from(missing).is_err());
        assert!(
            !std::path::Path::new(missing).exists(),
            "a mistyped path must not be created"
        );
        assert!(still_live(&storage), "the database must be left as it was");
    }

    #[test]
    fn a_restore_whose_migration_fails_leaves_the_database_alone() {
        let (_dir, path) = v9_snapshot_path();
        write_v9_database(&path, 0);

        let mut storage = Storage::memory().unwrap();
        mark_live(&storage);
        // The restored snapshot's GSI rebuild fails at its first insert.
        storage.fail_gsi_insert_after(0);
        let err = storage.restore_from(&path).unwrap_err().to_string();
        assert!(
            err.contains("injected GSI insert failure"),
            "the restore must fail in the migration, not elsewhere: {err}"
        );

        assert!(still_live(&storage), "the database must be left as it was");
        let legacy: i64 = storage
            .conn()
            .query_row(
                "SELECT count(*) FROM sqlite_master WHERE name = 'Legacy'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(legacy, 0, "none of the snapshot may be left behind");
        assert_eq!(recorded_version(storage.conn()), SCHEMA_VERSION.to_string());
    }

    #[test]
    fn restoring_from_something_that_is_not_a_snapshot_errors_and_leaves_the_database_alone() {
        let dir = tempfile::tempdir().unwrap();
        let empty = dir.path().join("zero-bytes.db");
        std::fs::write(&empty, b"").unwrap();
        let foreign = dir.path().join("foreign.db");
        Connection::open(&foreign)
            .unwrap()
            .execute_batch("CREATE TABLE notes (body TEXT); INSERT INTO notes VALUES ('x');")
            .unwrap();

        for source in [
            empty.to_str().unwrap(),
            foreign.to_str().unwrap(),
            ":memory:",
        ] {
            let mut storage = Storage::memory().unwrap();
            mark_live(&storage);
            let err = storage.restore_from(source).unwrap_err().to_string();
            assert!(
                err.contains("not a Dynoxide snapshot"),
                "{source}: refused for the wrong reason: {err}"
            );
            assert!(
                still_live(&storage),
                "{source}: the database must be left as it was"
            );
        }
    }

    #[test]
    fn a_backup_gives_up_on_a_source_that_stays_locked() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("locked.db");
        let path = path.to_str().unwrap().to_string();
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                "PRAGMA journal_mode = DELETE; CREATE TABLE t (v); INSERT INTO t VALUES (1);",
            )
            .unwrap();
        }
        // Another connection holds the file exclusively for the whole copy.
        let holder = Connection::open(&path).unwrap();
        holder
            .execute_batch("BEGIN EXCLUSIVE; INSERT INTO t VALUES (2);")
            .unwrap();

        // The copier keeps the connection's default busy timeout, so a busy
        // step waits inside SQLite too, and the patience counts that time.
        let (done, outcome) = std::sync::mpsc::channel();
        let copier_path = path.clone();
        std::thread::spawn(move || {
            let source = Connection::open(&copier_path).unwrap();
            let mut dest = Connection::open_in_memory().unwrap();
            let result = rusqlite::backup::Backup::new(&source, &mut dest)
                .map_err(DynoxideError::from)
                .and_then(|backup| run_backup(&backup));
            let _ = done.send(result.map_err(|e| e.to_string()));
        });

        // The first busy step waits out SQLite's busy timeout (5 s), which
        // uses up the whole patience, so the copy gives up after about five
        // seconds.
        let result = outcome
            .recv_timeout(std::time::Duration::from_secs(15))
            .expect("a backup of a locked source must give up within its patience");
        let err = result.expect_err("the source stayed locked, so the copy must fail");
        assert!(err.contains("locked") || err.contains("busy"), "{err}");
        drop(holder);
    }

    /// A source locked briefly by another connection, released after `hold`.
    fn briefly_locked_source(hold: std::time::Duration) -> (tempfile::TempDir, String) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("briefly-locked.db");
        let path = path.to_str().unwrap().to_string();
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                "PRAGMA journal_mode = DELETE; CREATE TABLE t (v); INSERT INTO t VALUES (1);",
            )
            .unwrap();
        }
        let (locked, is_locked) = std::sync::mpsc::channel();
        let holder_path = path.clone();
        std::thread::spawn(move || {
            let holder = Connection::open(&holder_path).unwrap();
            holder
                .execute_batch("BEGIN EXCLUSIVE; INSERT INTO t VALUES (2);")
                .unwrap();
            let _ = locked.send(());
            std::thread::sleep(hold);
            holder.execute_batch("COMMIT").unwrap();
        });
        is_locked.recv().unwrap();
        (dir, path)
    }

    fn copy_rows(source: &Connection) -> Result<i64> {
        let mut dest = Connection::open_in_memory().unwrap();
        {
            let backup = rusqlite::backup::Backup::new(source, &mut dest)?;
            run_backup(&backup)?;
        }
        Ok(dest.query_row("SELECT COUNT(*) FROM t", [], |row| row.get(0))?)
    }

    #[test]
    fn a_backup_waits_out_a_short_lock() {
        let (_dir, path) = briefly_locked_source(std::time::Duration::from_millis(50));
        // SQLite's own busy wait covers a short lock.
        let source = Connection::open(&path).unwrap();
        assert_eq!(
            copy_rows(&source).unwrap(),
            2,
            "the copy sees the committed row"
        );
    }

    #[test]
    fn a_backup_retries_a_lock_that_clears() {
        let (_dir, path) = briefly_locked_source(std::time::Duration::from_millis(50));
        // With no busy wait inside SQLite, the retry loop is what waits.
        let source = Connection::open(&path).unwrap();
        source.busy_timeout(std::time::Duration::ZERO).unwrap();
        assert_eq!(
            copy_rows(&source).unwrap(),
            2,
            "the copy sees the committed row"
        );
    }

    #[test]
    fn a_backup_watch_times_a_busy_spell_from_the_step_that_found_it() {
        let patience = std::time::Duration::from_secs(5);
        let t0 = std::time::Instant::now();
        let at = |ms: u64| t0 + std::time::Duration::from_millis(ms);
        let mut watch = BackupWatch::default();
        // The first busy step spent 4.9 s waiting inside SQLite: still patient.
        assert_eq!(
            watch.observe(BackupStep::Busy, at(0), at(4_900), patience),
            BackupNext::Pause
        );
        // The next busy step ends past five seconds from the first one's start.
        assert_eq!(
            watch.observe(BackupStep::Busy, at(4_910), at(5_000), patience),
            BackupNext::GiveUpLocked
        );
        // Progress ends a spell, so the next busy spell is timed afresh.
        let mut watch = BackupWatch::default();
        assert_eq!(
            watch.observe(BackupStep::Busy, at(0), at(4_000), patience),
            BackupNext::Pause
        );
        assert_eq!(
            watch.observe(
                BackupStep::More { remaining: 10 },
                at(4_010),
                at(4_020),
                patience
            ),
            BackupNext::Step
        );
        assert_eq!(
            watch.observe(BackupStep::Busy, at(4_030), at(8_000), patience),
            BackupNext::Pause
        );
        assert_eq!(
            watch.observe(BackupStep::Done, at(8_010), at(8_020), patience),
            BackupNext::Finish
        );
    }

    #[test]
    fn a_backup_watch_gives_up_on_a_copy_that_keeps_starting_over() {
        let patience = std::time::Duration::from_secs(5);
        let t = std::time::Instant::now();
        let mut watch = BackupWatch::default();
        assert_eq!(
            watch.observe(BackupStep::More { remaining: 100 }, t, t, patience),
            BackupNext::Step
        );
        // Steady progress isn't a restart.
        assert_eq!(
            watch.observe(BackupStep::More { remaining: 50 }, t, t, patience),
            BackupNext::Step
        );
        // Each jump back up is a restart; the limit's worth are tolerated,
        // each followed by a pause.
        for _ in 0..BACKUP_RESTART_LIMIT {
            assert_eq!(
                watch.observe(BackupStep::More { remaining: 100 }, t, t, patience),
                BackupNext::Pause
            );
            assert_eq!(
                watch.observe(BackupStep::More { remaining: 50 }, t, t, patience),
                BackupNext::Step
            );
        }
        assert_eq!(
            watch.observe(BackupStep::More { remaining: 100 }, t, t, patience),
            BackupNext::GiveUpRestarting
        );
    }

    #[test]
    fn a_backup_watch_counts_a_copy_that_starts_over_at_the_same_place() {
        // A source changed between every step starts over each time, and the
        // first hundred pages copied again leave the same count remaining as
        // the step before: SQLite reports 302, 302, 302... for a 402-page
        // source, so a restart is a count that doesn't fall.
        let patience = std::time::Duration::from_secs(5);
        let t = std::time::Instant::now();
        let mut watch = BackupWatch::default();
        assert_eq!(
            watch.observe(BackupStep::More { remaining: 302 }, t, t, patience),
            BackupNext::Step
        );
        // Each restart within the limit pauses before the next step, so a
        // short burst of writes to the source doesn't use the limit up at once.
        for restart in 1..=BACKUP_RESTART_LIMIT {
            assert_eq!(
                watch.observe(BackupStep::More { remaining: 302 }, t, t, patience),
                BackupNext::Pause,
                "restart {restart}"
            );
        }
        assert_eq!(
            watch.observe(BackupStep::More { remaining: 302 }, t, t, patience),
            BackupNext::GiveUpRestarting
        );
    }

    #[test]
    fn a_backup_of_a_source_changed_between_steps_gives_up() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("changing.db");
        let path = path.to_str().unwrap().to_string();
        let writer = Connection::open(&path).unwrap();
        writer
            .execute_batch(
                "PRAGMA journal_mode = DELETE; CREATE TABLE t (v); \
                 WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 400) \
                 INSERT INTO t SELECT zeroblob(3000) FROM n;",
            )
            .unwrap();
        let source = Connection::open(&path).unwrap();
        let mut dest = Connection::open_in_memory().unwrap();
        let backup = rusqlite::backup::Backup::new(&source, &mut dest).unwrap();
        let patience = std::time::Duration::from_secs(5);
        let mut watch = BackupWatch::default();
        let mut outcome = None;
        // Another connection changes the source between every pair of steps,
        // which is what makes SQLite start the copy over. The new value must
        // differ from the old: SQLite leaves a page alone when a write would
        // put back the bytes already there, and the copy then carries on.
        for step in 0..(2 * BACKUP_RESTART_LIMIT + 10) {
            let t = std::time::Instant::now();
            match watch.observe(backup_step(&backup).unwrap(), t, t, patience) {
                BackupNext::Step | BackupNext::Pause => {}
                other => {
                    outcome = Some((step, other));
                    break;
                }
            }
            writer
                .execute("UPDATE t SET v = randomblob(3000) WHERE rowid = 1", [])
                .unwrap();
        }
        let (step, next) = outcome.expect("a copy that keeps starting over must give up");
        assert_eq!(next, BackupNext::GiveUpRestarting);
        assert!(
            step <= BACKUP_RESTART_LIMIT + 1,
            "gave up after {step} steps, not at the restart limit"
        );
    }

    #[test]
    fn a_restore_leaves_its_source_file_unchanged() {
        let (_dir, path) = v9_snapshot_path();
        write_v9_database(&path, 0);
        let before = std::fs::read(&path).unwrap();

        let mut storage = Storage::memory().unwrap();
        storage.restore_from(&path).unwrap();
        drop(storage);

        assert_eq!(std::fs::read(&path).unwrap(), before);
        assert_eq!(recorded_version(&Connection::open(&path).unwrap()), "9");
    }

    fn busy_timeout_ms(conn: &Connection) -> i64 {
        conn.query_row("PRAGMA busy_timeout", [], |r| r.get(0))
            .unwrap()
    }

    /// The busy timeout the last open on this thread ran its migrations
    /// under, and the one the connection it handed out has.
    fn open_and_after(storage: &Storage) -> (Option<i64>, i64) {
        (
            OPENED_WITH_BUSY_TIMEOUT_MS.take(),
            busy_timeout_ms(storage.conn()),
        )
    }

    /// A database file waits 30 seconds for a lock another process holds
    /// while it opens and brings the file up to date, and five once it is
    /// open, so a request held up by another process gives up after five
    /// seconds rather than holding every other request up behind it.
    #[test]
    fn a_database_file_waits_thirty_seconds_for_a_lock_while_opening_and_five_after() {
        let (_dir, path) = v9_snapshot_path();
        let storage = Storage::new(&path).unwrap();
        assert_eq!(open_and_after(&storage), (Some(30_000), 5_000));
        // An in-memory database has no other process to wait for, and keeps
        // the connection's default throughout.
        let memory = Storage::memory().unwrap();
        assert_eq!(open_and_after(&memory), (Some(5_000), 5_000));
    }

    /// How many statements the connection is holding prepared. Each one the
    /// statement cache keeps stays prepared until it is evicted, so after the
    /// cache is offered more distinct statements than it can hold, this is
    /// its capacity.
    fn statements_kept_after_overfilling(storage: &Storage) -> usize {
        storage.conn.flush_prepared_statement_cache();
        for i in 0..STATEMENT_CACHE_CAPACITY + 20 {
            storage.conn.prepare_cached(&format!("SELECT {i}")).unwrap();
        }
        let mut count = 0;
        // SAFETY: the handle is the live connection `storage` owns, and
        // sqlite3_next_stmt only walks its list of prepared statements; nothing
        // is prepared or finalised on it while the loop runs.
        unsafe {
            let db = storage.conn.handle();
            let mut stmt = rusqlite::ffi::sqlite3_next_stmt(db, std::ptr::null_mut());
            while !stmt.is_null() {
                count += 1;
                stmt = rusqlite::ffi::sqlite3_next_stmt(db, stmt);
            }
        }
        count
    }

    #[test]
    fn a_database_keeps_as_many_prepared_statements_as_the_cache_capacity() {
        assert_eq!(
            statements_kept_after_overfilling(&Storage::memory().unwrap()),
            STATEMENT_CACHE_CAPACITY
        );
        let (_dir, path) = v9_snapshot_path();
        assert_eq!(
            statements_kept_after_overfilling(&Storage::new(&path).unwrap()),
            STATEMENT_CACHE_CAPACITY
        );
    }

    #[cfg(feature = "_has-encryption")]
    #[test]
    fn an_encrypted_database_keeps_as_many_prepared_statements_as_the_cache_capacity() {
        const KEY: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";
        let (_dir, path) = v9_snapshot_path();
        let storage = Storage::new_encrypted(&path, KEY).unwrap();
        assert_eq!(
            statements_kept_after_overfilling(&storage),
            STATEMENT_CACHE_CAPACITY
        );
    }

    #[cfg(feature = "_has-encryption")]
    #[test]
    fn an_encrypted_database_file_waits_thirty_seconds_for_a_lock_while_opening_and_five_after() {
        const KEY: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";
        let (_dir, path) = v9_snapshot_path();
        let storage = Storage::new_encrypted(&path, KEY).unwrap();
        assert_eq!(open_and_after(&storage), (Some(30_000), 5_000));
    }

    /// A second process opening a file while the first holds its write lock
    /// part way through a migration waits for the lock, then finds the
    /// migration done and leaves it alone. The pause before the first commits
    /// only makes it likely the second is already waiting; the outcome is the
    /// same either way, and how long the second will wait is the test above.
    #[test]
    fn a_second_open_waits_for_a_migration_another_holds_then_finds_it_done() {
        let (_dir, path) = v9_snapshot_path();
        write_v9_database(&path, 0);
        let stale_index = gsi_rows(&Connection::open(&path).unwrap(), "byKey");

        // The first open, part way through: it holds the write lock and has
        // finished the work and recorded the version, but not yet committed.
        // Its work leaves a size no recompute would give, so a second
        // recompute would show.
        let first = Connection::open(&path).unwrap();
        first.execute_batch("BEGIN IMMEDIATE").unwrap();
        first
            .execute_batch(&format!(
                "UPDATE \"Vec\" SET item_size = 1;
                 UPDATE _config SET value = '{SCHEMA_VERSION}' WHERE key = 'schema_version';"
            ))
            .unwrap();

        let (started, starting) = std::sync::mpsc::channel();
        let second_path = path.clone();
        let second = std::thread::spawn(move || {
            started.send(()).unwrap();
            let storage = Storage::new(&second_path)?;
            Ok::<_, DynoxideError>((
                recorded_version(storage.conn()),
                vec_size(storage.conn()),
                gsi_rows(storage.conn(), "byKey"),
            ))
        });
        starting.recv().unwrap();
        std::thread::sleep(std::time::Duration::from_millis(200));
        first.execute_batch("COMMIT").unwrap();

        let (version, size, index) = second.join().unwrap().unwrap();
        assert_eq!(version, SCHEMA_VERSION.to_string());
        assert_eq!(
            size, 1,
            "the second open must not recompute the sizes again"
        );
        assert_eq!(
            index, stale_index,
            "the second open must not rebuild the index the first left"
        );
    }

    /// A database that records no version, as the browser build left one
    /// from Dynoxide 0.10 to 0.13, is taken through every step on open rather
    /// than taken to be current. It already has every column and index the
    /// earlier steps add, so this also shows each of them leaves those alone.
    #[test]
    fn a_database_that_records_no_version_is_brought_up_to_date() {
        let (_dir, path) = v9_snapshot_path();
        write_v9_database(&path, 0);
        let table_id = |conn: &Connection| -> String {
            conn.query_row(
                "SELECT table_id FROM _tables WHERE table_name = 'Legacy'",
                [],
                |r| r.get(0),
            )
            .unwrap()
        };
        let (stale_size, id_before) = {
            let conn = Connection::open(&path).unwrap();
            conn.execute("DELETE FROM _config WHERE key = 'schema_version'", [])
                .unwrap();
            (vec_size(&conn), table_id(&conn))
        };

        let storage = Storage::new(&path).unwrap();
        assert_eq!(recorded_version(storage.conn()), SCHEMA_VERSION.to_string());
        assert_eq!(
            vec_size(storage.conn()),
            stale_size - 7,
            "vector table sizes are recomputed"
        );
        let composite = crate::actions::gsi::composite_key_string(&[
            &AttributeValue::S("m".into()),
            &AttributeValue::S("2".into()),
        ])
        .unwrap();
        assert!(
            gsi_rows(storage.conn(), "byKey")
                .iter()
                .any(|[_, gsi_sk, _, _, _]| *gsi_sk == composite),
            "multi-attribute indexes are rebuilt"
        );
        assert_eq!(table_id(storage.conn()), id_before, "a table keeps its id");
        drop(storage);

        let db = crate::Database::new(&path).unwrap();
        let item = db
            .get_item(
                serde_json::from_value(serde_json::json!({
                    "TableName": "Legacy",
                    "Key": {"pk": {"S": "1"}}
                }))
                .unwrap(),
            )
            .unwrap()
            .item;
        assert!(item.is_some(), "the items read back");
    }

    /// Record a version one past this build's in the database at `conn`, as a
    /// newer build would have, and fold the WAL into the file, so the file's
    /// bytes are the whole database.
    fn stamp_newer(conn: &Connection) {
        conn.execute(
            "UPDATE _config SET value = ?1 WHERE key = 'schema_version'",
            [(SCHEMA_VERSION + 1).to_string()],
        )
        .unwrap();
        conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))
            .unwrap();
    }

    /// A database at `path` as a newer build would have left it.
    fn write_newer_database(path: &str) {
        drop(crate::Database::new(path).unwrap());
        stamp_newer(&Connection::open(path).unwrap());
    }

    fn assert_refused_as_newer(err: DynoxideError) {
        let message = err.to_string();
        assert_eq!(
            message,
            crate::storage_backend::schema::newer_than_this_build(SCHEMA_VERSION + 1)
        );
        assert!(
            message.contains(&format!("schema version {}", SCHEMA_VERSION + 1))
                && message.contains(&format!("up to schema version {SCHEMA_VERSION}")),
            "{message}"
        );
    }

    #[test]
    fn a_database_a_newer_build_wrote_is_refused_and_left_as_it_was() {
        let (_dir, path) = v9_snapshot_path();
        write_newer_database(&path);
        let before = std::fs::read(&path).unwrap();

        assert_refused_as_newer(Storage::new(&path).map(drop).unwrap_err());
        assert_refused_as_newer(crate::Database::new(&path).map(drop).unwrap_err());

        assert_eq!(std::fs::read(&path).unwrap(), before);
        assert_eq!(
            recorded_version(&Connection::open(&path).unwrap()),
            (SCHEMA_VERSION + 1).to_string()
        );
    }

    /// The newer build's stamp may still be in the `-wal` file, not folded
    /// into the main file, when another connection holds the database open.
    /// It is read from there, and the refusal leaves both files as they were.
    #[test]
    fn a_newer_stamp_still_in_the_wal_is_refused_and_both_files_are_left_as_they_were() {
        let (_dir, path) = v9_snapshot_path();
        drop(crate::Database::new(&path).unwrap());
        let writer = Connection::open(&path).unwrap();
        writer
            .execute_batch("PRAGMA wal_autocheckpoint = 0")
            .unwrap();
        writer
            .execute(
                "UPDATE _config SET value = ?1 WHERE key = 'schema_version'",
                [(SCHEMA_VERSION + 1).to_string()],
            )
            .unwrap();
        let wal = format!("{path}-wal");
        let main_before = std::fs::read(&path).unwrap();
        let wal_before = std::fs::read(&wal).unwrap();
        assert!(!wal_before.is_empty(), "the stamp is in the WAL");

        assert_refused_as_newer(Storage::new(&path).map(drop).unwrap_err());
        assert_refused_as_newer(crate::Database::new(&path).map(drop).unwrap_err());

        assert_eq!(std::fs::read(&path).unwrap(), main_before);
        assert_eq!(std::fs::read(&wal).unwrap(), wal_before);
        assert_eq!(recorded_version(&writer), (SCHEMA_VERSION + 1).to_string());
    }

    #[cfg(feature = "_has-encryption")]
    #[test]
    fn an_encrypted_database_a_newer_build_wrote_is_refused_and_left_as_it_was() {
        const KEY: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";
        let (_dir, path) = v9_snapshot_path();
        drop(crate::Database::new_encrypted(&path, KEY).unwrap());
        {
            let conn = Connection::open(&path).unwrap();
            conn.pragma_update(None, "key", format!("x'{KEY}'"))
                .unwrap();
            stamp_newer(&conn);
        }
        let before = std::fs::read(&path).unwrap();

        assert_refused_as_newer(
            crate::Database::new_encrypted(&path, KEY)
                .map(drop)
                .unwrap_err(),
        );

        assert_eq!(std::fs::read(&path).unwrap(), before);
    }

    #[test]
    fn a_restore_refuses_a_snapshot_a_newer_build_wrote() {
        let (_dir, path) = v9_snapshot_path();
        write_newer_database(&path);
        let before = std::fs::read(&path).unwrap();

        let mut storage = Storage::memory().unwrap();
        mark_live(&storage);
        assert_refused_as_newer(storage.restore_from(&path).unwrap_err());
        assert!(still_live(&storage), "the database must be left as it was");
        assert_eq!(recorded_version(storage.conn()), SCHEMA_VERSION.to_string());
        drop(storage);

        assert_eq!(std::fs::read(&path).unwrap(), before);
    }

    #[test]
    fn test_wal_mode_enabled() {
        let storage = test_storage();
        let mode: String = storage
            .conn()
            .query_row("PRAGMA journal_mode", [], |row| row.get(0))
            .unwrap();
        // In-memory databases may report "memory" instead of "wal"
        assert!(mode == "wal" || mode == "memory", "Got mode: {mode}");
    }

    #[test]
    fn test_table_metadata_crud() {
        let storage = test_storage();

        // Initially no tables
        assert!(!storage.table_exists("TestTable").unwrap());
        assert!(storage.list_table_names().unwrap().is_empty());

        // Insert metadata
        storage
            .insert_table_metadata(&CreateTableMetadata {
                table_name: "TestTable",
                key_schema: r#"[{"AttributeName":"pk","KeyType":"HASH"}]"#,
                attribute_definitions: r#"[{"AttributeName":"pk","AttributeType":"S"}]"#,
                created_at: 1000000,
                ..Default::default()
            })
            .unwrap();

        assert!(storage.table_exists("TestTable").unwrap());
        assert_eq!(storage.list_table_names().unwrap(), vec!["TestTable"]);

        // Get metadata
        let meta = storage.get_table_metadata("TestTable").unwrap().unwrap();
        assert_eq!(meta.table_name, "TestTable");
        assert_eq!(meta.table_status, "ACTIVE");
        assert_eq!(meta.created_at, 1000000);

        // Delete metadata
        assert!(storage.delete_table_metadata("TestTable").unwrap());
        assert!(!storage.table_exists("TestTable").unwrap());
    }

    #[test]
    fn test_create_and_drop_data_table() {
        let storage = test_storage();
        storage
            .create_data_table(DataTable::named("MyTable"))
            .unwrap();

        // Should be able to insert into it
        storage
            .put_item(
                DataTable::named("MyTable"),
                "pk1",
                "",
                r#"{"pk":{"S":"pk1"}}"#,
                10,
            )
            .unwrap();

        let item = storage
            .get_item(DataTable::named("MyTable"), "pk1", "")
            .unwrap();
        assert!(item.is_some());

        storage
            .drop_data_table(DataTable::named("MyTable"))
            .unwrap();
    }

    #[test]
    fn test_item_crud() {
        let storage = test_storage();
        storage
            .create_data_table(DataTable::named("Items"))
            .unwrap();

        // Put item
        let old = storage
            .put_item(
                DataTable::named("Items"),
                "user#1",
                "profile",
                r#"{"name":{"S":"Alice"}}"#,
                20,
            )
            .unwrap();
        assert!(old.is_none()); // No previous item

        // Get item
        let item = storage
            .get_item(DataTable::named("Items"), "user#1", "profile")
            .unwrap();
        assert_eq!(item.unwrap(), r#"{"name":{"S":"Alice"}}"#);

        // Replace item (returns old)
        let old = storage
            .put_item(
                DataTable::named("Items"),
                "user#1",
                "profile",
                r#"{"name":{"S":"Bob"}}"#,
                18,
            )
            .unwrap();
        assert_eq!(old.unwrap(), r#"{"name":{"S":"Alice"}}"#);

        // Delete item
        let deleted = storage
            .delete_item(DataTable::named("Items"), "user#1", "profile")
            .unwrap();
        assert_eq!(deleted.unwrap(), r#"{"name":{"S":"Bob"}}"#);

        // Item should be gone
        assert!(
            storage
                .get_item(DataTable::named("Items"), "user#1", "profile")
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn test_query_items() {
        let storage = test_storage();
        storage
            .create_data_table(DataTable::named("Orders"))
            .unwrap();

        // Insert several items for the same partition key
        for i in 1..=5 {
            let sk = format!("order#{i:03}");
            let json = format!(r#"{{"id":{{"N":"{i}"}}}}"#);
            storage
                .put_item(DataTable::named("Orders"), "user#1", &sk, &json, 10)
                .unwrap();
        }

        // Query all for partition key
        let results = storage
            .query_items(
                DataTable::named("Orders"),
                "user#1",
                &QueryParams {
                    forward: true,
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(results.len(), 5);
        assert_eq!(results[0].1, "order#001"); // Sorted ascending

        // Query with limit
        let results = storage
            .query_items(
                DataTable::named("Orders"),
                "user#1",
                &QueryParams {
                    forward: true,
                    limit: Some(2),
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(results.len(), 2);

        // Query reverse
        let results = storage
            .query_items(
                DataTable::named("Orders"),
                "user#1",
                &QueryParams {
                    forward: false,
                    limit: Some(2),
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].1, "order#005"); // Sorted descending
    }

    #[test]
    fn test_scan_items() {
        let storage = test_storage();
        storage
            .create_data_table(DataTable::named("ScanTest"))
            .unwrap();

        storage
            .put_item(DataTable::named("ScanTest"), "a", "1", r#"{}"#, 2)
            .unwrap();
        storage
            .put_item(DataTable::named("ScanTest"), "b", "2", r#"{}"#, 2)
            .unwrap();
        storage
            .put_item(DataTable::named("ScanTest"), "c", "3", r#"{}"#, 2)
            .unwrap();

        let results = storage
            .scan_items(DataTable::named("ScanTest"), &Default::default())
            .unwrap();
        assert_eq!(results.len(), 3);

        // Scan with limit
        let results = storage
            .scan_items(
                DataTable::named("ScanTest"),
                &ScanParams {
                    limit: Some(2),
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(results.len(), 2);

        // Scan with pagination
        let results = storage
            .scan_items(
                DataTable::named("ScanTest"),
                &ScanParams {
                    limit: Some(2),
                    exclusive_start_pk: Some("a"),
                    exclusive_start_sk: Some("1"),
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].0, "b"); // Skipped "a"
    }

    #[test]
    fn test_count_items() {
        let storage = test_storage();
        storage
            .create_data_table(DataTable::named("CountTest"))
            .unwrap();

        assert_eq!(
            storage.count_items(DataTable::named("CountTest")).unwrap(),
            0
        );

        storage
            .put_item(DataTable::named("CountTest"), "a", "", r#"{}"#, 2)
            .unwrap();
        storage
            .put_item(DataTable::named("CountTest"), "b", "", r#"{}"#, 2)
            .unwrap();

        assert_eq!(
            storage.count_items(DataTable::named("CountTest")).unwrap(),
            2
        );
    }

    #[test]
    fn test_gsi_table_lifecycle() {
        let storage = test_storage();
        storage
            .create_gsi_table(&IndexTable::named("Orders", IndexKind::Gsi, "ByDate"))
            .unwrap();

        // Should be able to write to the GSI table via raw SQL
        let gsi_name = "Orders::gsi::ByDate";
        let sql = format!(
            "INSERT INTO \"{}\" (gsi_pk, gsi_sk, tie_hash, table_pk, table_sk, item_json, partition_hash) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            gsi_name.replace('"', "\"\"")
        );
        storage
            .conn()
            .execute(
                &sql,
                params![
                    "2024-01-01",
                    "001",
                    index_tie_hash(&["user#1", "order#001"]),
                    "user#1",
                    "order#001",
                    r#"{}"#,
                    index_partition_hash(&["2024-01-01"])
                ],
            )
            .unwrap();

        storage
            .drop_gsi_table(&IndexTable::named("Orders", IndexKind::Gsi, "ByDate"))
            .unwrap();
    }

    #[test]
    fn test_nonexistent_table_metadata() {
        let storage = test_storage();
        assert!(storage.get_table_metadata("Nonexistent").unwrap().is_none());
        assert!(!storage.delete_table_metadata("Nonexistent").unwrap());
    }

    #[test]
    fn test_metadata_cache_hit() {
        let storage = test_storage();
        storage
            .insert_table_metadata(&CreateTableMetadata {
                table_name: "CacheTest",
                key_schema: r#"[{"AttributeName":"pk","KeyType":"HASH"}]"#,
                attribute_definitions: r#"[{"AttributeName":"pk","AttributeType":"S"}]"#,
                created_at: 1000000,
                ..Default::default()
            })
            .unwrap();

        // First call populates cache
        let meta1 = storage.get_table_metadata("CacheTest").unwrap().unwrap();
        assert_eq!(meta1.table_name, "CacheTest");

        // Second call should hit cache (same result)
        let meta2 = storage.get_table_metadata("CacheTest").unwrap().unwrap();
        assert_eq!(meta2.table_name, "CacheTest");
        assert_eq!(meta1.created_at, meta2.created_at);

        // Cache should have the entry
        assert!(storage.metadata_cache.borrow().contains_key("CacheTest"));
    }

    #[test]
    fn test_metadata_cache_invalidated_on_delete() {
        let storage = test_storage();
        storage
            .insert_table_metadata(&CreateTableMetadata {
                table_name: "DelCache",
                key_schema: r#"[{"AttributeName":"pk","KeyType":"HASH"}]"#,
                attribute_definitions: r#"[{"AttributeName":"pk","AttributeType":"S"}]"#,
                created_at: 1000000,
                ..Default::default()
            })
            .unwrap();

        // Populate cache
        storage.get_table_metadata("DelCache").unwrap();
        assert!(storage.metadata_cache.borrow().contains_key("DelCache"));

        // Delete should invalidate cache
        storage.delete_table_metadata("DelCache").unwrap();
        assert!(!storage.metadata_cache.borrow().contains_key("DelCache"));
    }

    #[test]
    fn test_metadata_cache_invalidated_on_stream_enable() {
        let storage = test_storage();
        storage
            .insert_table_metadata(&CreateTableMetadata {
                table_name: "StreamCache",
                key_schema: r#"[{"AttributeName":"pk","KeyType":"HASH"}]"#,
                attribute_definitions: r#"[{"AttributeName":"pk","AttributeType":"S"}]"#,
                created_at: 1000000,
                ..Default::default()
            })
            .unwrap();

        // Populate cache
        let meta = storage.get_table_metadata("StreamCache").unwrap().unwrap();
        assert!(!meta.stream_enabled);

        // Enable stream should invalidate cache
        storage
            .enable_stream("StreamCache", "NEW_AND_OLD_IMAGES", "2024-01-01T00:00:00")
            .unwrap();
        assert!(!storage.metadata_cache.borrow().contains_key("StreamCache"));

        // Next get should reflect the change
        let meta = storage.get_table_metadata("StreamCache").unwrap().unwrap();
        assert!(meta.stream_enabled);
    }

    #[test]
    fn test_metadata_cache_invalidated_on_ttl_update() {
        let storage = test_storage();
        storage
            .insert_table_metadata(&CreateTableMetadata {
                table_name: "TtlCache",
                key_schema: r#"[{"AttributeName":"pk","KeyType":"HASH"}]"#,
                attribute_definitions: r#"[{"AttributeName":"pk","AttributeType":"S"}]"#,
                created_at: 1000000,
                ..Default::default()
            })
            .unwrap();

        // Populate cache
        let meta = storage.get_table_metadata("TtlCache").unwrap().unwrap();
        assert!(!meta.ttl_enabled);

        // Update TTL should invalidate cache
        storage
            .update_ttl_config("TtlCache", Some("expires_at"), true)
            .unwrap();
        assert!(!storage.metadata_cache.borrow().contains_key("TtlCache"));

        // Next get should reflect the change
        let meta = storage.get_table_metadata("TtlCache").unwrap().unwrap();
        assert!(meta.ttl_enabled);
        assert_eq!(meta.ttl_attribute, Some("expires_at".to_string()));
    }

    #[test]
    fn test_num_to_buffer_zero() {
        // numToBuffer("0") → [0x80]
        assert_eq!(num_to_buffer("0"), vec![0x80]);
        assert_eq!(num_to_buffer("-0"), vec![0x80]);
    }

    #[test]
    fn test_hash_prefix_string_keys() {
        // Verify known hash prefixes for string keys used in scan tests.
        // These specific values determine which segment items land in.
        let h1 = compute_hash_prefix(&AttributeValue::S("3635".into()));
        let h2 = compute_hash_prefix(&AttributeValue::S("228".into()));
        let h3 = compute_hash_prefix(&AttributeValue::S("1668".into()));
        let h4 = compute_hash_prefix(&AttributeValue::S("3435".into()));

        // With TotalSegments=4096, "3635" and "228" are in segment 0, "1668"
        // in segment 1 and "3435" in segment 4.
        for (hash, segment) in [(&h1, 0), (&h2, 0), (&h3, 1), (&h4, 4)] {
            assert!(
                hash_in_segment(hash, segment, 4096),
                "{hash} should be in segment {segment}"
            );
            assert!(!hash_in_segment(hash, segment + 1, 4096), "{hash}");
        }
    }

    #[test]
    fn a_key_string_read_back_hashes_as_the_key_did() {
        let mut keys: Vec<AttributeValue> = [
            "0",
            "-0",
            "1",
            "-1",
            "12300",
            "1.23e4",
            "0.000123",
            "-0.5",
            "123.4560",
            "99999999999999999999999999999999999999",
            "-1E-130",
            "9.9E125",
        ]
        .iter()
        .map(|n| AttributeValue::N((*n).to_string()))
        .collect();
        keys.extend(["", "a", "item-0042", "ü:é"].map(|s| AttributeValue::S(s.into())));
        keys.extend([vec![], vec![0u8], vec![0xff, 0x00, 0x10]].map(AttributeValue::B));
        for key in keys {
            let stored = key.to_key_string().unwrap();
            let read_back = crate::types::key_value_from_key_string(&stored)
                .unwrap_or_else(|| panic!("{stored} did not read back"));
            assert_eq!(
                compute_hash_prefix(&read_back),
                compute_hash_prefix(&key),
                "{key:?} via {stored}"
            );
        }
        assert!(crate::types::key_value_from_key_string("X:1").is_none());
        assert!(crate::types::key_value_from_key_string("N:12").is_none());
    }

    #[test]
    fn test_hash_prefix_number_keys() {
        // Verify number key hash prefixes from scan tests.
        // "251" must be in segment 1 (bucket 1) with TotalSegments=4096
        let h1 = compute_hash_prefix(&AttributeValue::N("251".into()));
        assert!(hash_in_segment(&h1, 1, 4096), "251: {h1}");
        assert!(!hash_in_segment(&h1, 0, 4096), "251: {h1}");

        // "2388" must be in segment 4095, the last
        let h2 = compute_hash_prefix(&AttributeValue::N("2388".into()));
        assert!(hash_in_segment(&h2, 4095, 4096), "2388: {h2}");
        assert!(!hash_in_segment(&h2, 4094, 4096), "2388: {h2}");
    }

    #[test]
    fn the_tie_digest_is_the_salted_md5_of_the_key_bytes() {
        // Each expected value is MD5 of "Outliers" followed by the key's
        // UTF-8, worked out with a separate MD5 implementation.
        assert_eq!(
            index_tie_hash(&["S:row-b"]),
            "1d98e9f3fe40b7983dd361d8a0a4c2b1"
        );
        assert_eq!(
            index_tie_hash(&["S:k00"]),
            "02e7bef35cb168bccc14ad7f8dcfd0eb"
        );
        // Two key values run together with nothing between them.
        assert_eq!(
            index_tie_hash(&["S:tie", "S:row-a"]),
            "7f4723d62a1b04f58191538e6438c479"
        );
        assert_eq!(
            index_tie_hash(&["S:tierow-a"]),
            index_tie_hash(&["S:tie", "S:row-a"])
        );
    }

    #[test]
    fn a_digest_is_written_in_hex_as_the_formatter_writes_it() {
        let mut digests = vec![
            md5::Digest([0x00; 16]),
            md5::Digest([0xff; 16]),
            md5::Digest(std::array::from_fn(|i| i as u8)),
            md5::Digest(std::array::from_fn(|i| 0xf0 | i as u8)),
            md5::Digest(std::array::from_fn(|i| (i as u8) << 4)),
        ];
        digests.extend((0..=255u8).map(|n| md5::compute([n])));
        digests.extend(["", "Outliers", "S:row-b", "Outliersrow-b"].map(md5::compute));
        assert_eq!(digests.len(), 265);
        for digest in digests {
            let hex = lower_hex_digest(digest);
            assert_eq!(hex, format!("{digest:x}"));
            assert_eq!(hex.len(), 32);
        }
    }

    /// Charges of segments of empty tables, in half units, by partitions and
    /// segments: an empty segment costs half a unit for each partition its
    /// digests reach. Captured eu-west-2 and us-east-1, 2026-11-06, on demand
    /// (four partitions) and provisioned 3000/1000, 3000/2000, 3000/3000 and
    /// 12000/4000.
    const EMPTY_SEGMENT_HALF_UNITS: [(u32, u32, &[u32]); 70] = [
        (4, 1, &[4]),
        (4, 2, &[3, 2]),
        (4, 3, &[2, 2, 2]),
        (4, 4, &[1, 1, 1, 1]),
        (4, 5, &[1, 2, 2, 2, 1]),
        (4, 6, &[1, 2, 1, 1, 2, 1]),
        (4, 7, &[1, 2, 1, 2, 1, 2, 1]),
        (4, 8, &[1, 1, 2, 1, 2, 1, 2, 1]),
        (4, 10, &[1, 1, 2, 1, 1, 2, 1, 2, 1, 1]),
        (4, 12, &[1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1]),
        (4, 16, &[1, 1, 1, 1, 2, 1, 1, 1, 2, 1, 1, 1, 2, 1, 1, 1]),
        (
            4,
            24,
            &[
                1, 1, 1, 1, 1, 1, 2, 1, 1, 1, 1, 1, 2, 1, 1, 1, 1, 1, 2, 1, 1, 1, 1, 1,
            ],
        ),
        (
            4,
            32,
            &[
                1, 1, 1, 1, 1, 1, 1, 1, 2, 1, 1, 1, 1, 1, 1, 1, 2, 1, 1, 1, 1, 1, 1, 1, 2, 1, 1, 1,
                1, 1, 1, 1,
            ],
        ),
        (
            4,
            64,
            &[
                1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 2, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
                1, 1, 1, 1, 2, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 2, 1, 1, 1, 1, 1, 1, 1,
                1, 1, 1, 1, 1, 1, 1, 1,
            ],
        ),
        (2, 1, &[2]),
        (2, 2, &[1, 1]),
        (2, 3, &[1, 2, 1]),
        (2, 4, &[1, 1, 2, 1]),
        (2, 5, &[1, 1, 2, 1, 1]),
        (2, 6, &[1, 1, 1, 2, 1, 1]),
        (2, 7, &[1, 1, 1, 2, 1, 1, 1]),
        (2, 8, &[1, 1, 1, 1, 2, 1, 1, 1]),
        (2, 10, &[1, 1, 1, 1, 1, 2, 1, 1, 1, 1]),
        (2, 12, &[1, 1, 1, 1, 1, 1, 2, 1, 1, 1, 1, 1]),
        (2, 16, &[1, 1, 1, 1, 1, 1, 1, 1, 2, 1, 1, 1, 1, 1, 1, 1]),
        (
            2,
            24,
            &[
                1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 2, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
            ],
        ),
        (
            2,
            32,
            &[
                1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 2, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
                1, 1, 1, 1,
            ],
        ),
        (
            2,
            64,
            &[
                1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
                1, 1, 1, 1, 2, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
                1, 1, 1, 1, 1, 1, 1, 1,
            ],
        ),
        (3, 1, &[3]),
        (3, 2, &[2, 2]),
        (3, 3, &[1, 1, 1]),
        (3, 4, &[1, 2, 2, 1]),
        (3, 5, &[1, 2, 1, 2, 1]),
        (3, 6, &[1, 1, 2, 1, 2, 1]),
        (3, 7, &[1, 1, 2, 1, 2, 1, 1]),
        (3, 8, &[1, 1, 2, 1, 1, 2, 1, 1]),
        (3, 10, &[1, 1, 1, 2, 1, 1, 2, 1, 1, 1]),
        (3, 12, &[1, 1, 1, 1, 2, 1, 1, 1, 2, 1, 1, 1]),
        (3, 16, &[1, 1, 1, 1, 1, 2, 1, 1, 1, 1, 2, 1, 1, 1, 1, 1]),
        (
            3,
            24,
            &[
                1, 1, 1, 1, 1, 1, 1, 1, 2, 1, 1, 1, 1, 1, 1, 1, 2, 1, 1, 1, 1, 1, 1, 1,
            ],
        ),
        (
            3,
            32,
            &[
                1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 2, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 2, 1, 1, 1, 1, 1, 1,
                1, 1, 1, 1,
            ],
        ),
        (
            3,
            64,
            &[
                1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 2, 1, 1, 1, 1, 1, 1,
                1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 2, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
                1, 1, 1, 1, 1, 1, 1, 1,
            ],
        ),
        (4, 1, &[4]),
        (4, 2, &[3, 2]),
        (4, 3, &[2, 2, 2]),
        (4, 4, &[1, 1, 1, 1]),
        (4, 5, &[1, 2, 2, 2, 1]),
        (4, 6, &[1, 2, 1, 1, 2, 1]),
        (4, 7, &[1, 2, 1, 2, 1, 2, 1]),
        (4, 8, &[1, 1, 2, 1, 2, 1, 2, 1]),
        (4, 10, &[1, 1, 2, 1, 1, 2, 1, 2, 1, 1]),
        (4, 12, &[1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1]),
        (4, 16, &[1, 1, 1, 1, 2, 1, 1, 1, 2, 1, 1, 1, 2, 1, 1, 1]),
        (
            4,
            24,
            &[
                1, 1, 1, 1, 1, 1, 2, 1, 1, 1, 1, 1, 2, 1, 1, 1, 1, 1, 2, 1, 1, 1, 1, 1,
            ],
        ),
        (
            4,
            32,
            &[
                1, 1, 1, 1, 1, 1, 1, 1, 2, 1, 1, 1, 1, 1, 1, 1, 2, 1, 1, 1, 1, 1, 1, 1, 2, 1, 1, 1,
                1, 1, 1, 1,
            ],
        ),
        (
            4,
            64,
            &[
                1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 2, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
                1, 1, 1, 1, 2, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 2, 1, 1, 1, 1, 1, 1, 1,
                1, 1, 1, 1, 1, 1, 1, 1,
            ],
        ),
        (8, 1, &[8]),
        (8, 2, &[5, 4]),
        (8, 3, &[3, 4, 3]),
        (8, 4, &[3, 3, 3, 2]),
        (8, 5, &[2, 3, 2, 3, 2]),
        (8, 6, &[2, 2, 3, 2, 2, 2]),
        (8, 7, &[2, 2, 2, 2, 2, 2, 2]),
        (8, 8, &[1, 1, 1, 1, 1, 1, 1, 1]),
        (8, 10, &[1, 2, 2, 2, 2, 1, 2, 2, 2, 1]),
        (8, 12, &[1, 2, 2, 1, 2, 2, 1, 2, 2, 1, 2, 1]),
        (8, 16, &[1, 1, 2, 1, 2, 1, 2, 1, 2, 1, 2, 1, 2, 1, 2, 1]),
        (
            8,
            24,
            &[
                1, 1, 1, 2, 1, 1, 2, 1, 1, 2, 1, 1, 2, 1, 1, 2, 1, 1, 2, 1, 1, 2, 1, 1,
            ],
        ),
        (
            8,
            32,
            &[
                1, 1, 1, 1, 2, 1, 1, 1, 2, 1, 1, 1, 2, 1, 1, 1, 2, 1, 1, 1, 2, 1, 1, 1, 2, 1, 1, 1,
                2, 1, 1, 1,
            ],
        ),
        (
            8,
            64,
            &[
                1, 1, 1, 1, 1, 1, 1, 1, 2, 1, 1, 1, 1, 1, 1, 1, 2, 1, 1, 1, 1, 1, 1, 1, 2, 1, 1, 1,
                1, 1, 1, 1, 2, 1, 1, 1, 1, 1, 1, 1, 2, 1, 1, 1, 1, 1, 1, 1, 2, 1, 1, 1, 1, 1, 1, 1,
                2, 1, 1, 1, 1, 1, 1, 1,
            ],
        ),
    ];

    /// The half units [`EMPTY_SEGMENT_HALF_UNITS`] holds for one segment, as
    /// a model whose segments are `width` wide and whose partitions are
    /// `partition_width` wide gives them.
    fn empty_segment_half_units(
        segment: u32,
        total: u32,
        width: u128,
        partitions: u32,
        partition_width: u128,
    ) -> u32 {
        let start = width * u128::from(segment);
        let end = if segment + 1 == total {
            u128::MAX
        } else {
            start + width - 1
        };
        let partition = |digest: u128| {
            u32::try_from(digest / partition_width)
                .unwrap_or(u32::MAX)
                .min(partitions - 1)
        };
        partition(end) - partition(start) + 1
    }

    #[test]
    fn segments_and_partitions_split_the_digests_as_empty_tables_were_charged() {
        let mut checked = 0;
        for (partitions, total, half_units) in EMPTY_SEGMENT_HALF_UNITS {
            for (segment, &want) in (0..total).zip(half_units) {
                let (start, end) = segment_bounds(segment, total);
                let got = partition_of(end, partitions) - partition_of(start, partitions) + 1;
                assert_eq!(
                    got, want,
                    "segment {segment} of {total} over {partitions} partitions"
                );
                checked += 1;
            }
        }
        assert_eq!(checked, 970);
    }

    #[test]
    fn a_hash_space_of_two_to_the_128_misses_charges_that_were_captured() {
        // floor(2^128 / n), which is one more than floor((2^128 - 1) / n) when
        // n divides 2^128. One segment or partition covers every digest either
        // way.
        let width = |n: u32| {
            let n = u128::from(n);
            (u128::MAX / n).saturating_add(u128::from(u128::MAX % n == n - 1))
        };
        let fits = EMPTY_SEGMENT_HALF_UNITS
            .iter()
            .filter(|(partitions, total, half_units)| {
                (0..*total).zip(half_units.iter()).all(|(segment, &want)| {
                    empty_segment_half_units(
                        segment,
                        *total,
                        width(*total),
                        *partitions,
                        width(*partitions),
                    ) == want
                })
            })
            .count();
        assert_eq!(fits, 43);
        let fits_h = EMPTY_SEGMENT_HALF_UNITS
            .iter()
            .filter(|(partitions, total, half_units)| {
                (0..*total).zip(half_units.iter()).all(|(segment, &want)| {
                    empty_segment_half_units(
                        segment,
                        *total,
                        u128::MAX / u128::from(*total),
                        *partitions,
                        u128::MAX / u128::from(*partitions),
                    ) == want
                })
            })
            .count();
        assert_eq!(fits_h, 70);
    }

    #[test]
    fn the_last_segment_of_a_million_ends_at_the_top_of_the_digests() {
        assert_eq!(segment_bounds(999_999, 1_000_000).1, u128::MAX);
        assert_eq!(segment_bounds(0, 1), (0, u128::MAX));
        let (_, end) = segment_bounds(999_998, 1_000_000);
        assert_eq!(segment_bounds(999_999, 1_000_000).0, end + 1);
    }

    #[test]
    fn a_scan_walks_partitions_in_the_order_dynamodb_walked_them() {
        // The 46 rows of an on-demand table, as a Scan returned them, and the
        // four segments a parallel Scan split them into. Captured eu-west-2
        // and us-east-1, 2026-11-06.
        const SCANNED: &str = "p37|row-1 big|row-1 big|row-2 big|row-3 p08|row-1 p22|row-1 p01|row-1 \
            p06|row-1 p38|row-1 p02|row-1 p19|row-1 p25|row-1 p35|row-1 p17|row-1 p13|row-1 p29|row-1 \
            p21|row-1 p30|row-1 p32|row-1 p16|row-1 p11|row-1 p36|row-1 p23|row-1 p27|row-1 p04|row-1 \
            p18|row-1 p09|row-1 p20|row-1 p34|row-1 p28|row-1 p15|row-1 p24|row-1 p00|row-1 p14|row-1 \
            p26|row-1 p31|row-1 p12|row-1 p33|row-1 p05|row-1 k|row-1 k|row-2 k|row-3 k|row-4 p03|row-1 \
            p07|row-1 p10|row-1";
        const SEGMENT_SIZES: [usize; 4] = [9, 11, 14, 12];
        let scanned: Vec<(&str, &str)> = SCANNED
            .split_whitespace()
            .map(|key| key.split_once('|').unwrap())
            .collect();
        assert_eq!(scanned.len(), 46);
        let digest = |pk: &str| partition_key_digest(&[&AttributeValue::S(pk.into())]);
        let mut sorted = scanned.clone();
        sorted.sort_by_key(|&(pk, sk)| (digest(pk), sk));
        assert_eq!(sorted, scanned);
        let mut rows = scanned.iter();
        for (segment, size) in (0..4).zip(SEGMENT_SIZES) {
            let (start, end) = segment_bounds(segment, 4);
            for &(pk, sk) in rows.by_ref().take(size) {
                let value = digest_value(&digest(pk)).unwrap();
                assert!(
                    (start..=end).contains(&value),
                    "{pk}|{sk} in segment {segment}"
                );
            }
        }
    }

    #[test]
    fn a_key_of_several_attributes_is_placed_by_each_values_length_and_bytes() {
        // A global index keyed on h1 (S) and h2 (N): the twelve keys in the
        // order a Scan of the index returned them, and the segments of four a
        // parallel Scan placed them in. Captured eu-west-2 and us-east-1,
        // 2026-11-06.
        const SCANNED: [(&str, &str, u32); 12] = [
            ("b", "1", 0),
            ("a", "3", 0),
            ("b", "3", 0),
            ("a", "2", 0),
            ("c", "2", 1),
            ("c", "0", 1),
            ("a", "0", 2),
            ("a", "1", 2),
            ("b", "0", 2),
            ("c", "1", 2),
            ("c", "3", 3),
            ("b", "2", 3),
        ];
        let digest = |h1: &str, h2: &str| {
            partition_key_digest(&[&AttributeValue::S(h1.into()), &AttributeValue::N(h2.into())])
        };
        let mut sorted = SCANNED.to_vec();
        sorted.sort_by_key(|&(h1, h2, _)| digest(h1, h2));
        assert_eq!(sorted, SCANNED);
        for (h1, h2, segment) in SCANNED {
            let (start, end) = segment_bounds(segment, 4);
            assert!(
                (start..=end).contains(&digest_value(&digest(h1, h2)).unwrap()),
                "{h1}/{h2}"
            );
        }
        // One value takes no length.
        assert_eq!(
            partition_key_digest(&[&AttributeValue::S("a".into())]),
            index_tie_hash(&["S:a"])
        );
    }

    #[test]
    fn a_digest_is_read_only_from_32_hex_characters() {
        assert_eq!(digest_value("abc"), None);
        assert_eq!(digest_value(&"f".repeat(32)), Some(u128::MAX));
        assert_eq!(digest_value(&"0".repeat(32)), Some(0));
    }

    #[test]
    fn the_hash_prefix_is_the_tie_digest_of_a_key_of_one_attribute() {
        for key in [
            AttributeValue::S("item-0042".into()),
            AttributeValue::N("-12.50".into()),
            AttributeValue::B(vec![0xff, 0x00, 0x10]),
        ] {
            let stored = key.to_key_string().unwrap();
            let digest = index_tie_hash(&[&stored]);
            assert_eq!(digest.len(), 32, "{key:?}");
            assert_eq!(digest, compute_hash_prefix(&key), "{key:?}");
        }
    }

    /// A base row's digest is worked out from its stored key string, and a
    /// request's from the value it sends: the two agree, a number in any of
    /// the forms that name it included.
    #[test]
    fn a_stored_key_string_gives_the_digest_of_the_value_it_holds() {
        let numbers = [
            ("1", vec!["1.0", "01", "1e0", "10E-1", "1.000"]),
            ("-12.5", vec!["-12.50", "-1.25e1", "-0012.5"]),
            ("0", vec!["0.0", "-0", "0e5"]),
        ];
        let mut checked = 0;
        for (canonical, forms) in numbers {
            let expected = compute_hash_prefix(&AttributeValue::N(canonical.into()));
            for form in forms {
                let value = AttributeValue::N(form.into());
                assert_eq!(compute_hash_prefix(&value), expected, "{form}");
                let stored = value.to_key_string().unwrap();
                assert_eq!(base_row_digest(&stored), expected, "{form}");
                checked += 1;
            }
        }
        for value in [
            AttributeValue::S("p37".into()),
            AttributeValue::S("S:".into()),
            AttributeValue::B(vec![0xaa, 0x01]),
            AttributeValue::B(vec![0]),
        ] {
            let stored = value.to_key_string().unwrap();
            assert_eq!(
                base_row_digest(&stored),
                compute_hash_prefix(&value),
                "{value:?}"
            );
            assert_eq!(base_row_digest(&stored), partition_key_digest(&[&value]));
            checked += 1;
        }
        assert_eq!(checked, 15);
        assert_eq!(base_row_digest("X:1"), "");
        assert_eq!(stored_key_digest("X:1"), None);
    }

    #[test]
    fn a_key_string_that_does_not_read_back_adds_nothing_to_the_tie_digest() {
        assert_eq!(
            index_tie_hash(&["X:1", "S:row-b"]),
            index_tie_hash(&["S:row-b"])
        );
        // No key at all is the digest of the salt alone.
        assert_eq!(
            index_tie_hash(&[]),
            format!("{:x}", md5::compute(b"Outliers"))
        );
        assert_eq!(index_tie_hash(&[""]), index_tie_hash(&[]));
    }

    #[test]
    fn a_digest_is_in_the_segment_whose_bounds_hold_it() {
        let hex = |value: u128| format!("{value:032x}");
        for total in [1u32, 2, 3, 4096, 1_000_000] {
            let width = u128::MAX / u128::from(total);
            for segment in [0, 1, total / 2, total.saturating_sub(1)] {
                if segment >= total {
                    continue;
                }
                let start = width * u128::from(segment);
                let inside = |digest: u128| {
                    (0..total)
                        .filter(|&s| hash_in_segment(&hex(digest), s, total))
                        .collect::<Vec<_>>()
                };
                // Each digest is in exactly one segment: a segment starts at
                // s * floor(H / N), and the last runs to H.
                assert_eq!(inside(start), [segment], "{segment} of {total}");
                if segment + 1 < total {
                    assert_eq!(inside(start + width - 1), [segment], "{segment} of {total}");
                    assert_eq!(inside(start + width), [segment + 1], "{segment} of {total}");
                } else {
                    assert_eq!(inside(u128::MAX), [segment], "{segment} of {total}");
                }
            }
        }
        // Six characters, as an earlier release stored, are in no segment.
        assert!(!hash_in_segment("000000", 0, 1));
        assert!(!hash_in_segment("", 0, 1));
    }
}
