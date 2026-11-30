//! Backend-neutral error type returned by the [`StorageBackend`] trait.
//!
//! `BackendError` is the trait surface's error type. The native rusqlite-backed
//! `Storage` impl converts `rusqlite::Error` into `BackendError` via
//! [`from_rusqlite`], keeping the trait surface free of rusqlite types.
//!
//! `DynoxideError` is unchanged. Action handlers that call rusqlite directly
//! through `Storage::conn()` continue to surface `DynoxideError::SqliteError`.
//!
//! [`StorageBackend`]: super::StorageBackend
//! [`from_rusqlite`]: from_rusqlite

/// Backend-neutral error variants surfaced by the [`StorageBackend`] trait.
///
/// Marked `#[non_exhaustive]`: a future backend may surface failure modes the
/// native one cannot, so downstream code must not assume the variant set is
/// closed. Added before the trait's first release so later additions stay
/// non-breaking.
///
/// [`StorageBackend`]: super::StorageBackend
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum BackendError {
    /// The opened file is not a valid SQLite database, or is encrypted with the
    /// wrong key.
    #[error("backend: not a valid database")]
    NotADatabase,

    /// The database or a table within it is locked or busy.
    #[error("backend: database is locked or busy")]
    Locked,

    /// A backend-level constraint (uniqueness, check, foreign key) was violated.
    #[error("backend: constraint violation: {0}")]
    Constraint(String),

    /// An I/O error from the backend.
    #[error("backend: I/O error: {0}")]
    Io(String),

    /// A client-facing validation failure raised by a backend method (for
    /// example the tag-count limit in `set_tags`). Carries the original
    /// message so `From<BackendError> for DynoxideError` can restore it as a
    /// `ValidationException` rather than collapsing it to a 500.
    #[error("{0}")]
    Validation(String),

    /// A capability the active backend does not implement (for example streams,
    /// TTL, or the cross-item `TransactWriteItems` action on the wasm backend).
    /// Carries a static tag so callers can distinguish which capability was
    /// refused. Surfaces as `DynoxideError::UnsupportedCapability` (HTTP 501
    /// with the `UnsupportedOperation` envelope) through
    /// `From<BackendError> for DynoxideError`.
    #[error("backend: operation not supported: {capability}")]
    Unsupported {
        /// Static identifier for the unsupported capability, e.g. `"streams"`.
        capability: &'static str,
    },

    /// OPFS is present but its pool could not be acquired - typically another tab
    /// holds the database's sync access handles. wasm backend only; restored by
    /// `From<BackendError> for DynoxideError` to a stable
    /// `com.dynoxide.wasm#OpfsUnavailable` envelope a browser client can react to.
    #[error("{0}")]
    OpfsUnavailable(String),

    /// The SQLite table a data or index method was given isn't there: the
    /// DynamoDB table it was resolved from has been deleted, or deleted and
    /// created again under other names, since its metadata was read, as
    /// another process sharing the file can do. Carries the SQLite table's
    /// name. Surfaces as `ResourceNotFoundException` through
    /// `From<BackendError> for DynoxideError`.
    ///
    /// A metadata row read before such a change doesn't always miss. A table
    /// created from 1.9.0 and created again is stored under the same names,
    /// so a request through the old row reaches the new table, as a request
    /// through any old row did before 1.9.0.
    #[error("backend: no such table: {0}")]
    MissingTable(String),

    /// Any other backend failure. Carries the original error's `Display` output.
    #[error("backend: {0}")]
    Other(String),
}

/// [`BackendError::MissingTable`], when SQLite's error `message` says a data
/// or index table isn't there. Both backends read SQLite's own wording, which
/// the wasm bridge passes on after a prefix of its own. Dynoxide's own tables
/// are always there in an open file, so a missing one is a fault rather than
/// a deleted table, and is not matched.
pub(crate) fn missing_table(message: &str) -> Option<BackendError> {
    let (_, name) = message.split_once("no such table: ")?;
    (!crate::storage_backend::sql_builders::is_own_table(name))
        .then(|| BackendError::MissingTable(name.to_string()))
}

/// Convert a [`rusqlite::Error`] to a [`BackendError`].
///
/// The mapping covers the SQLite error codes the native rusqlite impl expects
/// to surface across the trait. Anything not explicitly mapped falls through
/// to [`BackendError::Other`] carrying the original error's `Display` output,
/// so no rusqlite variant produces an empty backend error.
///
/// This is a named helper rather than a `From` impl on purpose: the
/// `?`-conversion would otherwise silently turn rusqlite errors into
/// `BackendError` in code that should keep them rusqlite-typed (action handlers
/// using `Storage::conn()` directly).
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
pub fn from_rusqlite(err: rusqlite::Error) -> BackendError {
    use rusqlite::Error::SqliteFailure;
    use rusqlite::ErrorCode;

    match &err {
        SqliteFailure(ffi_err, msg) => match ffi_err.code {
            ErrorCode::NotADatabase => BackendError::NotADatabase,
            ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked => BackendError::Locked,
            ErrorCode::ConstraintViolation => {
                BackendError::Constraint(msg.clone().unwrap_or_default())
            }
            ErrorCode::SystemIoFailure => BackendError::Io(msg.clone().unwrap_or_default()),
            _ => msg
                .as_deref()
                .and_then(missing_table)
                .unwrap_or_else(|| BackendError::Other(err.to_string())),
        },
        _ => BackendError::Other(err.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_missing_data_or_index_table_is_read_from_either_backends_wording() {
        for (message, name) in [
            ("no such table: t::5573657273", "t::5573657273"),
            (
                "SQLITE_ERROR: sqlite3 result code 1: no such table: t::476f6e65",
                "t::476f6e65",
            ),
            (
                "exec_batch row 2: SQLITE_ERROR: sqlite3 result code 1: no such table: Users::gsi::byG",
                "Users::gsi::byG",
            ),
        ] {
            assert!(
                matches!(missing_table(message), Some(BackendError::MissingTable(n)) if n == name),
                "{message}"
            );
        }
        for message in [
            "no such table: _tables",
            "SQLITE_ERROR: sqlite3 result code 1: no such table: _config",
            "no such column: pk",
        ] {
            assert!(missing_table(message).is_none(), "{message}");
        }
    }
}
