//! Bulk put: StartBulkPutItems and the operations around it.
//!
//! The input is read from, and the reports written to, a local folder that
//! stands in for S3, set with `--s3-root` or [`Database::with_s3_root`]. No S3
//! client is involved and nothing goes over the network.
//!
//! - [`folder`] maps buckets and keys to that folder, lists objects and makes
//!   output folders, keeping every path inside it.
//! - `input` reads one object, plain, GZIP or ZSTD, as DynamoDB JSON Lines
//!   or (with `bulk-put-ion`) Ion, one record per line.
//!
//! [`Database::with_s3_root`]: crate::Database::with_s3_root

pub(crate) mod folder;
#[cfg(feature = "bulk-put")]
pub(crate) mod input;
#[cfg(all(test, feature = "bulk-put"))]
mod input_tests;
#[cfg(feature = "bulk-put-ion")]
mod ion;

use std::sync::{Arc, RwLock};

/// What one engine (a `Database` and its clones) holds for bulk put.
#[derive(Debug, Default)]
pub(crate) struct EngineState {
    s3_root: RwLock<Option<Arc<folder::S3Root>>>,
}

impl EngineState {
    /// Set the folder that stands in for S3, for this engine and its clones.
    pub(crate) fn set_s3_root(&self, root: folder::S3Root) {
        *self.s3_root.write().unwrap_or_else(|e| e.into_inner()) = Some(Arc::new(root));
    }

    /// The folder that stands in for S3, if one was given.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "the bulk put worker is the caller, added with the operations"
        )
    )]
    pub(crate) fn s3_root(&self) -> Option<Arc<folder::S3Root>> {
        self.s3_root
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
}

#[cfg(test)]
mod tests {
    use crate::Database;

    #[test]
    fn with_s3_root_takes_a_folder_and_refuses_a_file_or_a_missing_path() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("file");
        std::fs::write(&file, "x").unwrap();
        let missing = dir.path().join("missing");
        for path in [&file, &missing] {
            let err = Database::memory()
                .unwrap()
                .with_s3_root(path)
                .err()
                .expect("refused");
            assert!(
                err.to_string().contains(&*path.to_string_lossy()),
                "the error names the path: {err}"
            );
        }

        let db = Database::memory().unwrap();
        let clone = db.clone();
        assert!(clone.bulk_put.s3_root().is_none());
        let db = db.with_s3_root(dir.path()).unwrap();
        let root = db.bulk_put.s3_root().unwrap();
        assert_eq!(root.path(), std::fs::canonicalize(dir.path()).unwrap());
        // The setting belongs to the engine: a clone made before shares it.
        assert_eq!(clone.bulk_put.s3_root().unwrap().path(), root.path());
    }
}
