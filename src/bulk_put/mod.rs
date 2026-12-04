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

#[cfg(feature = "bulk-put")]
pub(crate) mod folder;
#[cfg(feature = "bulk-put")]
pub(crate) mod input;
#[cfg(all(test, feature = "bulk-put"))]
mod input_tests;
#[cfg(feature = "bulk-put-ion")]
mod ion;
pub(crate) mod record;
#[cfg(feature = "bulk-put")]
pub(crate) mod report;
#[cfg(all(test, feature = "bulk-put"))]
mod tests;
#[cfg(feature = "bulk-put")]
pub(crate) mod worker;

#[cfg(feature = "bulk-put")]
use std::collections::HashMap;
#[cfg(feature = "bulk-put")]
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(feature = "bulk-put")]
use std::sync::{Arc, Mutex, RwLock};
#[cfg(feature = "bulk-put")]
use std::thread::JoinHandle;

/// What one engine (a `Database` and its clones) holds for bulk put.
///
/// A build without `bulk-put` starts no workers and has no S3 root, so it
/// holds only the engine's owner name, which tells another engine's
/// operations from its own.
#[derive(Debug)]
pub(crate) struct EngineState {
    #[cfg(feature = "bulk-put")]
    s3_root: RwLock<Option<Arc<folder::S3Root>>>,
    /// This engine's name in the operations it starts.
    owner: String,
    /// The worker of each operation this engine started that may still be
    /// running. Never held while waiting for a worker or for the engine lock.
    #[cfg(feature = "bulk-put")]
    workers: Mutex<HashMap<String, WorkerHandle>>,
    #[cfg(all(test, feature = "bulk-put"))]
    test_controls: Mutex<worker::TestControls>,
}

/// One worker thread and the flag that asks it to stop.
#[cfg(feature = "bulk-put")]
#[derive(Debug)]
struct WorkerHandle {
    stop: Arc<AtomicBool>,
    thread: JoinHandle<()>,
}

impl Default for EngineState {
    fn default() -> Self {
        Self {
            #[cfg(feature = "bulk-put")]
            s3_root: RwLock::new(None),
            owner: uuid::Uuid::new_v4().to_string(),
            #[cfg(feature = "bulk-put")]
            workers: Mutex::new(HashMap::new()),
            #[cfg(all(test, feature = "bulk-put"))]
            test_controls: Mutex::default(),
        }
    }
}

impl EngineState {
    /// This engine's owner name.
    pub(crate) fn owner(&self) -> &str {
        &self.owner
    }

    /// Whether this engine's worker for operation `id` is still running.
    pub(crate) fn is_running(&self, id: &str) -> bool {
        #[cfg(feature = "bulk-put")]
        return self
            .workers()
            .get(id)
            .is_some_and(|w| !w.thread.is_finished());
        #[cfg(not(feature = "bulk-put"))]
        {
            let _ = id;
            false
        }
    }

    /// Forget the workers that have finished.
    pub(crate) fn prune_finished(&self) {
        #[cfg(feature = "bulk-put")]
        self.workers().retain(|_, w| !w.thread.is_finished());
    }
}

#[cfg(feature = "bulk-put")]
impl EngineState {
    /// Set the folder that stands in for S3, for this engine and its clones.
    pub(crate) fn set_s3_root(&self, root: folder::S3Root) {
        *self.s3_root.write().unwrap_or_else(|e| e.into_inner()) = Some(Arc::new(root));
    }

    /// The folder that stands in for S3, if one was given.
    pub(crate) fn s3_root(&self) -> Option<Arc<folder::S3Root>> {
        self.s3_root
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    fn workers(&self) -> std::sync::MutexGuard<'_, HashMap<String, WorkerHandle>> {
        self.workers.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Record the worker for operation `id`.
    pub(crate) fn register(&self, id: &str, stop: Arc<AtomicBool>, thread: JoinHandle<()>) {
        self.workers()
            .insert(id.to_string(), WorkerHandle { stop, thread });
    }

    /// Forget the worker for operation `id`, whose start was not committed.
    pub(crate) fn unregister(&self, id: &str) {
        self.workers().remove(id);
    }

    /// Ask every running worker to stop, and say whether any was running.
    pub(crate) fn ask_all_to_stop(&self) -> bool {
        self.workers()
            .values()
            .filter(|w| !w.thread.is_finished())
            .map(|w| w.stop.store(true, Ordering::SeqCst))
            .count()
            > 0
    }

    /// Whether every worker has finished.
    pub(crate) fn all_finished(&self) -> bool {
        self.workers().values().all(|w| w.thread.is_finished())
    }

    #[cfg(test)]
    pub(crate) fn worker_count(&self) -> usize {
        self.workers().len()
    }

    /// Whether every worker still running has been asked to stop.
    #[cfg(test)]
    pub(crate) fn all_asked_to_stop(&self) -> bool {
        self.workers()
            .values()
            .filter(|w| !w.thread.is_finished())
            .all(|w| w.stop.load(Ordering::SeqCst))
    }

    /// The limits, hook and spawn fault a test has set for this engine's
    /// workers.
    #[cfg(test)]
    pub(crate) fn test_controls(&self) -> std::sync::MutexGuard<'_, worker::TestControls> {
        self.test_controls.lock().unwrap_or_else(|e| e.into_inner())
    }
}
