//! The thread that runs one bulk put operation.
//!
//! The worker reads the operation's input outside the engine lock and writes
//! it a page at a time inside it, a page being at most 100 records or 1 MiB of
//! them, each record's condition, names and values counted with its item.
//! Between pages it hands the lock on, as a TTL sweep does, so a
//! request waits for one page at most. Each page:
//!
//! 1. checks the operation's row (see [`record`](super::record)), that its
//!    table is still the one it started on, that the table has gained no
//!    index, and whether a cancel has been asked for;
//! 2. writes each record through PutItem, pinned to the table;
//! 3. appends the page's report lines;
//! 4. adds the page's counts and usage to the row.
//!
//! Every write to the row re-reads it and checks its nonce first, and stops
//! the worker if the nonce shows the row was changed under it.
//!
//! Reading returns to the worker after each 16 MiB of an object, give or
//! take a buffer, counted both as stored and as decompressed. There it
//! checks the stop flag and renews the lease when due, which reads the
//! cancel flag, so a run of blank lines, a line far over the limit or
//! compressed input that decompresses to nothing can't hold it up.
//!
//! A storage fault (`InternalServerError` or a SQLite error, such as the busy
//! timeout running out while another process holds the file) ends the page
//! at that record. The record is tried again after pauses that double from
//! 50 ms to 1 s, and the operation fails once 35 seconds have passed since
//! the first fault in a row. That covers the 30 seconds another process may
//! hold the file while it opens.

use std::collections::VecDeque;
use std::io::Read;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use super::folder::{FolderFault, ListedObject};
use super::input::{self, Compression, Format, Line, ObjectReader, Step};
use super::record::{
    self, CANCELLED, COMPLETED, COMPLETED_WITH_ERRORS, FAILED, OperationRow, Usage,
};
use super::report::{self, Image, ItemLocation, Kind, ManifestLine, Output, ReportLine};
use crate::actions::gsi::IndexDef;
use crate::actions::helpers::{KeySchema, with_write_transaction};
#[cfg(feature = "bulk-put-ion")]
use crate::actions::start_bulk_put_items::ION;
use crate::actions::start_bulk_put_items::{CONDITION_CHECK_FAILURE, ERROR};
use crate::errors::{DynoxideError, Result};
use crate::storage::{Storage, TableMetadata};
use crate::storage_backend::StorageBackend;
use crate::types::{Item, VectorIndex};

/// The failure an operation reads as once its worker panicked.
pub(crate) const PANICKED: &str = "Dynoxide stopped this bulk operation after an internal \
     error in its worker. Items it wrote stay in the table.";

/// The failure an operation reads as when the engine shuts down before it
/// ends.
pub(crate) const SHUT_DOWN: &str = "Dynoxide shut down before this bulk operation finished. \
     Items it wrote stay in the table.";

/// How long the write that ends an operation is tried again after storage
/// faults once a shutdown has asked for it to stop, by its worker or by the
/// shutdown itself. A shutdown waits this long at most for it.
const SHUTDOWN_WRITE_BUDGET: Duration = Duration::from_secs(2);

/// The failure an operation reads as when its table gains an index while it
/// runs. DynamoDB's words for an index requested straight after a start
/// (eu-west-2 and us-west-2, 2 December 2026).
const INDEX_ADDED: &str = "Attempt to change a resource which is still in use: Cannot start \
     bulk put operation on a table while indexes are being created";

/// The limits a run is held to, which tests lower.
#[derive(Debug, Clone)]
pub(crate) struct Limits {
    pub(crate) max_objects: usize,
    pub(crate) max_object_bytes: u64,
    pub(crate) max_standard_bytes: u64,
    pub(crate) max_accelerated_bytes: u64,
    pub(crate) retry_budget: Duration,
    pub(crate) rotate_bytes: u64,
    pub(crate) page_records: usize,
    pub(crate) page_bytes: usize,
    pub(crate) renew_every: Duration,
    /// Bytes of an object read before the worker looks at its lease and its
    /// flags again.
    pub(crate) read_budget: u64,
}

impl Default for Limits {
    fn default() -> Self {
        const GB: u64 = 1024 * 1024 * 1024;
        Self {
            max_objects: 50_000,
            max_object_bytes: 5 * GB,
            max_standard_bytes: 100 * GB,
            max_accelerated_bytes: 1024 * GB,
            retry_budget: Duration::from_secs(35),
            rotate_bytes: report::ROTATE_BYTES,
            page_records: 100,
            page_bytes: 1024 * 1024,
            renew_every: Duration::from_secs(10),
            read_budget: 16 * 1024 * 1024,
        }
    }
}

/// Places a test can stop the worker at, make it panic, or give it a storage
/// fault.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Point {
    /// Before the first locked step.
    BeforeFirstStep,
    /// While listing the input, outside the lock.
    Listing,
    /// At a listing's checkpoint, every `LIST_CHECK_EVERY` entries read.
    ListingCheck,
    /// After the listing has been stored, before the first page.
    AfterListing,
    /// After a line has been read, outside the lock.
    LineRead,
    /// When reading has paused, outside the lock.
    BetweenReads,
    /// Inside a page's lock, before the record at `item` (from 0) is written.
    BeforeItem { page: u64, item: usize },
    /// Inside a page's lock, between its writes and its step 4.
    BeforeStep4 { page: u64 },
    /// A page's step 4, which a test can fail with a storage fault.
    Step4 { page: u64 },
    /// After a page, with the lock handed on.
    BetweenPages { page: u64 },
    /// In a pause before a retry.
    RetryPause,
    /// Inside a write to the row, with its transaction open.
    InRowWrite,
}

/// What a test hook tells the worker to do.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Act {
    Go,
    Panic,
    StorageFault,
}

#[cfg(test)]
pub(crate) type Hook = Arc<dyn Fn(Point) -> Act + Send + Sync>;

/// What a test sets on an engine for the workers it starts.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct TestControls {
    pub(crate) limits: Option<Limits>,
    pub(crate) hook: Option<Hook>,
    pub(crate) fail_spawn: bool,
}

#[cfg(test)]
impl std::fmt::Debug for TestControls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TestControls")
            .field("limits", &self.limits)
            .field("hook", &self.hook.is_some())
            .field("fail_spawn", &self.fail_spawn)
            .finish()
    }
}

/// Start the worker for operation `id`, whose row holds `nonce`. Called
/// while the start's write transaction is still open, so the thread's first
/// act, taking the engine lock, waits for the start to commit or roll back.
pub(crate) fn spawn(db: &crate::Database, id: &str, nonce: u64) -> Result<()> {
    #[cfg(test)]
    if db.bulk_put.test_controls().fail_spawn {
        return Err(DynoxideError::InternalServerError(
            "the bulk operation's worker thread couldn't be started".to_string(),
        ));
    }
    let stop = Arc::new(AtomicBool::new(false));
    let worker = Worker::new(db.clone(), id.to_string(), nonce, Arc::clone(&stop));
    let thread = std::thread::Builder::new()
        .name(format!("dynoxide-bulk-{id}"))
        .spawn(move || worker.run())
        .map_err(|e| {
            DynoxideError::InternalServerError(format!(
                "the bulk operation's worker thread couldn't be started: {e}"
            ))
        })?;
    db.bulk_put.register(id, stop, thread);
    Ok(())
}

/// How an operation ends.
#[derive(Debug, Clone)]
struct Ending {
    status: &'static str,
    failure: Option<(&'static str, String)>,
}

impl Ending {
    fn failed(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status: FAILED,
            failure: Some((code, message.into())),
        }
    }

    fn folder(fault: &FolderFault) -> Self {
        Self::failed(fault.failure_code(), fault.message())
    }

    fn cancelled() -> Self {
        Self {
            status: CANCELLED,
            failure: Some(("RequestCancelled", "The request was cancelled".to_string())),
        }
    }

    fn shut_down() -> Self {
        Self::failed("InternalServerError", SHUT_DOWN)
    }
}

/// Why the worker stopped short of its work.
#[derive(Debug)]
enum Halt {
    /// The operation must end so.
    End(Ending),
    /// The row was changed under the worker, or has gone: stop without
    /// writing.
    Lost,
}

impl From<Ending> for Halt {
    fn from(ending: Ending) -> Self {
        Halt::End(ending)
    }
}

impl From<FolderFault> for Halt {
    fn from(fault: FolderFault) -> Self {
        Halt::End(Ending::folder(&fault))
    }
}

/// The outcome of one write by the write rule.
enum Rule<T> {
    Done(T),
    Lost,
}

/// The progress of one input object, for the manifest.
#[derive(Debug, Clone)]
struct ObjectProgress {
    status: &'static str,
    ranges: Vec<[u64; 2]>,
    etag: Option<String>,
}

/// The table's definitions a page sizes its items with.
struct Defs {
    meta: TableMetadata,
    key: KeySchema,
    gsis: Vec<IndexDef>,
    lsis: Vec<IndexDef>,
    vectors: Vec<VectorIndex>,
}

impl Defs {
    fn of(meta: TableMetadata) -> Result<Self> {
        Ok(Self {
            key: crate::actions::helpers::parse_key_schema(&meta)?,
            gsis: crate::actions::gsi::parse_gsi_defs(&meta)?,
            lsis: crate::actions::lsi::parse_lsi_defs(&meta)?,
            vectors: crate::actions::vector_index::parse_vector_defs(&meta)?,
            meta,
        })
    }

    /// What writing `item` adds to the usage: its size on the table, and its
    /// entry's on each global and local secondary index it has one in, each
    /// at least 1,024 bytes.
    fn usage_of(&self, item: &Item) -> Usage {
        let floor = |size: usize| (size as i64).max(1024);
        let mut usage = Usage {
            table: floor(crate::types::billed_item_size(item, &self.vectors)),
            ..Usage::default()
        };
        let pk = self.key.partition_key.as_str();
        let sk = self.key.sort_key.as_deref();
        for (defs, into) in [(&self.gsis, &mut usage.gsi), (&self.lsis, &mut usage.lsi)] {
            for def in defs {
                if let Some(entry) = crate::actions::index_capacity::entry_for(item, def, pk, sk) {
                    into.get_or_insert_with(Default::default)
                        .insert(def.index_name.clone(), floor(entry.size()));
                }
            }
        }
        usage
    }

    /// What a record whose condition failed adds: the size of the item that
    /// had its key, at least 1,024 bytes, or 1,024 when none had, on the
    /// table alone.
    fn usage_of_condition_failure(&self, existing: Option<&Item>) -> Usage {
        let size = existing
            .map(|item| crate::types::billed_item_size(item, &self.vectors))
            .unwrap_or(0);
        Usage {
            table: (size as i64).max(1024),
            ..Usage::default()
        }
    }
}

/// What one page adds to the row.
#[derive(Debug, Default)]
struct Tally {
    processed: i64,
    failed: i64,
    usage: Usage,
    records: u64,
}

/// How a page ended.
enum PageEnd {
    /// Every line it took was written.
    Done,
    /// A storage fault, or a table changed under it, at the record now at
    /// the front: try it again after a pause.
    Retry(DynoxideError),
    /// The stop flag was seen between records.
    Stop,
    /// The operation must end so, at the record now at the front.
    End(Ending),
}

/// How a page's lock ended.
enum PageOutcome {
    Then(PageEnd),
    /// Step 4 met a storage fault: its tally is to be written again, then
    /// the page ends as given.
    Step4Failed(Box<(Tally, PageEnd, DynoxideError)>),
}

/// What one record gave.
enum RecordOutcome {
    Written(Usage),
    ConditionFailed(ReportLine, Usage),
    Refused(ReportLine),
    Retry(DynoxideError),
    End(Ending),
}

/// The ending for a table that has gone or been replaced.
fn table_gone() -> Ending {
    Ending::failed(
        "DynamoDBResourceNotFoundException",
        "Requested resource not found",
    )
}

/// A raw JSON value, for a report's image.
fn raw(json: String) -> Option<Box<serde_json::value::RawValue>> {
    serde_json::value::RawValue::from_string(json).ok()
}

struct Worker {
    db: crate::Database,
    id: String,
    nonce: u64,
    stop: Arc<AtomicBool>,
    limits: Limits,
    region: String,
    table_name: String,
    table_id: String,
    index_shapes: Vec<String>,
    page: u64,
    /// Records of the object being read that have been written or refused.
    object_records: u64,
    last_renewal: Instant,
    /// Since when writes have met storage faults, in a row, and how many.
    faulting: Option<(Instant, u32)>,
    /// A page's counts that step 4 couldn't store before the operation had
    /// to end, with its object's index, for the final write to add.
    unstored: Option<(Tally, u64)>,
    /// Whether the input has been listed and its size stored.
    listed: bool,
    bucket: Option<super::folder::Bucket>,
    objects: Vec<ListedObject>,
    progress: Vec<ObjectProgress>,
    output: Option<Output>,
    #[cfg(test)]
    hook: Option<Hook>,
}

impl Worker {
    fn new(db: crate::Database, id: String, nonce: u64, stop: Arc<AtomicBool>) -> Self {
        #[cfg(test)]
        let (limits, hook) = {
            let controls = db.bulk_put.test_controls();
            (
                controls.limits.clone().unwrap_or_default(),
                controls.hook.clone(),
            )
        };
        #[cfg(not(test))]
        let limits = Limits::default();
        Self {
            db,
            id,
            nonce,
            stop,
            limits,
            region: String::new(),
            table_name: String::new(),
            table_id: String::new(),
            index_shapes: Vec::new(),
            page: 0,
            object_records: 0,
            last_renewal: Instant::now(),
            faulting: None,
            unstored: None,
            listed: false,
            bucket: None,
            objects: Vec::new(),
            progress: Vec::new(),
            output: None,
            #[cfg(test)]
            hook,
        }
    }

    #[cfg(test)]
    fn hook(&self, point: Point) -> Act {
        let act = self.hook.as_ref().map_or(Act::Go, |hook| hook(point));
        if act == Act::Panic {
            panic!("a panic injected by a test at {point:?}");
        }
        act
    }

    /// The thread's body: the whole run, with a panic anywhere in it caught
    /// and the operation failed for it.
    fn run(mut self) {
        let outcome = catch_unwind(AssertUnwindSafe(|| self.work()));
        let halt = match outcome {
            Ok(Ok(ending)) => Halt::End(ending),
            Ok(Err(halt)) => halt,
            Err(panic) => {
                let detail = panic
                    .downcast_ref::<&str>()
                    .map(|s| (*s).to_string())
                    .or_else(|| panic.downcast_ref::<String>().cloned())
                    .unwrap_or_default();
                crate::stderr::stderr_line(format_args!(
                    "dynoxide: the worker for bulk operation {} panicked: {detail}",
                    self.id
                ));
                // Nothing the worker held is trusted after a panic, so it
                // writes no manifest, only the status.
                self.listed = false;
                Halt::End(Ending::failed("InternalServerError", PANICKED))
            }
        };
        if let Halt::End(ending) = halt
            && catch_unwind(AssertUnwindSafe(|| self.finish(ending))).is_err()
        {
            crate::stderr::stderr_line(format_args!(
                "dynoxide: bulk operation {} couldn't be ended after an internal error",
                self.id
            ));
        }
    }

    /// Run `f` holding the engine lock, as the engine's own work and in the
    /// operation's region. A panic in `f` is caught inside the lock, where a
    /// transaction it left open is rolled back, and carried on once the lock
    /// is released, so the lock is never poisoned and the next request finds
    /// no transaction open. With `hand_off`, the lock is handed on to the
    /// requests waiting for it before this returns.
    fn locked<T>(&mut self, hand_off: bool, f: impl FnOnce(&mut Self, &Storage) -> T) -> Result<T> {
        let db = self.db.clone();
        let region = (!self.region.is_empty()).then(|| self.region.clone());
        let (caught, hand_off) = db.with_storage(|s| {
            let caught = catch_unwind(AssertUnwindSafe(|| {
                crate::region::with_region(region, || {
                    crate::actions::pending_changes::as_background(|| f(self, s))
                })
            }));
            if caught.is_err() {
                // Nothing to roll back is fine: the panic came outside a
                // transaction.
                let _ = s.rollback();
            }
            Ok((caught, hand_off.then(|| db.inner.start_hand_off())))
        })?;
        if let Some(hand_off) = hand_off {
            hand_off.wait();
        }
        match caught {
            Ok(value) => Ok(value),
            Err(panic) => std::panic::resume_unwind(panic),
        }
    }

    /// One write to the row by the write rule, inside the lock: re-read the
    /// row in a write transaction, stop if it has gone or its nonce isn't the
    /// one this worker last wrote, and otherwise apply `f`, renew the lease
    /// and write a new nonce.
    fn write<T>(
        &mut self,
        s: &Storage,
        f: impl FnOnce(&mut OperationRow, f64) -> T,
    ) -> Result<Rule<T>> {
        let id = self.id.clone();
        let nonce = self.nonce;
        #[cfg(test)]
        let worker: &Self = self;
        let written = pollster::block_on(with_write_transaction(s, async {
            #[cfg(test)]
            if worker.hook(Point::InRowWrite) == Act::StorageFault {
                return Err(DynoxideError::InternalServerError(
                    "a storage fault injected by a test".to_string(),
                ));
            }
            let Some(mut row) = record::load(s, &id).await? else {
                return Ok(None);
            };
            if row.nonce != nonce {
                return Ok(None);
            }
            // A lease the clock says has passed is renewed all the same: the
            // nonce shows nothing has ended the operation since this worker
            // last wrote, and a renewal paced by `Instant` falls behind the
            // wall clock when the machine sleeps or its clock is set forward.
            let now = s.clock().now_unix_secs_f64();
            let value = f(&mut row, now);
            row.nonce = record::new_nonce(row.nonce);
            row.lease_until = now + record::LEASE_SECS;
            row.last_renewed = now;
            record::store(s, &row).await?;
            Ok(Some((value, row.nonce)))
        }))?;
        Ok(match written {
            Some((value, nonce)) => {
                self.nonce = nonce;
                self.last_renewal = Instant::now();
                Rule::Done(value)
            }
            None => Rule::Lost,
        })
    }

    /// Note a storage fault, and fail the operation once they have gone on
    /// for longer than the retry budget. Otherwise pause before the retry,
    /// renewing the lease and watching the stop flag meanwhile.
    fn after_fault(&mut self, fault: &DynoxideError) -> std::result::Result<(), Halt> {
        let (since, count) = *self.faulting.get_or_insert((Instant::now(), 0));
        if since.elapsed() >= self.limits.retry_budget {
            return Err(Ending::failed(
                "InternalServerError",
                format!(
                    "Dynoxide stopped this bulk operation after its database file couldn't be \
                     written for {} seconds: {fault}",
                    self.limits.retry_budget.as_secs()
                ),
            )
            .into());
        }
        self.faulting = Some((since, count + 1));
        let pause = Duration::from_millis(50u64 << count.min(5)).min(Duration::from_secs(1));
        #[cfg(test)]
        self.hook(Point::RetryPause);
        let until = Instant::now() + pause;
        // The stop flag is read at least once, however short the pause.
        loop {
            if self.stop.load(Ordering::SeqCst) {
                return Err(Ending::shut_down().into());
            }
            if Instant::now() >= until {
                break;
            }
            std::thread::sleep(Duration::from_millis(10).min(pause));
        }
        if self.last_renewal.elapsed() >= self.limits.renew_every
            && let Ok(Ok(Rule::Lost)) = self.locked(false, |w, s| w.write(s, |_, _| ()))
        {
            return Err(Halt::Lost);
        }
        Ok(())
    }

    /// One write by the write rule in its own lock, tried again after
    /// storage faults within the retry budget.
    fn write_retrying<T>(
        &mut self,
        mut f: impl FnMut(&mut OperationRow, f64) -> T,
    ) -> std::result::Result<T, Halt> {
        loop {
            let result = self
                .locked(false, |w, s| w.write(s, &mut f))
                .and_then(|r| r);
            match result {
                Ok(Rule::Done(value)) => {
                    self.faulting = None;
                    return Ok(value);
                }
                Ok(Rule::Lost) => return Err(Halt::Lost),
                Err(fault) => self.after_fault(&fault)?,
            }
        }
    }

    /// The write that ends the operation, by the write rule in its own lock,
    /// tried again after storage faults for the retry budget, or for
    /// [`SHUTDOWN_WRITE_BUDGET`] once the worker has been asked to stop, as a
    /// shutdown waits for it. Unlike [`write_retrying`](Self::write_retrying),
    /// the stop flag doesn't end the tries, since this write records the stop.
    fn write_finally(&mut self, mut f: impl FnMut(&mut OperationRow, f64)) {
        let mut faulting: Option<(Instant, u32)> = None;
        loop {
            let result = self
                .locked(false, |w, s| w.write(s, &mut f))
                .and_then(|r| r);
            if result.is_ok() {
                return;
            }
            let (since, count) = *faulting.get_or_insert((Instant::now(), 0));
            let budget = if self.stop.load(Ordering::SeqCst) {
                SHUTDOWN_WRITE_BUDGET.min(self.limits.retry_budget)
            } else {
                self.limits.retry_budget
            };
            let left = budget.saturating_sub(since.elapsed());
            if left.is_zero() {
                return;
            }
            faulting = Some((since, count + 1));
            #[cfg(test)]
            self.hook(Point::RetryPause);
            std::thread::sleep(
                Duration::from_millis(50u64 << count.min(5))
                    .min(Duration::from_secs(1))
                    .min(left),
            );
        }
    }

    /// Renew the lease if it is due.
    fn renew_if_due(&mut self) -> std::result::Result<(), Halt> {
        if self.last_renewal.elapsed() >= self.limits.renew_every {
            self.write_retrying(|_, _| ())?;
        }
        Ok(())
    }

    /// Between two bounded reads of an object: stop if the stop flag is
    /// set, and renew the lease when it is due, ending the operation if a
    /// cancel has been asked for.
    fn between_reads(&mut self) -> std::result::Result<(), Halt> {
        #[cfg(test)]
        self.hook(Point::BetweenReads);
        if self.stop.load(Ordering::SeqCst) {
            return Err(Ending::shut_down().into());
        }
        self.renew_or_cancel()
    }

    /// Renew the lease if it is due, ending the operation if a cancel has
    /// been asked for.
    fn renew_or_cancel(&mut self) -> std::result::Result<(), Halt> {
        if self.last_renewal.elapsed() >= self.limits.renew_every
            && self.write_retrying(|row, _| row.cancel_requested)?
        {
            return Err(Ending::cancelled().into());
        }
        Ok(())
    }

    /// The next line of `reader`, returning to the worker between bounded
    /// reads.
    fn next_line<R: Read + 'static>(
        &mut self,
        reader: &mut ObjectReader<R>,
        bucket: &super::folder::Bucket,
        key: &str,
    ) -> std::result::Result<Option<Line>, Halt> {
        loop {
            let step = reader
                .step(self.limits.read_budget)
                .map_err(|e| Ending::folder(&bucket.unreadable(key, e)))?;
            match step {
                Step::Line(line) => return Ok(Some(line)),
                Step::End => return Ok(None),
                Step::Pause => self.between_reads()?,
            }
        }
    }

    /// Step 1, inside the lock: the table is still the one the operation
    /// started on and has gained no index, and no cancel has been asked for.
    /// The row's write is made whatever the checks find, so the nonce moves
    /// on at every check.
    fn check(&mut self, s: &Storage) -> Result<std::result::Result<(OperationRow, Defs), Halt>> {
        let meta = pollster::block_on(s.fresh_table_metadata(&self.table_name))?;
        let fault = match &meta {
            None => Some(table_gone()),
            Some(meta) if crate::actions::table_id_of(meta) != self.table_id => Some(table_gone()),
            // An index made again under the same name with another
            // definition counts as added. DynamoDB's answer for that isn't
            // captured, so this follows the captured index added.
            Some(meta) => record::indexes(meta)?
                .shapes
                .iter()
                .any(|shape| !self.index_shapes.contains(shape))
                .then(|| Ending::failed("ResourceInUseException", INDEX_ADDED)),
        };
        let row = match self.write(s, |row, _| row.clone())? {
            Rule::Done(row) => row,
            Rule::Lost => return Ok(Err(Halt::Lost)),
        };
        if let Some(fault) = fault {
            return Ok(Err(fault.into()));
        }
        if row.cancel_requested {
            return Ok(Err(Ending::cancelled().into()));
        }
        let Some(meta) = meta else {
            return Ok(Err(table_gone().into()));
        };
        Ok(Ok((row, Defs::of(meta)?)))
    }

    /// The first locked step: read the row, then step 1's checks, before
    /// anything is listed.
    fn first_step(&mut self) -> std::result::Result<OperationRow, Halt> {
        loop {
            let result = self
                .locked(false, |w, s| {
                    let Some(row) = pollster::block_on(record::load(s, &w.id))? else {
                        // The start that made the worker was not committed.
                        return Ok(Err(Halt::Lost));
                    };
                    w.region = row.region.clone();
                    w.table_name = row.table_name.clone();
                    w.table_id = row.table_id.clone();
                    w.index_shapes = row.index_shapes.clone();
                    w.check(s)
                })
                .and_then(|r| r);
            match result {
                Ok(Ok((row, _))) => {
                    self.faulting = None;
                    return Ok(row);
                }
                Ok(Err(halt)) => return Err(halt),
                Err(fault) => self.after_fault(&fault)?,
            }
        }
    }

    /// Run the operation to the point its ending is known.
    fn work(&mut self) -> std::result::Result<Ending, Halt> {
        #[cfg(test)]
        self.hook(Point::BeforeFirstStep);
        let row = self.first_step()?;
        let input = row.input.clone();
        let output = row.output.clone();

        #[cfg(test)]
        self.hook(Point::Listing);
        let root = self.db.bulk_put.s3_root().ok_or_else(|| {
            Ending::folder(&FolderFault::NoRoot {
                bucket: input.s3_bucket.clone().unwrap_or_default(),
            })
        })?;
        let bucket = root
            .bucket(input.s3_bucket.as_deref().unwrap_or_default())
            .map_err(|f| Ending::folder(&f))?;
        // A listing past the object limit stops there, and a long one checks
        // for a shutdown, and for a cancel, as a long read does.
        let max_objects = self.limits.max_objects;
        let objects = bucket.list_within(
            input.s3_key_prefix.as_deref().unwrap_or(""),
            max_objects,
            || {
                #[cfg(test)]
                self.hook(Point::ListingCheck);
                if self.stop.load(Ordering::SeqCst) {
                    return Err(Ending::shut_down().into());
                }
                self.renew_or_cancel()
            },
        )?;
        self.check_limits(&objects, &row.performance_tier)?;
        let out_bucket = root
            .bucket(output.s3_bucket.as_deref().unwrap_or_default())
            .map_err(|f| Ending::folder(&f))?;
        let wanted = output
            .output_type
            .iter()
            .flatten()
            .filter_map(|t| match t.as_str() {
                ERROR => Some(Kind::Error),
                CONDITION_CHECK_FAILURE => Some(Kind::ConditionCheckFailure),
                _ => None,
            })
            .collect();
        self.output = Some(
            Output::begin(
                out_bucket,
                output.s3_key_prefix.clone(),
                &self.id,
                wanted,
                self.limits.rotate_bytes,
            )
            .map_err(|f| Ending::folder(&f))?,
        );
        let total: u64 = objects.iter().map(|o| o.size).sum();
        let total = i64::try_from(total).unwrap_or(i64::MAX);
        self.progress = vec![
            ObjectProgress {
                status: report::NOT_PROCESSED,
                ranges: Vec::new(),
                etag: None,
            };
            objects.len()
        ];
        self.objects = objects;
        self.bucket = Some(bucket);
        self.write_retrying(|row, _| row.total_input_bytes = Some(total))?;
        self.listed = true;
        #[cfg(test)]
        self.hook(Point::AfterListing);

        let format = match input.input_format.as_deref() {
            #[cfg(feature = "bulk-put-ion")]
            Some(ION) => Format::Ion,
            _ => Format::DynamoDbJson,
        };
        let compression = match input.input_compression_type.as_deref() {
            Some("GZIP") => Compression::Gzip,
            Some("ZSTD") => Compression::Zstd,
            _ => Compression::None,
        };
        for index in 0..self.objects.len() {
            if self.stop.load(Ordering::SeqCst) {
                return Err(Ending::shut_down().into());
            }
            self.renew_if_due()?;
            self.read_object(index, format, compression)?;
        }
        Ok(Ending {
            status: COMPLETED,
            failure: None,
        })
    }

    /// The after-start limits on the input's listing.
    fn check_limits(&self, objects: &[ListedObject], tier: &str) -> std::result::Result<(), Halt> {
        let limits = &self.limits;
        if objects.len() > limits.max_objects {
            return Err(Ending::failed(
                "S3ObjectsCountLimitExceeded",
                format!(
                    "The input holds more than the {} S3 objects a bulk operation can read.",
                    limits.max_objects
                ),
            )
            .into());
        }
        if let Some(object) = objects.iter().find(|o| o.size > limits.max_object_bytes) {
            return Err(Ending::failed(
                "InputObjectTooLarge",
                format!(
                    "S3 object {} is {} bytes, more than the {} bytes a bulk operation can read \
                     from one object.",
                    object.key, object.size, limits.max_object_bytes
                ),
            )
            .into());
        }
        let total: u64 = objects.iter().map(|o| o.size).sum();
        let max = if tier == crate::actions::start_bulk_put_items::ACCELERATED {
            limits.max_accelerated_bytes
        } else {
            limits.max_standard_bytes
        };
        if total > max {
            return Err(Ending::failed(
                "SizeLimitExceeded",
                format!(
                    "The input is {total} bytes, more than the {max} bytes a bulk operation in \
                     performance tier {tier} can read."
                ),
            )
            .into());
        }
        Ok(())
    }

    /// Read object `index` and write its records, a page at a time, and note
    /// what the manifest says of it. Reading and decompressing happen outside
    /// the lock.
    fn read_object(
        &mut self,
        index: usize,
        format: Format,
        compression: Compression,
    ) -> std::result::Result<(), Halt> {
        self.object_records = 0;
        match self.read_object_pages(index, format, compression) {
            Ok(progress) => {
                self.progress[index] = progress;
                Ok(())
            }
            Err(halt) => {
                // What the manifest says of an object the operation ended in,
                // however it ended: the records written or refused before
                // the end, and none that had been read but not reached.
                let done = self.object_records;
                self.progress[index] = ObjectProgress {
                    status: if done == 0 {
                        report::NOT_PROCESSED
                    } else {
                        report::PARTIALLY_PROCESSED
                    },
                    ranges: if done == 0 {
                        Vec::new()
                    } else {
                        vec![[0, done - 1]]
                    },
                    etag: None,
                };
                Err(halt)
            }
        }
    }

    /// The body of [`read_object`](Self::read_object): what the manifest says
    /// of an object read to its end.
    fn read_object_pages(
        &mut self,
        index: usize,
        format: Format,
        compression: Compression,
    ) -> std::result::Result<ObjectProgress, Halt> {
        let object = self.objects[index].clone();
        let Some(bucket) = self.bucket.clone() else {
            return Ok(self.progress[index].clone());
        };
        let file = bucket.open(&object).map_err(|f| Ending::folder(&f))?;
        let check = file
            .try_clone()
            .map_err(|e| Ending::folder(&bucket.unreadable(&object.key, e)))?;
        let source_arn = report::object_arn(bucket.name(), &object.key);
        // Only the bytes the listing saw are read, so a record added to the
        // object after it was listed is never written.
        let mut reader = ObjectReader::new(file.take(object.size), format, compression);
        let mut pending: VecDeque<Line> = VecDeque::new();
        let mut ended = false;
        let mut stopped = false;
        loop {
            if pending.is_empty() && !ended {
                let mut bytes = 0;
                while pending.len() < self.limits.page_records && bytes < self.limits.page_bytes {
                    let line = self.next_line(&mut reader, &bucket, &object.key)?;
                    #[cfg(test)]
                    self.hook(Point::LineRead);
                    let Some(line) = line else {
                        ended = true;
                        break;
                    };
                    bytes += match &line {
                        Line::Record(record) => record.held_bytes(),
                        Line::RecordFault { message, .. } => message.len(),
                        Line::Stop { message } => {
                            stopped = true;
                            message.len()
                        }
                    };
                    pending.push_back(line);
                }
            }
            if pending.is_empty() {
                break;
            }
            // An object changed since it was listed stops the operation
            // before the next page of it is written.
            bucket
                .check_unchanged(&object, &check)
                .map_err(|f| Ending::folder(&f))?;
            self.write_page(&mut pending, &source_arn, index)?;
        }
        let ranges = reader.processed_ranges();
        let unreadable = |e| Halt::from(Ending::folder(&bucket.unreadable(&object.key, e)));
        let end = reader.finish(self.limits.read_budget, unreadable, || self.between_reads())?;
        bucket
            .check_unchanged(&object, &check)
            .map_err(|f| Ending::folder(&f))?;
        Ok(ObjectProgress {
            status: if stopped {
                report::PARTIALLY_PROCESSED
            } else {
                report::FULLY_PROCESSED
            },
            ranges,
            etag: Some(end.etag),
        })
    }

    /// Write the lines in `pending` a page at a time, until each has been
    /// written or the operation has to end.
    fn write_page(
        &mut self,
        pending: &mut VecDeque<Line>,
        source_arn: &str,
        object: usize,
    ) -> std::result::Result<(), Halt> {
        while !pending.is_empty() {
            if self.stop.load(Ordering::SeqCst) {
                return Err(Ending::shut_down().into());
            }
            self.page += 1;
            let page = self.page;
            let outcome = self
                .locked(true, |w, s| {
                    w.page_in_lock(s, pending, source_arn, object, page)
                })
                .and_then(|r| r);
            let then = match outcome {
                Err(fault) => {
                    self.after_fault(&fault)?;
                    continue;
                }
                Ok(Err(halt)) => return Err(halt),
                Ok(Ok(PageOutcome::Then(then))) => then,
                Ok(Ok(PageOutcome::Step4Failed(failed))) => {
                    let (tally, then, fault) = *failed;
                    let object = object as u64;
                    // The page's records are in the table: if the operation
                    // has to end before its counts are stored, the final
                    // write stores them.
                    let stored = self.after_fault(&fault).and_then(|()| {
                        self.write_retrying(|row, _| add_tally(row, &tally, object))
                    });
                    if let Err(halt) = stored {
                        if matches!(halt, Halt::End(_)) {
                            self.unstored = Some((tally, object));
                        }
                        return Err(halt);
                    }
                    then
                }
            };
            #[cfg(test)]
            self.hook(Point::BetweenPages { page });
            match then {
                PageEnd::Done => self.faulting = None,
                PageEnd::Retry(fault) => self.after_fault(&fault)?,
                PageEnd::Stop => return Err(Ending::shut_down().into()),
                PageEnd::End(ending) => return Err(ending.into()),
            }
        }
        Ok(())
    }

    /// One page inside the lock: steps 1 to 4.
    fn page_in_lock(
        &mut self,
        s: &Storage,
        pending: &mut VecDeque<Line>,
        source_arn: &str,
        object: usize,
        page: u64,
    ) -> Result<std::result::Result<PageOutcome, Halt>> {
        #[cfg(not(test))]
        let _ = page;
        // Step 1.
        let defs = match self.check(s)? {
            Ok((_, defs)) => defs,
            Err(halt) => return Ok(Err(halt)),
        };

        // Step 2.
        let mut tally = Tally::default();
        let mut errors = Vec::new();
        let mut conditions = Vec::new();
        let mut then = PageEnd::Done;
        let mut item = 0;
        while let Some(line) = pending.front() {
            if item > 0 && self.stop.load(Ordering::SeqCst) {
                then = PageEnd::Stop;
                break;
            }
            #[cfg(test)]
            self.hook(Point::BeforeItem { page, item });
            item += 1;
            match self.write_record(s, &defs, line, source_arn) {
                RecordOutcome::Written(usage) => {
                    tally.processed += 1;
                    tally.usage.add(&usage);
                }
                RecordOutcome::ConditionFailed(report_line, usage) => {
                    tally.processed += 1;
                    tally.usage.add(&usage);
                    conditions.push(report_line);
                }
                RecordOutcome::Refused(report_line) => {
                    tally.processed += 1;
                    tally.failed += 1;
                    errors.push(report_line);
                }
                RecordOutcome::Retry(fault) => {
                    then = PageEnd::Retry(fault);
                    break;
                }
                RecordOutcome::End(ending) => {
                    then = PageEnd::End(ending);
                    break;
                }
            }
            if !matches!(line, Line::Stop { .. }) {
                tally.records += 1;
                self.object_records += 1;
            }
            pending.pop_front();
        }

        // Step 3. A report that can't be written ends the operation, but the
        // page's records are in the table, so step 4 still stores its counts.
        if let Some(output) = self.output.as_mut() {
            let appended = output
                .append(Kind::Error, &errors)
                .and_then(|()| output.append(Kind::ConditionCheckFailure, &conditions));
            if let Err(fault) = appended {
                then = PageEnd::End(Ending::folder(&fault));
            }
        }

        // Step 4.
        #[cfg(test)]
        self.hook(Point::BeforeStep4 { page });
        #[cfg(test)]
        if self.hook(Point::Step4 { page }) == Act::StorageFault {
            return Ok(Ok(PageOutcome::Step4Failed(Box::new((
                tally,
                then,
                DynoxideError::InternalServerError("a storage fault injected by a test".into()),
            )))));
        }
        let object = object as u64;
        match self.write(s, |row, _| add_tally(row, &tally, object)) {
            Ok(Rule::Done(())) => Ok(Ok(PageOutcome::Then(then))),
            Ok(Rule::Lost) => Ok(Err(Halt::Lost)),
            Err(fault) => Ok(Ok(PageOutcome::Step4Failed(Box::new((tally, then, fault))))),
        }
    }

    /// Write one line's record through PutItem, and sort what it gave.
    fn write_record(
        &self,
        s: &Storage,
        defs: &Defs,
        line: &Line,
        source_arn: &str,
    ) -> RecordOutcome {
        let location = |item_index| ItemLocation {
            input_source_arn: source_arn.to_string(),
            item_index,
        };
        let refused = |item_index, message: String, new_image| {
            RecordOutcome::Refused(ReportLine {
                item_location: location(item_index),
                error_messages: vec![message],
                new_image,
                old_image: None,
            })
        };
        let record = match line {
            Line::RecordFault { index, message } => {
                return refused(Some(*index), message.clone(), None);
            }
            Line::Stop { message } => return refused(None, message.clone(), None),
            Line::Record(record) => record,
        };
        let new_image = || raw(record.item_json().to_string()).map(|item| Image { item });
        let request = match input::decode_put_item(&record.put_item_body(&self.table_name)) {
            Ok(request) => request,
            Err(err) => return refused(Some(record.index), input::error_message(&err), None),
        };
        let usage = defs.usage_of(&request.item);
        let item_was_empty = request.item.is_empty();
        let written = pollster::block_on(crate::actions::put_item::execute_for_bulk(
            s, request, &defs.meta,
        ));
        match written {
            Ok(response) => {
                let mut usage = usage;
                if let Some(vectors) = response
                    .consumed_capacity
                    .and_then(|capacity| capacity.vector_indexes)
                {
                    let into = usage.vector.get_or_insert_with(Default::default);
                    for (name, detail) in vectors {
                        *into.entry(name).or_default() += detail.vector_write_request_bytes as i64;
                    }
                }
                RecordOutcome::Written(usage)
            }
            Err(DynoxideError::ConditionalCheckFailedException(message, existing)) => {
                let usage = defs.usage_of_condition_failure(existing.as_ref());
                let old_image = existing
                    .as_ref()
                    .and_then(|item| serde_json::to_string(item).ok())
                    .and_then(raw)
                    .map(|item| Image { item });
                RecordOutcome::ConditionFailed(
                    ReportLine {
                        item_location: location(Some(record.index)),
                        error_messages: vec![message],
                        new_image: new_image(),
                        old_image,
                    },
                    usage,
                )
            }
            Err(
                fault @ (DynoxideError::InternalServerError(_)
                | DynoxideError::SqliteError(_)
                | DynoxideError::ResourceInUseException(_)),
            ) => RecordOutcome::Retry(fault),
            Err(DynoxideError::ResourceNotFoundException(_)) => RecordOutcome::End(table_gone()),
            Err(DynoxideError::ItemCollectionSizeLimitExceededException(message)) => {
                RecordOutcome::End(Ending::failed(
                    "DynamoDBItemCollectionSizeLimitExceededException",
                    message,
                ))
            }
            Err(err) => {
                let message = input::error_message(&err);
                // DynamoDB's report shows the item for a missing key on an
                // item that has attributes, and not otherwise (eu-west-2 and
                // us-west-2, 2 December 2026).
                let image = (!item_was_empty
                    && message
                        .starts_with("One or more parameter values were invalid: Missing the key"))
                .then(new_image)
                .flatten();
                refused(Some(record.index), message, image)
            }
        }
    }

    /// End the operation: the manifest, when the input was listed, then the
    /// final status, both in one write by the write rule. The manifest is
    /// written only while the row is still this worker's, so never after
    /// the engine's shutdown has ended the operation.
    fn finish(&mut self, ending: Ending) {
        let manifest = if self.listed
            && let Some(output) = self.output.take()
        {
            // Only an object read to its end has an ETag, so after a failure,
            // a cancel or a shutdown the objects not read to their end have
            // none. Hashing them here would read what could be most of the
            // input while the table waits for the status to take another
            // operation.
            let bucket = self.bucket.as_ref().map_or("", |b| b.name());
            let lines: Vec<ManifestLine> = self
                .objects
                .iter()
                .zip(&self.progress)
                .map(|(object, progress)| ManifestLine {
                    input_source_arn: report::object_arn(bucket, &object.key),
                    file_processing_status: progress.status,
                    processed_ranges: progress.ranges.clone(),
                    etag: progress.etag.clone(),
                })
                .collect();
            Some((output, lines))
        } else {
            None
        };
        // The final write has a retry budget of its own. One that can't be
        // made leaves the lease to run out, and the operation then reads as
        // stopped.
        self.faulting = None;
        let unstored = self.unstored.take();
        self.write_finally(|row, now| {
            let mut ending = ending.clone();
            if let Some((output, lines)) = &manifest
                && let Err(fault) = output.write_manifest(lines)
            {
                ending = Ending::failed(
                    fault.failure_code(),
                    format!("Manifest is not available. {}", fault.message()),
                );
            }
            if let Some((tally, object)) = &unstored {
                add_tally(row, tally, *object);
            }
            let status = if ending.status == COMPLETED && row.failed_item_count > 0 {
                COMPLETED_WITH_ERRORS
            } else {
                ending.status
            };
            row.end(status, ending.failure, now);
        });
    }
}

/// Add one page's counts and usage to the row and move its checkpoint. The
/// status is left alone, so a cancel written since step 1 is kept.
fn add_tally(row: &mut OperationRow, tally: &Tally, object: u64) {
    row.processed_item_count += tally.processed;
    row.failed_item_count += tally.failed;
    row.usage.add(&tally.usage);
    if row.checkpoint.object != object {
        row.checkpoint.object = object;
        row.checkpoint.records = 0;
    }
    row.checkpoint.records += tally.records;
}

/// Ask every worker of `db`'s engine to stop, give them up to five seconds,
/// then end each operation of this engine still running with the shutdown
/// message, trying that write for up to two seconds more.
pub(crate) fn stop_all(db: &crate::Database) -> Result<()> {
    let engine = &db.bulk_put;
    if !engine.ask_all_to_stop() {
        return Ok(());
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    while !engine.all_finished() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    // Tried again after a storage fault for a short while, as a worker's own
    // final write is at a shutdown. One that still fails leaves each such
    // operation to its lease.
    let give_up = Instant::now() + SHUTDOWN_WRITE_BUDGET;
    let mut pause = Duration::from_millis(50);
    loop {
        let ended = db.with_storage(|s| {
            pollster::block_on(with_write_transaction(s, async {
                let now = s.clock().now_unix_secs_f64();
                for mut row in record::all(s).await? {
                    if row.running() && row.owner == engine.owner() && engine.is_running(&row.id) {
                        row.end(
                            FAILED,
                            Some(("InternalServerError", SHUT_DOWN.to_string())),
                            now,
                        );
                        row.nonce = record::new_nonce(row.nonce);
                        record::store(s, &row).await?;
                    }
                }
                Ok(())
            }))
        });
        if ended.is_ok() || Instant::now() + pause >= give_up {
            return ended;
        }
        std::thread::sleep(pause);
        pause = (pause * 2).min(Duration::from_millis(500));
    }
}
