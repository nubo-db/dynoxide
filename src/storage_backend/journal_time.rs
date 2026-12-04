//! The time the restore journal's triggers stamp a row with.
//!
//! The triggers read it from the SQL function `dynoxide_journal_ms()` (see
//! `sql_builders::create_journal_triggers`), which each backend registers on
//! every connection that can write a data table: the native backend through
//! rusqlite (see `JournalTime` in `storage.rs`), the wasm backend through the
//! sqlite-wasm bridge. A connection without the function fails any write to a
//! table with recovery on, and writes nothing.
//!
//! Inside a transaction the backend began, the time is read from the clock
//! once, at the first row, and every later row of the transaction gets the
//! same value, so everything one request writes carries one time. Outside
//! one, each statement commits on its own and each call reads the clock.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use super::clock::{Clock, SystemClock};

/// One connection's journal time: the clock it reads, and the time fixed for
/// the open write transaction, if one is open and has journalled a row.
pub(crate) struct JournalTime {
    in_transaction: AtomicBool,
    fixed: Mutex<Option<i64>>,
    clock: Mutex<Arc<dyn Clock>>,
}

impl JournalTime {
    /// A journal time reading the system clock, with no transaction open.
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            in_transaction: AtomicBool::new(false),
            fixed: Mutex::new(None),
            clock: Mutex::new(Arc::new(SystemClock)),
        })
    }

    /// Read time from `clock` from now on.
    pub(crate) fn set_clock(&self, clock: Arc<dyn Clock>) {
        *self.clock.lock().unwrap_or_else(|e| e.into_inner()) = clock;
    }

    /// The time to stamp a journal row with, in milliseconds since the epoch:
    /// the transaction's fixed time, fixing it now if this is its first row,
    /// or the clock's time outside a transaction.
    pub(crate) fn now_ms(&self) -> i64 {
        let read = || {
            let clock = self.clock.lock().unwrap_or_else(|e| e.into_inner()).clone();
            super::clock::now_unix_millis(clock.as_ref())
        };
        if self.in_transaction.load(Ordering::Relaxed) {
            *self
                .fixed
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get_or_insert_with(read)
        } else {
            read()
        }
    }

    /// A write transaction has begun: its first journalled row fixes the time.
    pub(crate) fn begin(&self) {
        *self.fixed.lock().unwrap_or_else(|e| e.into_inner()) = None;
        self.in_transaction.store(true, Ordering::Relaxed);
    }

    /// The transaction is over, committed or rolled back.
    pub(crate) fn end(&self) {
        self.in_transaction.store(false, Ordering::Relaxed);
        *self.fixed.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage_backend::ManualClock;

    #[test]
    fn a_transaction_keeps_the_time_of_its_first_row() {
        let clock = ManualClock::new(1_000);
        let time = JournalTime::new();
        time.set_clock(clock.arc());
        let second = std::time::Duration::from_secs(1);

        assert_eq!(time.now_ms(), 1_000_000);
        time.begin();
        clock.tick(second);
        assert_eq!(time.now_ms(), 1_001_000, "the first row reads the clock");
        clock.tick(second);
        assert_eq!(time.now_ms(), 1_001_000, "later rows keep its time");
        time.end();
        assert_eq!(time.now_ms(), 1_002_000, "outside one, each call reads it");
    }
}
