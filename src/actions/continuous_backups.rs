//! Point-in-time recovery: whether it is on for a table, its recovery period
//! and the window a restore can reach back over.
//!
//! With recovery on, every write to the table is journalled below the
//! request handlers (see `sql_builders::create_journal_triggers`), and the
//! table's record of [`Kind::ContinuousBackups`] holds the period and the
//! window's floor: the earliest time the journal still has every write
//! after. A table with recovery off has no record, no triggers and no journal
//! rows.
//!
//! The window runs from the later of the floor and the period before now, to
//! now. The floor only moves forward:
//!
//! - Turning recovery on reads the clock inside the write transaction, takes
//!   that as the floor, and removes any rows left for the table.
//! - Trimming removes the rows older than the period and raises the floor to
//!   match, in one transaction, so a period lengthened later, or a clock set
//!   back, can't reopen a stretch whose rows are gone.
//! - Changing the period first raises the floor to where the old period put
//!   the window's start, for the same reason.
//!
//! Rows are chosen by their sequence number, never by their time alone, so a
//! clock that moved backwards doesn't reorder the table's history: the cut
//! for a time is the newest row stamped at or before it, and everything
//! journalled after that row is undone.

// Nothing turns recovery on until UpdateContinuousBackups is served.
#![cfg_attr(not(test), expect(dead_code))]

use serde::{Deserialize, Serialize};

use super::table_records::{self, Kind};
use crate::errors::Result;
use crate::storage::TableMetadata;
use crate::storage_backend::StorageBackend;

const MS_PER_DAY: i64 = 86_400_000;

/// A table's point-in-time recovery, as stored while it is on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Recovery {
    /// The earliest time, in milliseconds since the epoch, the journal has
    /// every write after.
    #[serde(rename = "FloorMs")]
    pub(crate) floor_ms: i64,
    #[serde(rename = "RecoveryPeriodInDays")]
    pub(crate) period_days: u32,
}

impl Recovery {
    fn period_ms(&self) -> i64 {
        i64::from(self.period_days) * MS_PER_DAY
    }

    /// The start of the window at `now_ms`: the later of the floor and the
    /// period before now. It doesn't depend on whether a trim has run.
    pub(crate) fn earliest_ms(&self, now_ms: i64) -> i64 {
        self.floor_ms.max(now_ms - self.period_ms())
    }
}

/// `meta`'s table's recovery, `None` while it is off.
pub(crate) async fn load<S: StorageBackend>(
    storage: &S,
    meta: &TableMetadata,
) -> Result<Option<Recovery>> {
    table_records::load(storage, Kind::ContinuousBackups, meta).await
}

/// Turn recovery on for `meta`'s table with a period of `period_days`, or
/// change the period of a table that has it on, inside the caller's write
/// transaction. Returns the recovery as stored.
pub(crate) async fn turn_on<S: StorageBackend>(
    storage: &S,
    meta: &TableMetadata,
    period_days: u32,
) -> Result<Recovery> {
    let now_ms = crate::storage_backend::clock::now_unix_millis(storage.clock());
    let recovery = match load(storage, meta).await? {
        Some(on) => Recovery {
            // Where the old period put the window's start, so lengthening
            // the period can't reach back past rows the old one let go.
            floor_ms: on.earliest_ms(now_ms),
            period_days,
        },
        None => {
            let table_id = super::table_id_of(meta);
            storage.stop_journal(None, &table_id).await?;
            storage
                .create_journal_triggers(meta.data_table(), &table_id)
                .await?;
            Recovery {
                floor_ms: now_ms,
                period_days,
            }
        }
    };
    table_records::store(storage, Kind::ContinuousBackups, meta, &recovery).await?;
    Ok(recovery)
}

/// Turn recovery off for `meta`'s table, inside the caller's write
/// transaction: its triggers, its journal rows and its record go together.
pub(crate) async fn turn_off<S: StorageBackend>(storage: &S, meta: &TableMetadata) -> Result<()> {
    storage
        .stop_journal(Some(meta.data_table()), &super::table_id_of(meta))
        .await?;
    storage
        .delete_records(&[Kind::ContinuousBackups.key(&meta.table_name)])
        .await?;
    Ok(())
}

/// Remove the journal rows of `meta`'s table that are older than its period,
/// and raise the floor to the period's start, inside the caller's write
/// transaction. Returns the recovery as it now stands.
pub(crate) async fn trim<S: StorageBackend>(
    storage: &S,
    meta: &TableMetadata,
    recovery: Recovery,
) -> Result<Recovery> {
    let now_ms = crate::storage_backend::clock::now_unix_millis(storage.clock());
    let start_ms = now_ms - recovery.period_ms();
    if start_ms <= recovery.floor_ms {
        return Ok(recovery);
    }
    let table_id = super::table_id_of(meta);
    // Every row up to the newest stamped at or before the period's start, by
    // sequence: a restore to any time from the start on undoes only rows
    // after its own cut, which is never below this one.
    let cut = storage.journal_cut(&table_id, start_ms).await?;
    if cut > 0 {
        storage.trim_journal(&table_id, cut).await?;
    }
    let trimmed = Recovery {
        floor_ms: start_ms,
        ..recovery
    };
    table_records::store(storage, Kind::ContinuousBackups, meta, &trimmed).await?;
    Ok(trimmed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_window_starts_at_the_later_of_the_floor_and_the_period() {
        let recovery = Recovery {
            floor_ms: 10 * MS_PER_DAY,
            period_days: 2,
        };
        assert_eq!(recovery.earliest_ms(11 * MS_PER_DAY), 10 * MS_PER_DAY);
        assert_eq!(recovery.earliest_ms(15 * MS_PER_DAY), 13 * MS_PER_DAY);
        // A clock set back before the floor leaves the window at the floor.
        assert_eq!(recovery.earliest_ms(MS_PER_DAY), 10 * MS_PER_DAY);
    }
}
