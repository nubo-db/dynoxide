//! Point-in-time recovery: DescribeContinuousBackups,
//! UpdateContinuousBackups and RestoreTableToPointInTime, and the window a
//! restore can reach back over.
//!
//! With recovery on, every write to the table is journalled below the
//! request handlers (see `sql_builders::create_journal_triggers`), and the
//! table's record of `Kind::ContinuousBackups` holds the period and the
//! window's floor: the earliest time the journal still has every write
//! after. A table with recovery off has no record, no triggers and no journal
//! rows.
//!
//! The window runs from the later of the floor and the period before now, to
//! now, and its start is always a whole second. The floor only moves forward:
//!
//! - Turning recovery on reads the clock inside the write transaction, takes
//!   that second as the floor, and removes any rows left for the table. A
//!   write made earlier in that second was never journalled, so a restore to
//!   a time in the second before the turn-on holds it. The floor stays the
//!   whole second because DynamoDB reports it and the suite restores to it.
//! - Trimming, which UpdateContinuousBackups runs and nothing else does,
//!   removes the rows older than the period and raises the floor to
//!   match, in one transaction, so a period lengthened later, or a clock set
//!   back, can't reopen a stretch whose rows are gone.
//! - Changing the period first raises the floor to where the old period put
//!   the window's start, for the same reason.
//!
//! Rows are chosen by their sequence number, never by their time alone, so a
//! clock that moved backwards doesn't reorder the table's history: the cut
//! for a time is the newest row stamped at or before it, and everything
//! journalled after that row is undone.
//!
//! Pinned by tests run against DynamoDB: recovery is off on a new table and
//! on as soon as UpdateContinuousBackups answers, with a 35-day period; the
//! earliest restorable time is the second it was turned on; the latest is
//! that same second straight after, and five minutes behind the clock once
//! that is later; a restore accepts any time from the earliest to now, and
//! the table it makes holds the items as they were then, with recovery off;
//! and the errors, their order and their wording.
//!
//! Following DynamoDB's API reference, not a capture: `RecoveryPeriodInDays`
//! is 1 to 35 and is 35 when an update leaves it out, even for a table that
//! has recovery on with another period; `ContinuousBackupsStatus` is always
//! `ENABLED`; `UseLatestRestorableTime` restores to the latest restorable
//! time reported, so it leaves out the writes of the last five minutes; a
//! restore takes the same overrides as a restore from a backup; and
//! `SourceTableArn` names the source as `SourceTableName` does. Refusing a
//! request that names the source both ways, or neither, is Dynoxide's
//! choice, in words modelled on DynamoDB's for the two times.

use std::collections::HashSet;

use serde::{Deserialize, Serialize};

use super::backups::{
    OverridesRaw, RestoreOverrides, faults_to_error, required, resolve_table_name,
    table_already_exists, table_name_faults, table_not_found, target_table_name_faults,
};
use super::helpers::with_write_transaction;
use super::pending_changes;
use super::restore::{self, Restored, SourceSchema};
use super::table_records::{self, Kind};
use crate::errors::{DynoxideError, Result};
use crate::storage::TableMetadata;
use crate::storage_backend::{BaseItemRow, StorageBackend, clock};

const MS_PER_DAY: i64 = 86_400_000;
const MS_PER_SECOND: i64 = 1000;

/// The recovery period a table takes when an update gives none, in days.
pub const DEFAULT_RECOVERY_PERIOD_DAYS: u32 = 35;

/// How far behind the clock the latest restorable time runs, once the
/// window is that long.
const LATEST_LAG_MS: i64 = 5 * 60 * 1000;

/// How many rows a restore reads at a time.
const RESTORE_PAGE: usize = 1000;

/// `ms` rounded down to the whole second.
fn whole_second(ms: i64) -> i64 {
    ms.div_euclid(MS_PER_SECOND) * MS_PER_SECOND
}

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
    /// second the period before now falls in. It doesn't depend on whether a
    /// trim has run.
    pub(crate) fn earliest_ms(&self, now_ms: i64) -> i64 {
        self.floor_ms.max(whole_second(now_ms - self.period_ms()))
    }

    /// The latest restorable time DynamoDB reports at `now_ms`: five minutes
    /// before now, or the start of the window while that is later.
    pub(crate) fn latest_ms(&self, now_ms: i64) -> i64 {
        self.earliest_ms(now_ms).max(now_ms - LATEST_LAG_MS)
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
    let now_ms = clock::now_unix_millis(storage.clock());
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
                floor_ms: whole_second(now_ms),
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
    let now_ms = clock::now_unix_millis(storage.clock());
    let start_ms = whole_second(now_ms - recovery.period_ms());
    let table_id = super::table_id_of(meta);
    // Every row up to the newest stamped at or before the period's start, by
    // sequence: a restore to any time from the start on undoes only rows
    // after its own cut, which is never below this one. That holds whether
    // or not the floor is already past the start, as it is once a period
    // change has raised it.
    let cut = storage.journal_cut(&table_id, start_ms).await?;
    if cut > 0 {
        storage.trim_journal(&table_id, cut).await?;
    }
    if start_ms <= recovery.floor_ms {
        return Ok(recovery);
    }
    let trimmed = Recovery {
        floor_ms: start_ms,
        ..recovery
    };
    table_records::store(storage, Kind::ContinuousBackups, meta, &trimmed).await?;
    Ok(trimmed)
}

// ---------------------------------------------------------------------------
// Times as the answers give them
// ---------------------------------------------------------------------------

/// `ms` as a restore refusal quotes a time: ISO 8601 in UTC, with the
/// milliseconds only when there are some.
fn quoted(ms: i64) -> String {
    let days = ms.div_euclid(MS_PER_DAY);
    let in_day = ms.rem_euclid(MS_PER_DAY);
    // Howard Hinnant's civil_from_days.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    let (secs, millis) = (in_day / 1000, in_day % 1000);
    let time = format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}",
        secs / 3600,
        secs / 60 % 60,
        secs % 60
    );
    if millis == 0 {
        format!("{time}Z")
    } else {
        format!("{time}.{millis:03}Z")
    }
}

fn epoch_seconds(ms: i64) -> f64 {
    ms as f64 / 1000.0
}

// ---------------------------------------------------------------------------
// DescribeContinuousBackups and UpdateContinuousBackups
// ---------------------------------------------------------------------------

/// A table's continuous backups, as both operations answer.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ContinuousBackupsDescription {
    /// Always `ENABLED`: every table has continuous backups.
    #[serde(rename = "ContinuousBackupsStatus")]
    pub continuous_backups_status: String,
    #[serde(rename = "PointInTimeRecoveryDescription")]
    pub point_in_time_recovery_description: PointInTimeRecoveryDescription,
}

/// Whether point-in-time recovery is on, and its window while it is.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PointInTimeRecoveryDescription {
    /// `ENABLED` or `DISABLED`.
    #[serde(rename = "PointInTimeRecoveryStatus")]
    pub point_in_time_recovery_status: String,
    #[serde(
        rename = "RecoveryPeriodInDays",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub recovery_period_in_days: Option<u32>,
    /// Seconds since the epoch, a whole second.
    #[serde(
        rename = "EarliestRestorableDateTime",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub earliest_restorable_date_time: Option<f64>,
    /// Seconds since the epoch.
    #[serde(
        rename = "LatestRestorableDateTime",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub latest_restorable_date_time: Option<f64>,
}

fn description(recovery: Option<Recovery>, now_ms: i64) -> ContinuousBackupsDescription {
    let pitr = match recovery {
        Some(on) => PointInTimeRecoveryDescription {
            point_in_time_recovery_status: "ENABLED".to_string(),
            recovery_period_in_days: Some(on.period_days),
            earliest_restorable_date_time: Some(epoch_seconds(on.earliest_ms(now_ms))),
            latest_restorable_date_time: Some(epoch_seconds(on.latest_ms(now_ms))),
        },
        None => PointInTimeRecoveryDescription {
            point_in_time_recovery_status: "DISABLED".to_string(),
            recovery_period_in_days: None,
            earliest_restorable_date_time: None,
            latest_restorable_date_time: None,
        },
    };
    ContinuousBackupsDescription {
        continuous_backups_status: "ENABLED".to_string(),
        point_in_time_recovery_description: pitr,
    }
}

/// The table `table_name` names, as these operations find one: with strict
/// timing on, a table still being created is one DynamoDB doesn't find yet.
async fn find_table<S: StorageBackend>(storage: &S, table_name: &str) -> Result<TableMetadata> {
    let found = storage.fresh_table_metadata(table_name).await?;
    let pending = pending_changes::request_about(table_name, found.as_ref());
    match found {
        Some(meta) if !pending.creating() => Ok(meta),
        _ => Err(table_not_found(table_name)),
    }
}

#[derive(Deserialize)]
struct TableRaw {
    #[serde(rename = "TableName", default)]
    table_name: Option<String>,
}

fn read_table_name<E: serde::de::Error>(
    table_name: Option<String>,
) -> std::result::Result<String, E> {
    let Some(table_name) = table_name else {
        return Err(E::custom(required("TableName")));
    };
    if let Some(msg) = crate::validation::control_table_name_rejection(&table_name) {
        return Err(E::custom(format!("VALIDATION:{msg}")));
    }
    Ok(table_name)
}

#[derive(Debug, Default)]
pub struct DescribeContinuousBackupsRequest {
    /// The table, by name or ARN.
    pub table_name: String,
}

impl<'de> Deserialize<'de> for DescribeContinuousBackupsRequest {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let raw = TableRaw::deserialize(d)?;
        Ok(Self {
            table_name: read_table_name(raw.table_name)?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DescribeContinuousBackupsResponse {
    #[serde(rename = "ContinuousBackupsDescription")]
    pub continuous_backups_description: ContinuousBackupsDescription,
}

pub async fn describe<S: StorageBackend>(
    storage: &S,
    request: DescribeContinuousBackupsRequest,
) -> Result<DescribeContinuousBackupsResponse> {
    let mut table_name = request.table_name;
    resolve_table_name(&mut table_name)?;
    let meta = find_table(storage, &table_name).await?;
    let recovery = load(storage, &meta).await?;
    let now_ms = clock::now_unix_millis(storage.clock());
    Ok(DescribeContinuousBackupsResponse {
        continuous_backups_description: description(recovery, now_ms),
    })
}

/// Whether point-in-time recovery is to be on, and its period.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct PointInTimeRecoverySpecification {
    #[serde(rename = "PointInTimeRecoveryEnabled")]
    pub point_in_time_recovery_enabled: bool,
    /// 1 to 35; 35 when left out. Ignored when turning recovery off.
    #[serde(
        rename = "RecoveryPeriodInDays",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub recovery_period_in_days: Option<u32>,
}

#[derive(Deserialize)]
struct UpdateRaw {
    #[serde(rename = "TableName", default)]
    table_name: Option<String>,
    #[serde(rename = "PointInTimeRecoverySpecification", default)]
    specification: Option<serde_json::Value>,
}

#[derive(Deserialize)]
struct SpecificationRaw {
    #[serde(rename = "PointInTimeRecoveryEnabled", default)]
    enabled: Option<bool>,
    #[serde(rename = "RecoveryPeriodInDays", default)]
    period_days: Option<i64>,
}

/// The faults in a recovery period, as the member's range constraint words
/// them. The wording is the API's usual constraint message, not a capture.
fn period_faults(period_days: i64) -> Vec<String> {
    let path = "pointInTimeRecoverySpecification.recoveryPeriodInDays";
    if period_days < 1 {
        vec![format!(
            "Value '{period_days}' at '{path}' failed to satisfy constraint: Member must have value greater than or equal to 1"
        )]
    } else if period_days > i64::from(DEFAULT_RECOVERY_PERIOD_DAYS) {
        vec![format!(
            "Value '{period_days}' at '{path}' failed to satisfy constraint: Member must have value less than or equal to 35"
        )]
    } else {
        Vec::new()
    }
}

#[derive(Debug, Default)]
pub struct UpdateContinuousBackupsRequest {
    /// The table, by name or ARN.
    pub table_name: String,
    pub point_in_time_recovery_specification: PointInTimeRecoverySpecification,
}

impl<'de> Deserialize<'de> for UpdateContinuousBackupsRequest {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let raw = UpdateRaw::deserialize(d)?;
        let table_name = read_table_name(raw.table_name)?;
        let specification = match raw.specification {
            None | Some(serde_json::Value::Null) => {
                return Err(serde::de::Error::custom(required(
                    "PointInTimeRecoverySpecification",
                )));
            }
            // DynamoDB doesn't read a structure from an array by position
            // here: `[true]` got a SerializationException with no message
            // (eu-west-2 and us-east-1, 2026-11-11).
            Some(serde_json::Value::Array(_)) => {
                return Err(serde::de::Error::custom(
                    crate::serde_errors::SERIALIZATION_MARKER,
                ));
            }
            Some(value) => {
                SpecificationRaw::deserialize(value).map_err(serde::de::Error::custom)?
            }
        };
        let mut faults = Vec::new();
        if specification.enabled.is_none() {
            faults.push(
                "Value null at 'pointInTimeRecoverySpecification.pointInTimeRecoveryEnabled' \
                 failed to satisfy constraint: Member must not be null"
                    .to_string(),
            );
        }
        if let Some(period_days) = specification.period_days {
            faults.extend(period_faults(period_days));
        }
        if let Some(msg) = crate::validation::format_validation_errors(&faults) {
            return Err(serde::de::Error::custom(format!("VALIDATION:{msg}")));
        }
        Ok(Self {
            table_name,
            point_in_time_recovery_specification: PointInTimeRecoverySpecification {
                point_in_time_recovery_enabled: specification.enabled.unwrap_or_default(),
                recovery_period_in_days: specification.period_days.map(|days| days as u32),
            },
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UpdateContinuousBackupsResponse {
    #[serde(rename = "ContinuousBackupsDescription")]
    pub continuous_backups_description: ContinuousBackupsDescription,
}

/// Turn point-in-time recovery on or off, or change its period. Turning it on
/// when it is on keeps the window and takes the new period, and trims the
/// journal to it.
pub async fn update<S: StorageBackend>(
    storage: &S,
    request: UpdateContinuousBackupsRequest,
) -> Result<UpdateContinuousBackupsResponse> {
    let mut table_name = request.table_name;
    resolve_table_name(&mut table_name)?;
    let specification = request.point_in_time_recovery_specification;
    if let Some(period_days) = specification.recovery_period_in_days {
        faults_to_error(&period_faults(i64::from(period_days)))?;
    }
    let recovery = with_write_transaction(storage, async {
        let meta = find_table(storage, &table_name).await?;
        if !specification.point_in_time_recovery_enabled {
            turn_off(storage, &meta).await?;
            return Ok(None);
        }
        let period_days = specification
            .recovery_period_in_days
            .unwrap_or(DEFAULT_RECOVERY_PERIOD_DAYS);
        let on = turn_on(storage, &meta, period_days).await?;
        Ok(Some(trim(storage, &meta, on).await?))
    })
    .await?;
    let now_ms = clock::now_unix_millis(storage.clock());
    Ok(UpdateContinuousBackupsResponse {
        continuous_backups_description: description(recovery, now_ms),
    })
}

// ---------------------------------------------------------------------------
// RestoreTableToPointInTime
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct RestoreRaw {
    #[serde(rename = "SourceTableArn", default)]
    source_table_arn: Option<String>,
    #[serde(rename = "SourceTableName", default)]
    source_table_name: Option<String>,
    #[serde(rename = "TargetTableName", default)]
    target_table_name: Option<String>,
    #[serde(rename = "UseLatestRestorableTime", default)]
    use_latest_restorable_time: Option<bool>,
    #[serde(rename = "RestoreDateTime", default)]
    restore_date_time: Option<f64>,
    #[serde(flatten)]
    overrides: OverridesRaw,
}

#[derive(Debug, Default)]
pub struct RestoreTableToPointInTimeRequest {
    /// The source table's ARN. Give this or `source_table_name`.
    pub source_table_arn: Option<String>,
    /// The source table's name. Give this or `source_table_arn`.
    pub source_table_name: Option<String>,
    /// The name of the table to create. A table of the name must not exist.
    pub target_table_name: String,
    /// Restore to the latest restorable time. Give this or
    /// `restore_date_time`.
    pub use_latest_restorable_time: Option<bool>,
    /// The time to restore to, in seconds since the epoch. Give this or
    /// `use_latest_restorable_time`.
    pub restore_date_time: Option<f64>,
    /// What the restored table changes from the source's.
    pub overrides: RestoreOverrides,
}

/// The source table's name or ARN, given once. Neither or both is refused in
/// the words DynamoDB uses for the two times, which is Dynoxide's choice.
fn source_of(arn: Option<&str>, name: Option<&str>) -> Result<String> {
    match (arn, name) {
        (Some(arn), None) => Ok(arn.to_string()),
        (None, Some(name)) => Ok(name.to_string()),
        (None, None) => Err(DynoxideError::ValidationException(
            "Invalid Request: Either one of SourceTableArn or SourceTableName must be specified, \
             but not both"
                .to_string(),
        )),
        (Some(_), Some(_)) => Err(DynoxideError::ValidationException(
            "Invalid Request: Both SourceTableArn and SourceTableName cannot be set for \
             point-in-time restore request. Please specify either SourceTableArn or \
             SourceTableName"
                .to_string(),
        )),
    }
}

/// The time to restore to: the latest restorable time, or a time given.
fn time_of(use_latest: Option<bool>, restore_date_time: Option<f64>) -> Result<Option<f64>> {
    match (use_latest == Some(true), restore_date_time) {
        (true, None) => Ok(None),
        (false, Some(time)) => Ok(Some(time)),
        (false, None) => Err(DynoxideError::ValidationException(
            "Invalid Request: Either one of RestoreDateTime or UseLatestRestorableTime must be \
             specified, but not both"
                .to_string(),
        )),
        (true, Some(_)) => Err(DynoxideError::ValidationException(
            "Invalid Request: Both RestoreDateTime and UseLatestRestorableTime cannot be set for \
             point-in-time restore request. Please specify either RestoreDateTime time or \
             UseLatestRestorableTime"
                .to_string(),
        )),
    }
}

impl<'de> Deserialize<'de> for RestoreTableToPointInTimeRequest {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let raw = RestoreRaw::deserialize(d)?;
        let Some(target_table_name) = raw.target_table_name else {
            return Err(serde::de::Error::custom(required("TargetTableName")));
        };
        if let Some(msg) = target_table_name_faults(&target_table_name) {
            return Err(serde::de::Error::custom(format!("VALIDATION:{msg}")));
        }
        if let Some(name) = &raw.source_table_name
            && let Some(msg) = table_name_faults(name, "sourceTableName")
        {
            return Err(serde::de::Error::custom(format!("VALIDATION:{msg}")));
        }
        Ok(Self {
            source_table_arn: raw.source_table_arn,
            source_table_name: raw.source_table_name,
            target_table_name,
            use_latest_restorable_time: raw.use_latest_restorable_time,
            restore_date_time: raw.restore_date_time,
            overrides: raw.overrides.read()?,
        })
    }
}

#[derive(Debug, Default, Serialize)]
pub struct RestoreTableToPointInTimeResponse {
    #[serde(rename = "TableDescription")]
    pub table_description: super::TableDescription,
}

fn outside_window(
    table_name: &str,
    requested_ms: i64,
    earliest_ms: i64,
    latest_ms: i64,
) -> DynoxideError {
    DynoxideError::InvalidRestoreTimeException(format!(
        "RestoreDateTime '{}' must be within EarliestRestorableDateTime '{}' and \
         LatestRestorableDateTime '{}' for table '{table_name}'",
        quoted(requested_ms),
        quoted(earliest_ms),
        quoted(latest_ms)
    ))
}

/// Create a table holding the source table's items as they were at a time
/// in its restorable window, in one write transaction: the table, the items
/// as they are now, each item changed since the time put back as it was,
/// then each index built from them.
pub async fn restore_to_point_in_time<S: StorageBackend>(
    storage: &S,
    request: RestoreTableToPointInTimeRequest,
) -> Result<RestoreTableToPointInTimeResponse> {
    let target = request.target_table_name.as_str();
    if let Some(msg) = target_table_name_faults(target) {
        return Err(DynoxideError::ValidationException(msg));
    }
    let requested = time_of(
        request.use_latest_restorable_time,
        request.restore_date_time,
    )?;
    let mut source_name = source_of(
        request.source_table_arn.as_deref(),
        request.source_table_name.as_deref(),
    )?;
    crate::table_arn::resolve(&mut source_name, crate::table_arn::Plane::Control)?;

    let (meta, restored) = with_write_transaction(storage, async {
        let source = find_table(storage, &source_name).await?;
        let Some(recovery) = load(storage, &source).await? else {
            return Err(DynoxideError::PointInTimeRecoveryUnavailableException(
                format!("Point in time recovery is not enabled for table '{source_name}'"),
            ));
        };
        let now_ms = clock::now_unix_millis(storage.clock());
        let earliest_ms = recovery.earliest_ms(now_ms);
        let latest_ms = recovery.latest_ms(now_ms);
        let at_ms = match requested {
            None => latest_ms,
            Some(time) => {
                let at_ms = clock::unix_millis(time);
                if at_ms < earliest_ms || at_ms > now_ms {
                    return Err(outside_window(&source_name, at_ms, earliest_ms, latest_ms));
                }
                at_ms
            }
        };
        let table =
            restore::restored_request(target, &SourceSchema::of(&source), &request.overrides)?;
        // With strict timing on, a table still being created, by a restore
        // or otherwise, is held as such. The request counts against the table
        // found, as any request about a table does, so resending it finds
        // the creation over in the end.
        if let Some(found) = storage.get_table_metadata(target).await?
            && pending_changes::request_about(target, Some(&found)).creating()
        {
            return Err(DynoxideError::TableInUseException(format!(
                "Table is in the process of being created: {target}"
            )));
        }
        if storage.table_exists(target).await? || pending_changes::table_is_deleting(target) {
            return Err(table_already_exists(target));
        }
        let restored = Restored {
            source_backup_arn: None,
            source_table_arn: Some(crate::streams::table_arn(&source.table_name)),
            restore_date_time: match requested {
                Some(time) => time,
                None => epoch_seconds(at_ms),
            },
        };
        let meta = write_restored_table(storage, &table, &source, at_ms, &restored).await?;
        Ok((meta, restored))
    })
    .await?;

    // Held once the restore has committed, so a refused restore leaves
    // nothing claiming to be restoring.
    if let Some(source_arn) = &restored.source_table_arn {
        pending_changes::arm_restore(&meta, source_arn);
    }
    Ok(RestoreTableToPointInTimeResponse {
        table_description: restore::in_progress_description(&meta, &restored),
    })
}

/// Create the table `table` describes and fill it with `source`'s items as
/// they were at `at_ms`, inside the restore's write transaction.
async fn write_restored_table<S: StorageBackend>(
    storage: &S,
    table: &super::create_table::CreateTableRequest,
    source: &TableMetadata,
    at_ms: i64,
    restored: &Restored,
) -> Result<TableMetadata> {
    let meta = restore::create_restored(storage, table).await?;
    let data = meta.data_table();

    // The source's items as they are now.
    let mut after = 0;
    loop {
        let page = storage
            .data_items_page(source.data_table(), after, RESTORE_PAGE)
            .await?;
        let Some(last) = page.last() else {
            break;
        };
        after = last.rowid;
        let rows: Vec<BaseItemRow> = page
            .into_iter()
            .map(|row| BaseItemRow {
                pk: row.pk,
                sk: row.sk,
                item_json: row.item_json,
                item_size: row.item_size.max(0) as usize,
                cached_at: None,
            })
            .collect();
        storage.put_base_items(data, &rows).await?;
    }

    // Each item changed after the time, put back as it was before its first
    // change after it: written again, or removed if it wasn't there. The
    // rows after the cut are read once, in sequence order, and a key's first
    // row is the one that counts.
    let table_id = super::table_id_of(source);
    let mut after = storage.journal_cut(&table_id, at_ms).await?;
    let mut put_back: HashSet<(String, String)> = HashSet::new();
    loop {
        let page = storage
            .journal_rows_page(&table_id, after, RESTORE_PAGE)
            .await?;
        let Some(last) = page.last() else {
            break;
        };
        after = last.seq;
        let mut rows = Vec::with_capacity(page.len());
        for change in page {
            if !put_back.insert((change.pk.clone(), change.sk.clone())) {
                continue;
            }
            match change.previous {
                Some(item_json) => rows.push(BaseItemRow {
                    pk: change.pk,
                    sk: change.sk,
                    item_json,
                    item_size: change.previous_size.max(0) as usize,
                    cached_at: None,
                }),
                None => {
                    storage.delete_item(data, &change.pk, &change.sk).await?;
                }
            }
        }
        storage.put_base_items(data, &rows).await?;
    }

    restore::settle_items(storage, &meta).await?;
    table_records::store(storage, Kind::RestoreSummary, &meta, restored).await?;
    Ok(meta)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_time_is_quoted_as_a_restore_refusal_quotes_it() {
        assert_eq!(quoted(946_684_800_000), "2000-01-01T00:00:00Z");
        assert_eq!(quoted(4_102_444_800_000), "2100-01-01T00:00:00Z");
        assert_eq!(quoted(1_700_000_000_500), "2023-11-14T22:13:20.500Z");
        assert_eq!(quoted(1_709_164_799_007), "2024-02-28T23:59:59.007Z");
        assert_eq!(quoted(1_709_251_200_000), "2024-03-01T00:00:00Z");
        assert_eq!(quoted(-1), "1969-12-31T23:59:59.999Z");
    }

    #[test]
    fn the_latest_restorable_time_is_five_minutes_behind_once_the_window_is_longer() {
        let on = Recovery {
            floor_ms: 1_700_000_000_000,
            period_days: 35,
        };
        assert_eq!(on.latest_ms(1_700_000_000_400), 1_700_000_000_000);
        assert_eq!(on.latest_ms(1_700_000_300_000), 1_700_000_000_000);
        assert_eq!(on.latest_ms(1_700_000_300_250), 1_700_000_000_250);
    }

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
