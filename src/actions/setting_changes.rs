//! When a table's settings were last changed.
//!
//! DynamoDB limits how often some settings can change and reports when some
//! of them last did: a table's class can change twice in 30 days, time to
//! live once an hour, and the table description carries the time of the last
//! class change and of the last switch to on-demand billing. All of that has
//! to outlive the process, so it is stored with the database rather than held
//! in memory the way [`pending_changes`](super::pending_changes) is.
//!
//! The record is one JSON object per table, read and written through
//! [`StorageBackend::get_table_setting_changes`] and its setter. It names the
//! table it belongs to by `TableId`, so a table created under the name of a
//! deleted one never inherits the old table's history, whether or not the old
//! record was removed.
//!
//! Times are the backend clock's, in seconds since the Unix epoch, which is
//! what lets a test move them.

use serde::{Deserialize, Serialize};

use crate::errors::Result;
use crate::storage::TableMetadata;
use crate::storage_backend::StorageBackend;

/// How many times a table's class can change inside the window.
pub(crate) const TABLE_CLASS_CHANGES_ALLOWED: usize = 2;

/// The length of that window, in days.
pub(crate) const TABLE_CLASS_WINDOW_DAYS: u32 = 30;

/// How long one time to live change holds off the next call. This is from
/// DynamoDB's API reference for UpdateTimeToLive and not from a capture: "It
/// can take up to one hour for the change to fully process. Any additional
/// UpdateTimeToLive calls for the same table during this one hour duration
/// result in a ValidationException." "Up to one hour" makes the hour an upper
/// bound: DynamoDB may take a change sooner than Dynoxide does.
pub(crate) const TIME_TO_LIVE_INTERVAL_SECS: f64 = 60.0 * 60.0;

const SECS_PER_DAY: f64 = 24.0 * 60.0 * 60.0;

/// One table's record. A field that has never been set is left out of the
/// stored JSON, and one a newer build adds reads as unset here.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct SettingChanges {
    /// The `TableId` of the table the record is for.
    #[serde(rename = "TableId")]
    table_id: String,

    /// When the table's class was changed: the latest changes by time, as
    /// many as the limit counts. Written oldest first, and read in any order.
    #[serde(
        rename = "TableClassChanges",
        default,
        skip_serializing_if = "Vec::is_empty"
    )]
    table_class_changes: Vec<f64>,

    /// Whether UpdateTable has ever moved the table from one billing mode to
    /// the other.
    #[serde(
        rename = "BillingModeSwitched",
        default,
        skip_serializing_if = "std::ops::Not::not"
    )]
    billing_mode_switched: bool,

    /// When UpdateTable last switched the table to on-demand billing.
    #[serde(
        rename = "LastUpdateToPayPerRequestDateTime",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    last_update_to_pay_per_request: Option<f64>,

    /// When time to live was last enabled or disabled.
    #[serde(
        rename = "TimeToLiveChange",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    time_to_live_change: Option<f64>,
}

impl SettingChanges {
    /// The record stored for `meta`'s table, or an empty one when it has none.
    /// A record that names another table's id, or that will not parse, reads
    /// as none: the first belongs to an earlier table of the same name.
    pub(crate) async fn load<S: StorageBackend>(storage: &S, meta: &TableMetadata) -> Result<Self> {
        let table_id = super::table_id_of(meta);
        let stored = storage
            .get_table_setting_changes(&meta.table_name)
            .await?
            .and_then(|json| serde_json::from_str::<Self>(&json).ok())
            .filter(|changes| changes.table_id == table_id);
        Ok(stored.unwrap_or(Self {
            table_id,
            ..Self::default()
        }))
    }

    /// Store the record for `table_name`.
    pub(crate) async fn store<S: StorageBackend>(
        &self,
        storage: &S,
        table_name: &str,
    ) -> Result<()> {
        let json = serde_json::to_string(self)
            .map_err(|e| crate::errors::DynoxideError::InternalServerError(e.to_string()))?;
        storage
            .set_table_setting_changes(table_name, Some(&json))
            .await?;
        Ok(())
    }

    /// Remove whatever is stored for `table_name`.
    pub(crate) async fn forget<S: StorageBackend>(storage: &S, table_name: &str) -> Result<()> {
        storage.set_table_setting_changes(table_name, None).await?;
        Ok(())
    }

    /// Whether the table's class has already changed as often as the window
    /// allows, so that another change at `now` is refused.
    ///
    /// This is the one place the limit on class changes is decided. Recording
    /// a change and reporting when the last one was are separate, so the
    /// description keeps its time whether or not the limit is applied.
    pub(crate) fn table_class_limit_reached(&self, now: f64) -> bool {
        let window = f64::from(TABLE_CLASS_WINDOW_DAYS) * SECS_PER_DAY;
        let recent = (self.table_class_changes.iter())
            .filter(|&&changed| now - changed < window)
            .count();
        recent >= TABLE_CLASS_CHANGES_ALLOWED
    }

    /// Record a change of the table's class at `now`, and keep the latest
    /// changes by time, as many as the limit counts. The stored order is not
    /// relied on: a clock that stepped back, or a second process whose
    /// change was recorded out of turn, can leave it out of time order.
    pub(crate) fn record_table_class_change(&mut self, now: f64) {
        self.table_class_changes.push(now);
        self.table_class_changes.sort_by(f64::total_cmp);
        let excess = (self.table_class_changes.len()).saturating_sub(TABLE_CLASS_CHANGES_ALLOWED);
        self.table_class_changes.drain(..excess);
    }

    /// When the table's class last changed, if UpdateTable has changed it:
    /// the latest of the stored times, wherever it sits in the list.
    pub(crate) fn table_class_last_update(&self) -> Option<f64> {
        self.table_class_changes
            .iter()
            .copied()
            .max_by(f64::total_cmp)
    }

    /// Record that UpdateTable moved the table to `billing_mode` from the
    /// other mode at `now`.
    pub(crate) fn record_billing_mode_switch(&mut self, billing_mode: &str, now: f64) {
        self.billing_mode_switched = true;
        if billing_mode == "PAY_PER_REQUEST" {
            self.last_update_to_pay_per_request = Some(now);
        }
    }

    /// Whether UpdateTable has ever switched the table's billing mode.
    pub(crate) fn billing_mode_switched(&self) -> bool {
        self.billing_mode_switched
    }

    /// When UpdateTable last switched the table to on-demand billing.
    pub(crate) fn last_update_to_pay_per_request(&self) -> Option<f64> {
        self.last_update_to_pay_per_request
    }

    /// Whether a time to live change is recent enough that another call at
    /// `now` is refused.
    ///
    /// This is the one place the wait between time to live changes is
    /// decided.
    pub(crate) fn time_to_live_change_in_progress(&self, now: f64) -> bool {
        self.time_to_live_change
            .is_some_and(|changed| now - changed < TIME_TO_LIVE_INTERVAL_SECS)
    }

    /// Record a time to live change at `now`.
    pub(crate) fn record_time_to_live_change(&mut self, now: f64) {
        self.time_to_live_change = Some(now);
    }
}

/// The backend clock's time, to the millisecond DynamoDB reports times in.
pub(crate) fn now<S: StorageBackend>(storage: &S) -> f64 {
    (storage.clock().now_unix_secs_f64() * 1000.0).round() / 1000.0
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::actions::create_table;
    use crate::storage::Storage;
    use pollster::block_on;

    const DAY: f64 = SECS_PER_DAY;

    fn table(storage: &Storage, name: &str) -> TableMetadata {
        let request = serde_json::from_value(serde_json::json!({
            "TableName": name,
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "BillingMode": "PAY_PER_REQUEST"
        }))
        .unwrap();
        block_on(create_table::execute(storage, request)).unwrap();
        storage.get_table_metadata(name).unwrap().unwrap()
    }

    #[test]
    fn a_record_is_read_back_for_its_own_table_only() {
        let storage = Storage::memory().unwrap();
        let meta = table(&storage, "Mine");
        let load = || block_on(SettingChanges::load(&storage, &meta)).unwrap();

        let mut changes = load();
        assert_eq!(changes.table_class_last_update(), None);
        changes.record_table_class_change(5.0);
        block_on(changes.store(&storage, "Mine")).unwrap();
        assert_eq!(load(), changes);
        // Another table has none.
        let other = table(&storage, "Other");
        let others = block_on(SettingChanges::load(&storage, &other)).unwrap();
        assert_eq!(others.table_class_last_update(), None);

        // A record left by an earlier table of the name reads as none.
        let earlier = SettingChanges {
            table_id: "an-earlier-table".to_string(),
            ..changes.clone()
        };
        block_on(earlier.store(&storage, "Mine")).unwrap();
        assert_eq!(load().table_class_last_update(), None);

        // So does one that will not parse.
        storage
            .set_table_setting_changes("Mine", Some("not json"))
            .unwrap();
        assert_eq!(load().table_class_last_update(), None);

        block_on(SettingChanges::forget(&storage, "Mine")).unwrap();
        assert_eq!(storage.get_table_setting_changes("Mine").unwrap(), None);
    }

    #[test]
    fn a_third_class_change_inside_thirty_days_is_over_the_limit() {
        let mut changes = SettingChanges::default();
        assert!(!changes.table_class_limit_reached(0.0));
        changes.record_table_class_change(0.0);
        assert!(!changes.table_class_limit_reached(DAY));
        changes.record_table_class_change(DAY);
        assert!(changes.table_class_limit_reached(2.0 * DAY));
        // The first change leaves the window 30 days after it was made.
        assert!(changes.table_class_limit_reached(30.0 * DAY - 1.0));
        assert!(!changes.table_class_limit_reached(30.0 * DAY));
        changes.record_table_class_change(30.0 * DAY);
        assert!(changes.table_class_limit_reached(30.0 * DAY + 1.0));
        assert_eq!(changes.table_class_last_update(), Some(30.0 * DAY));
        assert_eq!(changes.table_class_changes, vec![DAY, 30.0 * DAY]);
    }

    #[test]
    fn the_latest_class_changes_are_kept_whatever_order_they_were_stored_in() {
        // A record with the later change first.
        let mut changes = SettingChanges {
            table_class_changes: vec![40.0 * DAY, 5.0 * DAY],
            ..SettingChanges::default()
        };
        assert_eq!(changes.table_class_last_update(), Some(40.0 * DAY));

        changes.record_table_class_change(41.0 * DAY);
        assert_eq!(changes.table_class_changes, vec![40.0 * DAY, 41.0 * DAY]);
        assert_eq!(changes.table_class_last_update(), Some(41.0 * DAY));
        assert!(changes.table_class_limit_reached(42.0 * DAY));

        // A change stamped earlier than both, as after a clock steps back,
        // is not one of the two latest.
        changes.record_table_class_change(39.0 * DAY);
        assert_eq!(changes.table_class_changes, vec![40.0 * DAY, 41.0 * DAY]);
    }

    #[test]
    fn a_time_to_live_change_holds_off_the_next_for_an_hour() {
        let mut changes = SettingChanges::default();
        assert!(!changes.time_to_live_change_in_progress(0.0));
        changes.record_time_to_live_change(100.0);
        assert!(changes.time_to_live_change_in_progress(100.0));
        assert!(changes.time_to_live_change_in_progress(3699.0));
        assert!(!changes.time_to_live_change_in_progress(3700.0));
    }

    #[test]
    fn an_unset_field_is_left_out_and_an_unknown_one_is_ignored() {
        let changes = SettingChanges {
            table_id: "id".to_string(),
            ..SettingChanges::default()
        };
        assert_eq!(
            serde_json::to_string(&changes).unwrap(),
            r#"{"TableId":"id"}"#
        );
        let read: SettingChanges =
            serde_json::from_str(r#"{"TableId":"id","FromALaterBuild":[1,2]}"#).unwrap();
        assert_eq!(read, changes);
    }
}
