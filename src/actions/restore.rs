//! What a restored table keeps of its restore.
//!
//! A table a restore made says so in its description for the rest of its
//! life: `RestoreSummary` names the backup (or the source table) and the time
//! the items are from, and says whether the restore is still running. The
//! source and the time are stored as one of the table's records
//! ([`table_records`](super::table_records)), so they go with the table and a
//! new table of the name doesn't inherit them. Whether the restore is running
//! is not stored: it is running while the table is held as being created,
//! which only strict timing does (see
//! [`pending_changes::arm_restore`](super::pending_changes::arm_restore)).

use serde::{Deserialize, Serialize};

use super::RestoreSummary;
use super::pending_changes::PendingOn;
use super::table_records::{self, Kind};
use crate::errors::Result;
use crate::storage::TableMetadata;
use crate::storage_backend::StorageBackend;

/// A restore as stored.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct Restored {
    #[serde(
        rename = "SourceBackupArn",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub(crate) source_backup_arn: Option<String>,
    #[serde(
        rename = "SourceTableArn",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub(crate) source_table_arn: Option<String>,
    #[serde(rename = "RestoreDateTime")]
    pub(crate) restore_date_time: f64,
}

impl Restored {
    /// The summary a description gives, `in_progress` saying whether the
    /// restore is still running.
    pub(crate) fn summary(&self, in_progress: bool) -> RestoreSummary {
        RestoreSummary {
            source_backup_arn: self.source_backup_arn.clone(),
            source_table_arn: self.source_table_arn.clone(),
            restore_date_time: self.restore_date_time,
            restore_in_progress: in_progress,
        }
    }
}

/// The `RestoreSummary` of `meta`'s table, `None` for one no restore made.
/// `pending` is what is pending on the table as the answer reads it.
pub(crate) async fn summary<S: StorageBackend>(
    storage: &S,
    meta: &TableMetadata,
    pending: &PendingOn,
) -> Result<Option<RestoreSummary>> {
    let restored: Option<Restored> =
        table_records::load(storage, Kind::RestoreSummary, meta).await?;
    Ok(restored.map(|r| r.summary(pending.creating() && pending.restoring_from().is_some())))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Database;
    use pollster::block_on;
    use serde_json::json;

    fn create(db: &Database, name: &str) {
        db.create_table(
            serde_json::from_value(json!({
                "TableName": name,
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "BillingMode": "PAY_PER_REQUEST"
            }))
            .unwrap(),
        )
        .unwrap();
    }

    fn describe(db: &Database, name: &str) -> crate::actions::TableDescription {
        db.describe_table(serde_json::from_value(json!({"TableName": name})).unwrap())
            .unwrap()
            .table
    }

    const BACKUP: &str =
        "arn:aws:dynamodb:dynoxide:000000000000:table/source/backup/01700000000000-0a1b2c3d";

    fn restored() -> Restored {
        Restored {
            source_backup_arn: Some(BACKUP.to_string()),
            source_table_arn: None,
            restore_date_time: 1_700_000_000.5,
        }
    }

    /// Store a restore for `name`, as a restore does in its transaction.
    fn mark_restored(db: &Database, name: &str) {
        db.with_storage(|s| {
            let meta = block_on(StorageBackend::get_table_metadata(s, name))?.unwrap();
            block_on(table_records::store(
                s,
                Kind::RestoreSummary,
                &meta,
                &restored(),
            ))?;
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn a_restored_table_is_described_with_its_summary_for_its_life() {
        let db = Database::memory().unwrap();
        create(&db, "restored");
        assert_eq!(describe(&db, "restored").restore_summary, None);
        mark_restored(&db, "restored");
        let summary = describe(&db, "restored").restore_summary.unwrap();
        assert_eq!(summary, restored().summary(false));
        let json = serde_json::to_value(describe(&db, "restored")).unwrap();
        assert_eq!(
            json["RestoreSummary"],
            json!({
                "SourceBackupArn": BACKUP,
                "RestoreDateTime": 1_700_000_000.5,
                "RestoreInProgress": false
            })
        );
    }

    #[test]
    fn the_summary_goes_with_the_table() {
        let db = Database::memory().unwrap();
        create(&db, "restored");
        mark_restored(&db, "restored");
        db.delete_table(serde_json::from_value(json!({"TableName": "restored"})).unwrap())
            .unwrap();
        create(&db, "restored");
        assert_eq!(describe(&db, "restored").restore_summary, None);
    }
}
