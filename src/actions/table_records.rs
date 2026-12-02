//! What Dynoxide keeps about a table beyond its schema.
//!
//! Some of a table's state belongs to no column of its metadata row: when its
//! settings last changed, its contributor insights status, its resource
//! policy and its streams' policies, the backup or table it was restored
//! from, and its point-in-time recovery setting. Each is one JSON
//! record per table and [`Kind`], stored in `_config` through
//! [`StorageBackend::get_record`] and its siblings, so a database written
//! before a kind existed reads as having no record of it and needs nothing
//! added.
//!
//! Every record names the table it was written for by `TableId`. A record
//! naming another id belongs to an earlier table of the same name and reads
//! as none, so a table created under a deleted one's name never inherits its
//! state, whether or not the old record was removed. DeleteTable removes all
//! of a table's records inside its own write transaction.
//!
//! A caller whose write depends on a record reads it inside the write
//! transaction that makes the write, so a second engine on the same file
//! can't change it in between.

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::errors::{DynoxideError, Result};
use crate::storage::TableMetadata;
use crate::storage_backend::{StorageBackend, sql_builders};

/// A kind of per-table record. The word each is stored under is fixed: a
/// file written by one release is read by the next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    /// When the table's settings last changed (`setting_changes`).
    SettingChanges,
    /// The table's and its indexes' contributor insights status.
    ContributorInsights,
    /// The table's resource-based policy and its revision.
    ResourcePolicy,
    /// What the table was restored from, and when.
    RestoreSummary,
    /// The resource-based policy of each of the table's streams, by label.
    StreamPolicies,
    /// Whether point-in-time recovery is on, its period and the start of its
    /// window.
    ContinuousBackups,
}

impl Kind {
    /// Every kind, for removing a table's records together.
    pub(crate) const ALL: [Kind; 6] = [
        Kind::SettingChanges,
        Kind::ContributorInsights,
        Kind::ResourcePolicy,
        Kind::RestoreSummary,
        Kind::StreamPolicies,
        Kind::ContinuousBackups,
    ];

    /// The word the kind's keys start with.
    pub(crate) fn word(self) -> &'static str {
        match self {
            Kind::SettingChanges => "setting_changes",
            Kind::ContributorInsights => "contributor_insights",
            Kind::ResourcePolicy => "resource_policy",
            Kind::RestoreSummary => "restore_summary",
            Kind::StreamPolicies => "stream_policies",
            Kind::ContinuousBackups => "continuous_backups",
        }
    }

    /// The `_config` key of `table_name`'s record of this kind.
    pub(crate) fn key(self, table_name: &str) -> String {
        sql_builders::record_key(self.word(), table_name)
    }
}

/// A record as stored: the table's id beside the record's own fields.
#[derive(Serialize, Deserialize)]
struct Stamped<T> {
    #[serde(rename = "TableId")]
    table_id: String,
    #[serde(flatten)]
    record: T,
}

/// `meta`'s table's record of `kind`, or `None` when it has none. A record
/// written for another table of the same name, and one that won't parse,
/// read as none.
pub(crate) async fn load<T: DeserializeOwned, S: StorageBackend>(
    storage: &S,
    kind: Kind,
    meta: &TableMetadata,
) -> Result<Option<T>> {
    let table_id = super::table_id_of(meta);
    Ok(storage
        .get_record(&kind.key(&meta.table_name))
        .await?
        .and_then(|json| serde_json::from_str::<Stamped<T>>(&json).ok())
        .filter(|stamped| stamped.table_id == table_id)
        .map(|stamped| stamped.record))
}

/// Store `record` as `meta`'s table's record of `kind`, replacing any.
pub(crate) async fn store<T: Serialize, S: StorageBackend>(
    storage: &S,
    kind: Kind,
    meta: &TableMetadata,
    record: &T,
) -> Result<()> {
    let stamped = Stamped {
        table_id: super::table_id_of(meta),
        record,
    };
    let json = serde_json::to_string(&stamped)
        .map_err(|e| DynoxideError::InternalServerError(e.to_string()))?;
    storage
        .set_record(&kind.key(&meta.table_name), Some(&json))
        .await?;
    Ok(())
}

/// Remove every record kept under `table_name`, in one statement.
pub(crate) async fn forget_table<S: StorageBackend>(storage: &S, table_name: &str) -> Result<()> {
    let keys: Vec<String> = Kind::ALL.iter().map(|kind| kind.key(table_name)).collect();
    storage.delete_records(&keys).await?;
    Ok(())
}

/// One stored record of a kind, with the table name its key gives and the
/// table id it names. Whether it belongs to the table of that name now is for
/// the caller to check against the table's id.
pub(crate) struct Listed<T> {
    pub(crate) table_name: String,
    pub(crate) table_id: String,
    pub(crate) record: T,
}

/// Every stored record of `kind`, in table name order (by byte). A record
/// that won't parse is passed over.
pub(crate) async fn list<T: DeserializeOwned, S: StorageBackend>(
    storage: &S,
    kind: Kind,
) -> Result<Vec<Listed<T>>> {
    let prefix_len = kind.word().len() + 1;
    Ok(storage
        .list_records(kind.word())
        .await?
        .into_iter()
        .filter_map(|(key, json)| {
            let stamped = serde_json::from_str::<Stamped<T>>(&json).ok()?;
            Some(Listed {
                table_name: key.get(prefix_len..)?.to_string(),
                table_id: stamped.table_id,
                record: stamped.record,
            })
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Database;
    use crate::storage::Storage;
    use pollster::block_on;

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Note {
        #[serde(rename = "Text")]
        text: String,
    }

    fn create(db: &Database, name: &str) {
        db.create_table(
            serde_json::from_value(serde_json::json!({
                "TableName": name,
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "BillingMode": "PAY_PER_REQUEST"
            }))
            .unwrap(),
        )
        .unwrap();
    }

    fn delete(db: &Database, name: &str) {
        db.delete_table(serde_json::from_value(serde_json::json!({"TableName": name})).unwrap())
            .unwrap();
    }

    fn meta(storage: &Storage, name: &str) -> TableMetadata {
        block_on(StorageBackend::get_table_metadata(storage, name))
            .unwrap()
            .unwrap()
    }

    fn note(text: &str) -> Note {
        Note {
            text: text.to_string(),
        }
    }

    #[test]
    fn a_record_round_trips_and_names_its_table() {
        let db = Database::memory().unwrap();
        create(&db, "Tbl");
        db.with_storage(|s| {
            let m = meta(s, "Tbl");
            assert_eq!(
                block_on(load::<Note, _>(s, Kind::ContributorInsights, &m))?,
                None
            );
            block_on(store(s, Kind::ContributorInsights, &m, &note("on")))?;
            assert_eq!(
                block_on(load::<Note, _>(s, Kind::ContributorInsights, &m))?,
                Some(note("on"))
            );
            let raw = s.get_record("contributor_insights:Tbl")?.unwrap();
            let raw: serde_json::Value = serde_json::from_str(&raw).unwrap();
            assert_eq!(raw["TableId"], super::super::table_id_of(&m).as_str());
            assert_eq!(raw["Text"], "on");
            // Another kind is a separate record.
            assert_eq!(
                block_on(load::<Note, _>(s, Kind::ResourcePolicy, &m))?,
                None
            );
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn a_table_s_records_go_when_it_is_deleted() {
        let db = Database::memory().unwrap();
        create(&db, "Tbl");
        create(&db, "Ubl");
        db.with_storage(|s| {
            for name in ["Tbl", "Ubl"] {
                let m = meta(s, name);
                for kind in Kind::ALL {
                    block_on(store(s, kind, &m, &note(name)))?;
                }
            }
            Ok(())
        })
        .unwrap();
        delete(&db, "Tbl");
        db.with_storage(|s| {
            for kind in Kind::ALL {
                assert_eq!(s.get_record(&kind.key("Tbl"))?, None, "{kind:?}");
                assert!(s.get_record(&kind.key("Ubl"))?.is_some(), "{kind:?}");
            }
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn a_new_table_of_the_same_name_inherits_nothing() {
        let db = Database::memory().unwrap();
        create(&db, "Tbl");
        let old = db
            .with_storage(|s| {
                let m = meta(s, "Tbl");
                block_on(store(s, Kind::ResourcePolicy, &m, &note("old")))?;
                Ok(s.get_record(&Kind::ResourcePolicy.key("Tbl"))?.unwrap())
            })
            .unwrap();
        delete(&db, "Tbl");
        create(&db, "Tbl");
        db.with_storage(|s| {
            // Put the old table's record back, as a file copied from before
            // the delete, or another engine that never removed it, would
            // have it.
            s.set_record(&Kind::ResourcePolicy.key("Tbl"), Some(&old))?;
            let m = meta(s, "Tbl");
            assert_eq!(
                block_on(load::<Note, _>(s, Kind::ResourcePolicy, &m))?,
                None
            );
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn a_file_with_no_records_reads_as_having_none() {
        // A database from an earlier release has a `_config` holding only
        // its schema version, which is what a new table has here.
        let db = Database::memory().unwrap();
        create(&db, "Tbl");
        db.with_storage(|s| {
            let m = meta(s, "Tbl");
            for kind in Kind::ALL {
                assert_eq!(block_on(load::<Note, _>(s, kind, &m))?, None);
                assert!(block_on(list::<Note, _>(s, kind))?.is_empty());
            }
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn a_listing_holds_one_kind_in_name_order() {
        let db = Database::memory().unwrap();
        for name in ["bbb", "aa_", "aa-", "ccc"] {
            create(&db, name);
        }
        db.with_storage(|s| {
            for name in ["bbb", "aa_", "aa-"] {
                let m = meta(s, name);
                block_on(store(s, Kind::ContributorInsights, &m, &note(name)))?;
            }
            let c = meta(s, "ccc");
            block_on(store(s, Kind::ResourcePolicy, &c, &note("ccc")))?;
            // A row that isn't a record of this shape is passed over.
            s.set_record(&Kind::ContributorInsights.key("zzz"), Some("not json"))?;
            let listed = block_on(list::<Note, _>(s, Kind::ContributorInsights))?;
            let names: Vec<&str> = listed.iter().map(|l| l.table_name.as_str()).collect();
            assert_eq!(names, ["aa-", "aa_", "bbb"]);
            for l in &listed {
                assert_eq!(l.record.text, l.table_name);
                assert_eq!(
                    l.table_id,
                    super::super::table_id_of(&meta(s, &l.table_name))
                );
            }
            Ok(())
        })
        .unwrap();
    }
}
