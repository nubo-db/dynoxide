//! On-demand backups: CreateBackup, DescribeBackup, ListBackups,
//! DeleteBackup and RestoreTableFromBackup.
//!
//! A backup is a copy of a table's items at the moment CreateBackup ran,
//! with what a restore needs of the table's schema. Its catalogue entry is a
//! JSON record in `_config` under `backup:{id}`, and its items are copied
//! into an SQLite table of its own (see
//! [`crate::storage_backend::BackupTable`]). The id is the part
//! of the backup's ARN after `/backup/`: the creation time in milliseconds,
//! zero-padded to 14 digits, a hyphen and eight hex digits, so the catalogue
//! lists in creation order. Backups outlive their table: DeleteTable leaves
//! them.
//!
//! A restore is one write transaction. It creates the table from the backup's
//! schema through the same function CreateTable uses, writes the items through
//! the bulk write path, and builds each index from them with the functions
//! that build an index added to a table with items, so a restored table's
//! rows are stored as a write would store them. It holds the write lock for
//! as long as that takes.
//!
//! Pinned by tests run against DynamoDB: the status each answer reports, the
//! error each missing backup, table or name gets and its wording, and what a
//! restored table keeps of its source (the key schema, attribute definitions,
//! billing mode and items, and not the tags, stream, TTL setting or deletion
//! protection). With strict timing on, a restored table is `CREATING` until it
//! has been described twice, and while it is a second restore to its name
//! answers `TableInUseException` and DeleteBackup of its backup answers
//! `BackupInUseException`. With strict timing off the restore is finished
//! when it answers.
//!
//! Captured on DynamoDB in eu-west-2 and us-west-2 on 3 December 2026: a
//! second restore from a backup while a restore from it is running answers
//! `BackupInUseException` `Backup is being used to restore another table:
//! <backup arn>`, and so does one here while strict timing holds the first.
//! A global secondary index override may give an index another key schema,
//! and the index is built on it; another projection is refused (see
//! `restore::restored_request`).
//!
//! Not from a capture, and following DynamoDB's API reference instead:
//! - A restored table takes the source's provisioned throughput, on-demand
//!   throughput and secondary and vector indexes, and not its table class,
//!   encryption settings, resource policy or contributor insights.
//! - A backup ARN that isn't shaped as one, or names another table's backup
//!   id, is a backup that isn't found.
//! - ListBackups lists in creation order, takes `TimeRangeLowerBound` as
//!   inclusive and `TimeRangeUpperBound` as exclusive, reads `BackupType`
//!   `USER` when it is absent, and lists nothing for `SYSTEM` and
//!   `AWS_BACKUP`, which Dynoxide never makes.
//! - The restore overrides: `BillingModeOverride`,
//!   `ProvisionedThroughputOverride`, `OnDemandThroughputOverride` and the
//!   three index overrides are applied, and the table they make is checked as
//!   CreateTable checks one (see `restore::restored_request`). An index
//!   override keeps some of the source's indexes: a local secondary index
//!   takes its key schema from the override as a global one does, which is
//!   inference, and a vector index given another attribute, search schema,
//!   dimension count, distance function or projection is refused. A
//!   `WarmThroughput` in a `GlobalSecondaryIndexOverride` is refused.
//!   `SSESpecificationOverride` is accepted and ignored, as Dynoxide keeps no
//!   encryption settings. The wording of each refusal particular to a
//!   restore, other than an index given another projection, is Dynoxide's.
//! - A table whose row stores no throughput and no index with units, which
//!   only a release from before CreateTable required a billing mode or a
//!   throughput can have made, is restored on demand.

use serde::{Deserialize, Serialize};

use super::helpers::with_write_transaction;
use super::pending_changes;
use super::restore::{self, Restored, SourceSchema};
use crate::errors::{DynoxideError, Result};
use crate::storage::TableMetadata;
use crate::storage_backend::{BackupTable, BaseItemRow, StorageBackend, sql_builders};
use crate::types::{
    GlobalSecondaryIndex, KeySchemaElement, LocalSecondaryIndex, OnDemandThroughput,
    ProvisionedThroughput, SseSpecification, VectorIndex,
};

/// The word a backup's `_config` key starts with.
const KIND: &str = "backup";
const USER: &str = "USER";
const BACKUP_TYPES: [&str; 4] = ["USER", "SYSTEM", "AWS_BACKUP", "ALL"];
const MAX_LIMIT: i64 = 100;
/// How many items a restore reads from a backup at a time.
const RESTORE_PAGE: usize = 1000;

// ---------------------------------------------------------------------------
// The catalogue
// ---------------------------------------------------------------------------

/// A backup as its catalogue entry stores it.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Backup {
    #[serde(rename = "BackupArn")]
    arn: String,
    #[serde(rename = "BackupName")]
    name: String,
    #[serde(rename = "BackupCreationDateTime")]
    created: f64,
    #[serde(rename = "BackupSizeBytes")]
    size_bytes: i64,
    #[serde(rename = "ItemCount")]
    item_count: i64,
    #[serde(rename = "Source")]
    source: Source,
}

/// What a backup keeps of its table: everything a restore or a description
/// of the backup reads, with each schema member as the table's row stored it.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Source {
    #[serde(rename = "TableName")]
    table_name: String,
    #[serde(rename = "TableId")]
    table_id: String,
    #[serde(rename = "TableArn")]
    table_arn: String,
    #[serde(rename = "TableCreationDateTime")]
    created: f64,
    #[serde(rename = "KeySchema")]
    key_schema: String,
    #[serde(rename = "AttributeDefinitions")]
    attribute_definitions: String,
    #[serde(rename = "GlobalSecondaryIndexes", default)]
    gsi_definitions: Option<String>,
    #[serde(rename = "LocalSecondaryIndexes", default)]
    lsi_definitions: Option<String>,
    #[serde(rename = "VectorIndexes", default)]
    vector_index_definitions: Option<String>,
    #[serde(rename = "BillingMode", default)]
    billing_mode: Option<String>,
    #[serde(rename = "ProvisionedThroughput", default)]
    provisioned_throughput: Option<String>,
    #[serde(rename = "OnDemandThroughput", default)]
    on_demand_throughput: Option<String>,
    #[serde(rename = "StreamViewType", default)]
    stream_view_type: Option<String>,
    #[serde(rename = "TimeToLiveAttribute", default)]
    ttl_attribute: Option<String>,
}

impl Source {
    fn of(meta: &TableMetadata) -> Self {
        Source {
            table_name: meta.table_name.clone(),
            table_id: super::table_id_of(meta),
            table_arn: crate::streams::table_arn(&meta.table_name),
            created: meta.created_at as f64,
            key_schema: meta.key_schema.clone(),
            attribute_definitions: meta.attribute_definitions.clone(),
            gsi_definitions: meta.gsi_definitions.clone(),
            lsi_definitions: meta.lsi_definitions.clone(),
            vector_index_definitions: meta.vector_index_definitions.clone(),
            billing_mode: meta.billing_mode.clone(),
            provisioned_throughput: meta.provisioned_throughput.clone(),
            on_demand_throughput: meta.on_demand_throughput.clone(),
            stream_view_type: meta
                .stream_enabled
                .then(|| meta.stream_view_type.clone())
                .flatten(),
            ttl_attribute: meta
                .ttl_enabled
                .then(|| meta.ttl_attribute.clone())
                .flatten(),
        }
    }

    fn billing_mode(&self) -> &str {
        self.billing_mode.as_deref().unwrap_or("PROVISIONED")
    }

    /// The schema a restore of the backup starts from.
    fn schema(&self) -> SourceSchema<'_> {
        SourceSchema {
            key_schema: &self.key_schema,
            attribute_definitions: &self.attribute_definitions,
            gsi_definitions: self.gsi_definitions.as_deref(),
            lsi_definitions: self.lsi_definitions.as_deref(),
            vector_index_definitions: self.vector_index_definitions.as_deref(),
            billing_mode: self.billing_mode.as_deref(),
            provisioned_throughput: self.provisioned_throughput.as_deref(),
            on_demand_throughput: self.on_demand_throughput.as_deref(),
        }
    }
}

/// The id a backup ARN names: what follows the last `/backup/`, when it is
/// 14 digits, a hyphen and eight hex digits.
fn backup_id(arn: &str) -> Option<&str> {
    let (_, id) = arn.rsplit_once("/backup/")?;
    super::is_operation_id(id).then_some(id)
}

fn backup_not_found(arn: &str) -> DynoxideError {
    DynoxideError::BackupNotFoundException(format!("Backup not found: {arn}"))
}

/// The backup `arn` names, or `None` when there is none. The whole ARN has
/// to match the one the backup was given.
async fn find<S: StorageBackend>(storage: &S, arn: &str) -> Result<Option<Backup>> {
    let Some(id) = backup_id(arn) else {
        return Ok(None);
    };
    let Some(json) = storage
        .get_record(&sql_builders::record_key(KIND, id))
        .await?
    else {
        return Ok(None);
    };
    let backup: Backup = serde_json::from_str(&json)
        .map_err(|e| DynoxideError::InternalServerError(format!("backup {id}: {e}")))?;
    Ok((backup.arn == arn).then_some(backup))
}

/// Every backup, in creation order.
async fn all<S: StorageBackend>(storage: &S) -> Result<Vec<Backup>> {
    storage
        .list_records(KIND)
        .await?
        .into_iter()
        .map(|(key, json)| {
            serde_json::from_str(&json)
                .map_err(|e| DynoxideError::InternalServerError(format!("{key}: {e}")))
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Answers
// ---------------------------------------------------------------------------

/// A backup's own details.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BackupDetails {
    #[serde(rename = "BackupArn")]
    pub backup_arn: String,
    #[serde(rename = "BackupName")]
    pub backup_name: String,
    #[serde(rename = "BackupSizeBytes", skip_serializing_if = "Option::is_none")]
    pub backup_size_bytes: Option<i64>,
    /// `CREATING` in CreateBackup's answer, `AVAILABLE` after it and
    /// `DELETED` in DeleteBackup's.
    #[serde(rename = "BackupStatus")]
    pub backup_status: String,
    /// Always `USER`.
    #[serde(rename = "BackupType")]
    pub backup_type: String,
    /// In seconds since the Unix epoch.
    #[serde(rename = "BackupCreationDateTime")]
    pub backup_creation_date_time: f64,
}

/// A backed-up table's throughput, as a backup describes it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SourceThroughput {
    #[serde(rename = "ReadCapacityUnits")]
    pub read_capacity_units: i64,
    #[serde(rename = "WriteCapacityUnits")]
    pub write_capacity_units: i64,
}

/// The table a backup was made from, as it was then.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SourceTableDetails {
    #[serde(rename = "TableName")]
    pub table_name: String,
    #[serde(rename = "TableId")]
    pub table_id: String,
    #[serde(rename = "TableArn")]
    pub table_arn: String,
    #[serde(rename = "TableSizeBytes")]
    pub table_size_bytes: i64,
    #[serde(rename = "KeySchema")]
    pub key_schema: Vec<KeySchemaElement>,
    #[serde(rename = "TableCreationDateTime")]
    pub table_creation_date_time: f64,
    /// Zero for an on-demand table.
    #[serde(rename = "ProvisionedThroughput")]
    pub provisioned_throughput: SourceThroughput,
    #[serde(rename = "OnDemandThroughput", skip_serializing_if = "Option::is_none")]
    pub on_demand_throughput: Option<crate::types::OnDemandThroughput>,
    #[serde(rename = "ItemCount")]
    pub item_count: i64,
    #[serde(rename = "BillingMode")]
    pub billing_mode: String,
}

/// The stream a backed-up table had.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SourceStream {
    #[serde(rename = "StreamEnabled")]
    pub stream_enabled: bool,
    #[serde(rename = "StreamViewType")]
    pub stream_view_type: String,
}

/// The TTL setting a backed-up table had.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SourceTimeToLive {
    #[serde(rename = "TimeToLiveStatus")]
    pub time_to_live_status: String,
    #[serde(rename = "AttributeName")]
    pub attribute_name: String,
}

/// The indexes, stream and TTL setting a backed-up table had. A restore
/// recreates the indexes and not the stream or the TTL setting.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SourceTableFeatureDetails {
    /// Each with its `IndexName`, `KeySchema` and `Projection`.
    #[serde(
        rename = "LocalSecondaryIndexes",
        skip_serializing_if = "Option::is_none"
    )]
    pub local_secondary_indexes: Option<Vec<serde_json::Value>>,
    /// Each with its `IndexName`, `KeySchema`, `Projection` and, for a
    /// provisioned table, `ProvisionedThroughput`.
    #[serde(
        rename = "GlobalSecondaryIndexes",
        skip_serializing_if = "Option::is_none"
    )]
    pub global_secondary_indexes: Option<Vec<serde_json::Value>>,
    #[serde(rename = "StreamDescription", skip_serializing_if = "Option::is_none")]
    pub stream_description: Option<SourceStream>,
    #[serde(
        rename = "TimeToLiveDescription",
        skip_serializing_if = "Option::is_none"
    )]
    pub time_to_live_description: Option<SourceTimeToLive>,
}

/// A backup, its table and the table's features.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BackupDescription {
    #[serde(rename = "BackupDetails")]
    pub backup_details: BackupDetails,
    #[serde(rename = "SourceTableDetails")]
    pub source_table_details: SourceTableDetails,
    #[serde(rename = "SourceTableFeatureDetails")]
    pub source_table_feature_details: SourceTableFeatureDetails,
}

/// One backup in a ListBackups page.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BackupSummary {
    #[serde(rename = "TableName")]
    pub table_name: String,
    #[serde(rename = "TableId")]
    pub table_id: String,
    #[serde(rename = "TableArn")]
    pub table_arn: String,
    #[serde(rename = "BackupArn")]
    pub backup_arn: String,
    #[serde(rename = "BackupName")]
    pub backup_name: String,
    #[serde(rename = "BackupCreationDateTime")]
    pub backup_creation_date_time: f64,
    #[serde(rename = "BackupStatus")]
    pub backup_status: String,
    #[serde(rename = "BackupType")]
    pub backup_type: String,
    #[serde(rename = "BackupSizeBytes")]
    pub backup_size_bytes: i64,
}

impl Backup {
    fn details(&self, status: &str) -> BackupDetails {
        BackupDetails {
            backup_arn: self.arn.clone(),
            backup_name: self.name.clone(),
            backup_size_bytes: Some(self.size_bytes),
            backup_status: status.to_string(),
            backup_type: USER.to_string(),
            backup_creation_date_time: self.created,
        }
    }

    fn description(&self, status: &str) -> BackupDescription {
        let source = &self.source;
        let throughput: crate::types::ProvisionedThroughput = source
            .provisioned_throughput
            .as_deref()
            .and_then(|json| serde_json::from_str(json).ok())
            .unwrap_or_default();
        let provisioned = source.billing_mode() == "PROVISIONED";
        let units = |u: Option<i64>| if provisioned { u.unwrap_or(0) } else { 0 };
        BackupDescription {
            backup_details: self.details(status),
            source_table_details: SourceTableDetails {
                table_name: source.table_name.clone(),
                table_id: source.table_id.clone(),
                table_arn: source.table_arn.clone(),
                table_size_bytes: self.size_bytes,
                key_schema: serde_json::from_str(&source.key_schema).unwrap_or_default(),
                table_creation_date_time: source.created,
                provisioned_throughput: SourceThroughput {
                    read_capacity_units: units(throughput.read_capacity_units),
                    write_capacity_units: units(throughput.write_capacity_units),
                },
                on_demand_throughput: source
                    .on_demand_throughput
                    .as_deref()
                    .and_then(|json| serde_json::from_str(json).ok()),
                item_count: self.item_count,
                billing_mode: source.billing_mode().to_string(),
            },
            source_table_feature_details: SourceTableFeatureDetails {
                local_secondary_indexes: index_infos(
                    source.lsi_definitions.as_deref(),
                    &["IndexName", "KeySchema", "Projection"],
                ),
                global_secondary_indexes: index_infos(
                    source.gsi_definitions.as_deref(),
                    if provisioned {
                        &[
                            "IndexName",
                            "KeySchema",
                            "Projection",
                            "ProvisionedThroughput",
                        ]
                    } else {
                        &["IndexName", "KeySchema", "Projection"]
                    },
                ),
                stream_description: source.stream_view_type.as_ref().map(|view| SourceStream {
                    stream_enabled: true,
                    stream_view_type: view.clone(),
                }),
                time_to_live_description: source.ttl_attribute.as_ref().map(|attribute| {
                    SourceTimeToLive {
                        time_to_live_status: "ENABLED".to_string(),
                        attribute_name: attribute.clone(),
                    }
                }),
            },
        }
    }

    fn summary(&self) -> BackupSummary {
        BackupSummary {
            table_name: self.source.table_name.clone(),
            table_id: self.source.table_id.clone(),
            table_arn: self.source.table_arn.clone(),
            backup_arn: self.arn.clone(),
            backup_name: self.name.clone(),
            backup_creation_date_time: self.created,
            backup_status: "AVAILABLE".to_string(),
            backup_type: USER.to_string(),
            backup_size_bytes: self.size_bytes,
        }
    }
}

/// The stored index definitions, each cut down to `members`. `None` for a
/// table with none.
fn index_infos(definitions: Option<&str>, members: &[&str]) -> Option<Vec<serde_json::Value>> {
    let indexes: Vec<serde_json::Map<String, serde_json::Value>> =
        serde_json::from_str(definitions?).ok()?;
    let infos: Vec<serde_json::Value> = indexes
        .into_iter()
        .map(|mut index| {
            index.retain(|key, value| members.contains(&key.as_str()) && !value.is_null());
            serde_json::Value::Object(index)
        })
        .collect();
    (!infos.is_empty()).then_some(infos)
}

// ---------------------------------------------------------------------------
// Request checks
// ---------------------------------------------------------------------------

pub(crate) fn required(member: &str) -> String {
    format!("VALIDATION:The parameter '{member}' is required but was not present in the request")
}

fn de_fault<E: serde::de::Error>(faults: &[String]) -> Option<E> {
    crate::validation::format_validation_errors(faults)
        .map(|msg| E::custom(format!("VALIDATION:{msg}")))
}

pub(crate) fn faults_to_error(faults: &[String]) -> Result<()> {
    match crate::validation::format_validation_errors(faults) {
        Some(msg) => Err(DynoxideError::ValidationException(msg)),
        None => Ok(()),
    }
}

/// The faults in a backup name: 3 to 255 characters from `[a-zA-Z0-9_.-]`.
fn backup_name_faults(name: &str) -> Vec<String> {
    let mut faults = Vec::new();
    if !name
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
    {
        faults.push(format!(
            "Value '{name}' at 'backupName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"
        ));
    }
    let length = name.chars().count();
    if length < 3 {
        faults.push(format!(
            "Value '{name}' at 'backupName' failed to satisfy constraint: Member must have length greater than or equal to 3"
        ));
    } else if length > 255 {
        faults.push(format!(
            "Value '{name}' at 'backupName' failed to satisfy constraint: Member must have length less than or equal to 255"
        ));
    }
    faults
}

/// The faults in a backup ARN: 37 to 1,024 characters.
fn backup_arn_faults(arn: &str, path: &str) -> Vec<String> {
    let length = arn.chars().count();
    if length < 37 {
        vec![format!(
            "Value '{arn}' at '{path}' failed to satisfy constraint: Member must have length greater than or equal to 37"
        )]
    } else if length > 1024 {
        vec![format!(
            "Value '{arn}' at '{path}' failed to satisfy constraint: Member must have length less than or equal to 1024"
        )]
    } else {
        Vec::new()
    }
}

/// The faults in a table name a request names in `path`, as the control plane
/// checks one.
pub(crate) fn table_name_faults(name: &str, path: &str) -> Option<String> {
    crate::validation::control_table_name_rejection(name)
        .map(|msg| msg.replace("'tableName'", &format!("'{path}'")))
}

/// The faults in a restore's `TargetTableName`. It names a table to create,
/// so a table's ARN is held to the name's length and pattern, as CreateTable
/// holds its `TableName`, rather than read as an ARN.
pub(crate) fn target_table_name_faults(name: &str) -> Option<String> {
    if name.is_empty() {
        return table_name_faults(name, "targetTableName");
    }
    crate::validation::format_validation_errors(&crate::validation::control_table_name_errors(name))
        .map(|msg| msg.replace("'tableName'", "'targetTableName'"))
}

pub(crate) fn resolve_table_name(table_name: &mut String) -> Result<()> {
    crate::table_arn::resolve(table_name, crate::table_arn::Plane::Control)?;
    crate::validation::validate_control_table_name(table_name)
}

// ---------------------------------------------------------------------------
// CreateBackup
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct CreateRaw {
    #[serde(rename = "TableName", default)]
    table_name: Option<String>,
    #[serde(rename = "BackupName", default)]
    backup_name: Option<String>,
}

#[derive(Debug, Default)]
pub struct CreateBackupRequest {
    /// The table, by name or ARN.
    pub table_name: String,
    pub backup_name: String,
}

impl<'de> Deserialize<'de> for CreateBackupRequest {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let raw = CreateRaw::deserialize(d)?;
        let Some(table_name) = raw.table_name else {
            return Err(serde::de::Error::custom(required("TableName")));
        };
        let Some(backup_name) = raw.backup_name else {
            return Err(serde::de::Error::custom(required("BackupName")));
        };
        if let Some(msg) = crate::validation::control_table_name_rejection(&table_name) {
            return Err(serde::de::Error::custom(format!("VALIDATION:{msg}")));
        }
        if let Some(e) = de_fault(&backup_name_faults(&backup_name)) {
            return Err(e);
        }
        Ok(Self {
            table_name,
            backup_name,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CreateBackupResponse {
    #[serde(rename = "BackupDetails")]
    pub backup_details: BackupDetails,
}

pub(crate) fn table_not_found(table_name: &str) -> DynoxideError {
    DynoxideError::TableNotFoundException(format!("Table not found: {table_name}"))
}

pub async fn create<S: StorageBackend>(
    storage: &S,
    request: CreateBackupRequest,
) -> Result<CreateBackupResponse> {
    let mut request = request;
    resolve_table_name(&mut request.table_name)?;
    faults_to_error(&backup_name_faults(&request.backup_name))?;
    let table_name = request.table_name.as_str();

    let backup = with_write_transaction(storage, async {
        // Everything is read under the write lock: the items copied and the
        // schema kept have to be the same table's, and the backup's time is
        // after every write it holds.
        let found = storage.fresh_table_metadata(table_name).await?;
        // With strict timing on, a table still being created is one DynamoDB
        // doesn't find yet.
        let pending = pending_changes::request_about(table_name, found.as_ref());
        let Some(meta) = found.filter(|_| !pending.creating()) else {
            return Err(table_not_found(table_name));
        };
        let now = storage.clock().now_unix_secs_f64();
        let millis = (now * 1000.0) as u64;
        let id = super::operation_id(now);
        let (item_count, size_bytes) = storage
            .copy_into_backup(&BackupTable::for_backup(&id), meta.data_table())
            .await?;
        let source = Source::of(&meta);
        let backup = Backup {
            arn: format!("{}/backup/{id}", source.table_arn),
            name: request.backup_name.clone(),
            created: millis as f64 / 1000.0,
            size_bytes,
            item_count,
            source,
        };
        let json = serde_json::to_string(&backup)
            .map_err(|e| DynoxideError::InternalServerError(e.to_string()))?;
        storage
            .set_record(&sql_builders::record_key(KIND, &id), Some(&json))
            .await?;
        Ok(backup)
    })
    .await?;
    Ok(CreateBackupResponse {
        backup_details: backup.details("CREATING"),
    })
}

// ---------------------------------------------------------------------------
// DescribeBackup and DeleteBackup
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct ArnRaw {
    #[serde(rename = "BackupArn", default)]
    backup_arn: Option<String>,
}

fn read_backup_arn<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> std::result::Result<String, D::Error> {
    let raw = ArnRaw::deserialize(d)?;
    let Some(arn) = raw.backup_arn else {
        return Err(serde::de::Error::custom(required("BackupArn")));
    };
    if let Some(e) = de_fault(&backup_arn_faults(&arn, "backupArn")) {
        return Err(e);
    }
    Ok(arn)
}

#[derive(Debug, Default)]
pub struct DescribeBackupRequest {
    pub backup_arn: String,
}

impl<'de> Deserialize<'de> for DescribeBackupRequest {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        Ok(Self {
            backup_arn: read_backup_arn(d)?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DescribeBackupResponse {
    #[serde(rename = "BackupDescription")]
    pub backup_description: BackupDescription,
}

pub async fn describe<S: StorageBackend>(
    storage: &S,
    request: DescribeBackupRequest,
) -> Result<DescribeBackupResponse> {
    faults_to_error(&backup_arn_faults(&request.backup_arn, "backupArn"))?;
    let backup = find(storage, &request.backup_arn)
        .await?
        .ok_or_else(|| backup_not_found(&request.backup_arn))?;
    Ok(DescribeBackupResponse {
        backup_description: backup.description("AVAILABLE"),
    })
}

#[derive(Debug, Default)]
pub struct DeleteBackupRequest {
    pub backup_arn: String,
}

impl<'de> Deserialize<'de> for DeleteBackupRequest {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        Ok(Self {
            backup_arn: read_backup_arn(d)?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DeleteBackupResponse {
    #[serde(rename = "BackupDescription")]
    pub backup_description: BackupDescription,
}

pub async fn delete<S: StorageBackend>(
    storage: &S,
    request: DeleteBackupRequest,
) -> Result<DeleteBackupResponse> {
    faults_to_error(&backup_arn_faults(&request.backup_arn, "backupArn"))?;
    let arn = request.backup_arn.as_str();
    let backup = with_write_transaction(storage, async {
        let backup = find(storage, arn)
            .await?
            .ok_or_else(|| backup_not_found(arn))?;
        // With strict timing on, a restore from the backup runs until its
        // table is active, and the backup can't go before then. The request
        // counts towards the restore's end, so resending it gets through.
        if pending_changes::count_request_about_restore_from(&backup.arn).is_some() {
            return Err(DynoxideError::BackupInUseException(format!(
                "Backup is being used to restore table: {arn}"
            )));
        }
        let id = backup_id(&backup.arn).unwrap_or_default();
        storage
            .drop_backup_table(&BackupTable::for_backup(id))
            .await?;
        storage
            .set_record(&sql_builders::record_key(KIND, id), None)
            .await?;
        Ok(backup)
    })
    .await?;
    Ok(DeleteBackupResponse {
        backup_description: backup.description("DELETED"),
    })
}

// ---------------------------------------------------------------------------
// ListBackups
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct ListRaw {
    #[serde(rename = "TableName", default)]
    table_name: Option<String>,
    #[serde(rename = "Limit", default)]
    limit: Option<i64>,
    #[serde(rename = "TimeRangeLowerBound", default)]
    time_range_lower_bound: Option<f64>,
    #[serde(rename = "TimeRangeUpperBound", default)]
    time_range_upper_bound: Option<f64>,
    #[serde(rename = "ExclusiveStartBackupArn", default)]
    exclusive_start_backup_arn: Option<String>,
    #[serde(rename = "BackupType", default)]
    backup_type: Option<String>,
}

#[derive(Debug, Default)]
pub struct ListBackupsRequest {
    /// Only this table's backups, by name or ARN.
    pub table_name: Option<String>,
    /// At most this many, 1 to 100; all of them when absent.
    pub limit: Option<i64>,
    /// Only backups made at or after this time, in seconds since the epoch.
    pub time_range_lower_bound: Option<f64>,
    /// Only backups made before this time, in seconds since the epoch.
    pub time_range_upper_bound: Option<f64>,
    /// The `LastEvaluatedBackupArn` of the page before.
    pub exclusive_start_backup_arn: Option<String>,
    /// `USER` (the default), `SYSTEM`, `AWS_BACKUP` or `ALL`.
    pub backup_type: Option<String>,
}

fn list_faults(request: &ListBackupsRequest) -> Vec<String> {
    let mut faults = Vec::new();
    if let Some(limit) = request.limit {
        if limit < 1 {
            faults.push(format!(
                "Value '{limit}' at 'limit' failed to satisfy constraint: Member must have value greater than or equal to 1"
            ));
        } else if limit > MAX_LIMIT {
            faults.push(format!(
                "Value '{limit}' at 'limit' failed to satisfy constraint: Member must have value less than or equal to {MAX_LIMIT}"
            ));
        }
    }
    if let Some(arn) = &request.exclusive_start_backup_arn {
        faults.extend(backup_arn_faults(arn, "exclusiveStartBackupArn"));
    }
    if let Some(kind) = &request.backup_type
        && !BACKUP_TYPES.contains(&kind.as_str())
    {
        faults.push(format!(
            "Value '{kind}' at 'backupType' failed to satisfy constraint: Member must satisfy enum value set: [{}]",
            BACKUP_TYPES.join(", ")
        ));
    }
    faults
}

impl<'de> Deserialize<'de> for ListBackupsRequest {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let raw = ListRaw::deserialize(d)?;
        if let Some(name) = &raw.table_name
            && let Some(msg) = table_name_faults(name, "tableName")
        {
            return Err(serde::de::Error::custom(format!("VALIDATION:{msg}")));
        }
        let request = Self {
            table_name: raw.table_name,
            limit: raw.limit,
            time_range_lower_bound: raw.time_range_lower_bound,
            time_range_upper_bound: raw.time_range_upper_bound,
            exclusive_start_backup_arn: raw.exclusive_start_backup_arn,
            backup_type: raw.backup_type,
        };
        if let Some(e) = de_fault(&list_faults(&request)) {
            return Err(e);
        }
        Ok(request)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ListBackupsResponse {
    #[serde(rename = "BackupSummaries")]
    pub backup_summaries: Vec<BackupSummary>,
    /// Where the next page starts, when there are more.
    #[serde(
        rename = "LastEvaluatedBackupArn",
        skip_serializing_if = "Option::is_none"
    )]
    pub last_evaluated_backup_arn: Option<String>,
}

pub async fn list<S: StorageBackend>(
    storage: &S,
    request: ListBackupsRequest,
) -> Result<ListBackupsResponse> {
    let mut request = request;
    if let Some(name) = request.table_name.as_mut() {
        resolve_table_name(name)?;
    }
    faults_to_error(&list_faults(&request))?;
    let kind = request.backup_type.as_deref().unwrap_or(USER);
    if kind != USER && kind != "ALL" {
        return Ok(ListBackupsResponse::default());
    }
    let start = request
        .exclusive_start_backup_arn
        .as_deref()
        .map(|arn| backup_id(arn).unwrap_or_default().to_string());
    let mut matching = all(storage).await?.into_iter().filter(|backup| {
        request
            .table_name
            .as_ref()
            .is_none_or(|name| &backup.source.table_name == name)
            && request
                .time_range_lower_bound
                .is_none_or(|lower| backup.created >= lower)
            && request
                .time_range_upper_bound
                .is_none_or(|upper| backup.created < upper)
            && start
                .as_deref()
                .is_none_or(|start| backup_id(&backup.arn).unwrap_or_default() > start)
    });
    let limit = request.limit.map_or(usize::MAX, |l| l as usize);
    let page: Vec<Backup> = matching.by_ref().take(limit).collect();
    let more = matching.next().is_some();
    Ok(ListBackupsResponse {
        last_evaluated_backup_arn: more.then(|| page.last().map(|b| b.arn.clone())).flatten(),
        backup_summaries: page.iter().map(Backup::summary).collect(),
    })
}

// ---------------------------------------------------------------------------
// RestoreTableFromBackup
// ---------------------------------------------------------------------------

/// What a restore can change about the table it makes. Each member left
/// `None` keeps the source's setting. Following DynamoDB's documentation, not
/// a capture (see `restore::restored_request`).
#[derive(Debug, Clone, Default)]
pub struct RestoreOverrides {
    /// `PROVISIONED` or `PAY_PER_REQUEST`.
    pub billing_mode: Option<String>,
    pub provisioned_throughput: Option<ProvisionedThroughput>,
    pub on_demand_throughput: Option<OnDemandThroughput>,
    /// The source's global secondary indexes to keep; an empty list keeps
    /// none.
    pub global_secondary_indexes: Option<Vec<GlobalSecondaryIndex>>,
    /// The source's local secondary indexes to keep; an empty list keeps
    /// none.
    pub local_secondary_indexes: Option<Vec<LocalSecondaryIndex>>,
    /// The source's vector indexes to keep; an empty list keeps none.
    pub vector_indexes: Option<Vec<VectorIndex>>,
    /// Accepted and ignored: Dynoxide keeps no encryption settings.
    pub sse_specification: Option<SseSpecification>,
}

/// The override members of a restore request, as sent.
#[derive(Deserialize, Default)]
pub(crate) struct OverridesRaw {
    #[serde(rename = "BillingModeOverride", default)]
    billing_mode: Option<String>,
    #[serde(rename = "ProvisionedThroughputOverride", default)]
    provisioned_throughput: Option<serde_json::Value>,
    #[serde(rename = "OnDemandThroughputOverride", default)]
    on_demand_throughput: Option<serde_json::Value>,
    #[serde(rename = "GlobalSecondaryIndexOverride", default)]
    global_secondary_indexes: Option<Vec<serde_json::Value>>,
    #[serde(rename = "LocalSecondaryIndexOverride", default)]
    local_secondary_indexes: Option<Vec<LocalSecondaryIndex>>,
    #[serde(rename = "VectorIndexOverride", default)]
    vector_indexes: Option<serde_json::Value>,
    #[serde(rename = "SSESpecificationOverride", default)]
    sse_specification: Option<SseSpecification>,
}

impl OverridesRaw {
    /// The overrides, read as CreateTable reads the members they stand for. A
    /// billing mode outside its enum is refused as the member's constraint,
    /// and a `WarmThroughput` in a global secondary index override is
    /// refused; neither wording is captured.
    pub(crate) fn read<E: serde::de::Error>(self) -> std::result::Result<RestoreOverrides, E> {
        if let Some(ref mode) = self.billing_mode
            && mode != "PROVISIONED"
            && mode != "PAY_PER_REQUEST"
        {
            return Err(E::custom(format!(
                "VALIDATION:1 validation error detected: Value '{mode}' at 'billingModeOverride' \
                 failed to satisfy constraint: Member must satisfy enum value set: \
                 [PROVISIONED, PAY_PER_REQUEST]"
            )));
        }
        let provisioned_throughput = match self.provisioned_throughput {
            Some(mut throughput) => {
                crate::number_tokens::read_units_in(&mut throughput)?;
                Some(serde_json::from_value(throughput).map_err(E::custom)?)
            }
            None => None,
        };
        let global_secondary_indexes = match self.global_secondary_indexes {
            Some(indexes) => {
                let mut read = Vec::with_capacity(indexes.len());
                for mut index in indexes {
                    let warm = ["WarmThroughput", "warm_throughput"]
                        .iter()
                        .any(|member| index.get(member).is_some_and(|w| !w.is_null()));
                    if warm {
                        let name = ["IndexName", "index_name"]
                            .iter()
                            .find_map(|member| index.get(member).and_then(|n| n.as_str()))
                            .unwrap_or("");
                        return Err(E::custom(format!(
                            "VALIDATION:One or more parameter values were invalid: \
                             GlobalSecondaryIndexOverride can't set WarmThroughput: {name}"
                        )));
                    }
                    if let Some(throughput) = index.get_mut("ProvisionedThroughput") {
                        crate::number_tokens::read_units_in(throughput)?;
                    }
                    read.push(serde_json::from_value(index).map_err(E::custom)?);
                }
                Some(read)
            }
            None => None,
        };
        let on_demand_throughput = self
            .on_demand_throughput
            .map(serde_json::from_value)
            .transpose()
            .map_err(E::custom)?;
        if let Some(msg) =
            super::create_table::vector_indexes_request_model_error(&self.vector_indexes)
        {
            return Err(E::custom(format!("VALIDATION:{msg}")));
        }
        let vector_indexes = match self.vector_indexes {
            Some(indexes) => Some(
                serde_json::from_value(super::create_table::normalise_vix_dimensions(&indexes))
                    .map_err(E::custom)?,
            ),
            None => None,
        };
        Ok(RestoreOverrides {
            billing_mode: self.billing_mode,
            provisioned_throughput,
            on_demand_throughput,
            global_secondary_indexes,
            local_secondary_indexes: self.local_secondary_indexes,
            vector_indexes,
            sse_specification: self.sse_specification,
        })
    }
}

/// The overrides named in `wire`, an object of the request's override
/// members as the wire spells them, read as a request's are. The MCP restore
/// tool builds its overrides this way.
#[cfg(feature = "mcp-server")]
pub(crate) fn overrides_from_wire(wire: serde_json::Value) -> Result<RestoreOverrides> {
    let fault = |e: serde_json::Error| {
        let msg = e.to_string();
        DynoxideError::ValidationException(
            msg.strip_prefix("VALIDATION:").unwrap_or(&msg).to_string(),
        )
    };
    OverridesRaw::deserialize(wire)
        .map_err(fault)?
        .read()
        .map_err(fault)
}

#[derive(Deserialize)]
struct RestoreRaw {
    #[serde(rename = "TargetTableName", default)]
    target_table_name: Option<String>,
    #[serde(rename = "BackupArn", default)]
    backup_arn: Option<String>,
    #[serde(flatten)]
    overrides: OverridesRaw,
}

#[derive(Debug, Default)]
pub struct RestoreTableFromBackupRequest {
    /// The name of the table to create. A table of the name must not exist.
    pub target_table_name: String,
    pub backup_arn: String,
    /// What the restored table changes from the backup's.
    pub overrides: RestoreOverrides,
}

impl<'de> Deserialize<'de> for RestoreTableFromBackupRequest {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let raw = RestoreRaw::deserialize(d)?;
        let Some(target_table_name) = raw.target_table_name else {
            return Err(serde::de::Error::custom(required("TargetTableName")));
        };
        let Some(backup_arn) = raw.backup_arn else {
            return Err(serde::de::Error::custom(required("BackupArn")));
        };
        if let Some(msg) = target_table_name_faults(&target_table_name) {
            return Err(serde::de::Error::custom(format!("VALIDATION:{msg}")));
        }
        if let Some(e) = de_fault(&backup_arn_faults(&backup_arn, "backupArn")) {
            return Err(e);
        }
        Ok(Self {
            target_table_name,
            backup_arn,
            overrides: raw.overrides.read()?,
        })
    }
}

#[derive(Debug, Default, Serialize)]
pub struct RestoreTableFromBackupResponse {
    #[serde(rename = "TableDescription")]
    pub table_description: super::TableDescription,
}

pub(crate) fn table_already_exists(table_name: &str) -> DynoxideError {
    DynoxideError::TableAlreadyExistsException(format!("Table already exists: {table_name}"))
}

pub async fn restore<S: StorageBackend>(
    storage: &S,
    request: RestoreTableFromBackupRequest,
) -> Result<RestoreTableFromBackupResponse> {
    let target = request.target_table_name.as_str();
    if let Some(msg) = target_table_name_faults(target) {
        return Err(DynoxideError::ValidationException(msg));
    }
    faults_to_error(&backup_arn_faults(&request.backup_arn, "backupArn"))?;
    let arn = request.backup_arn.as_str();

    let (meta, backup) = with_write_transaction(storage, async {
        let backup = find(storage, arn)
            .await?
            .ok_or_else(|| backup_not_found(arn))?;
        let table = restore::restored_request(target, &backup.source.schema(), &request.overrides)?;
        // With strict timing on, a table still being restored is held as
        // being created, and names the backup it is being restored from. A
        // table a point-in-time restore holds has no backup to name, and the
        // one asked for is named instead. The request counts against the
        // table found, as any request about a table does, so resending it
        // finds the restore over in the end.
        if let Some(found) = storage.get_table_metadata(target).await? {
            let pending = pending_changes::request_about(target, Some(&found));
            if let Some(from) = pending.restoring_from() {
                let from = if backup_id(from).is_some() { from } else { arn };
                return Err(DynoxideError::TableInUseException(format!(
                    "Table: {target} is already being restored from backup: {from}"
                )));
            }
        }
        if storage.table_exists(target).await? || pending_changes::table_is_deleting(target) {
            return Err(table_already_exists(target));
        }
        // With strict timing on, a restore from the backup to another name
        // still running holds the backup. Captured on DynamoDB in eu-west-2
        // and us-west-2 on 3 December 2026; the conformance suite's file pins
        // the two refusals above as coming first. The request counts towards
        // the running restore's end, as one about its table.
        if pending_changes::count_request_about_restore_from(&backup.arn).is_some() {
            return Err(DynoxideError::BackupInUseException(format!(
                "Backup is being used to restore another table: {arn}"
            )));
        }
        let meta = write_restored_table(storage, &table, &backup).await?;
        Ok((meta, backup))
    })
    .await?;

    // Held once the restore has committed, so a refused restore leaves
    // nothing claiming to be restoring.
    pending_changes::arm_restore(&meta, &backup.arn);

    Ok(RestoreTableFromBackupResponse {
        table_description: restore::in_progress_description(&meta, &restored_from(&backup)),
    })
}

fn restored_from(backup: &Backup) -> Restored {
    Restored {
        source_backup_arn: Some(backup.arn.clone()),
        source_table_arn: None,
        restore_date_time: backup.created,
    }
}

/// Create the table `table` describes and fill it from `backup`, inside the
/// restore's write transaction: the table and its index tables, then the
/// items, then each index built from them, then the record of the restore.
async fn write_restored_table<S: StorageBackend>(
    storage: &S,
    table: &super::create_table::CreateTableRequest,
    backup: &Backup,
) -> Result<TableMetadata> {
    let meta = restore::create_restored(storage, table).await?;
    let from = BackupTable::for_backup(backup_id(&backup.arn).unwrap_or_default());
    let data = meta.data_table();
    let mut after = 0;
    loop {
        let page = storage
            .backup_items_page(&from, after, RESTORE_PAGE)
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
    restore::settle_items(storage, &meta).await?;

    super::table_records::store(
        storage,
        super::table_records::Kind::RestoreSummary,
        &meta,
        &restored_from(backup),
    )
    .await?;
    Ok(meta)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use serde_json::json;

    use crate::Database;
    use crate::storage::Storage;
    use crate::storage_backend::ManualClock;

    const START: u64 = 1_700_000_000;

    /// A backup waiting for another connection's write lock takes its time
    /// and id once it holds the lock, not from before it waited, so it is
    /// dated after every write the backup holds.
    #[test]
    fn a_backup_takes_its_time_once_it_holds_the_write_lock() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("backups.db").to_str().unwrap().to_string();
        let clock = ManualClock::new(START);
        let db = Database::from_storage(Storage::new(&path).unwrap().with_clock(clock.arc()));
        db.create_table(
            serde_json::from_value(json!({
                "TableName": "source",
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "BillingMode": "PAY_PER_REQUEST"
            }))
            .unwrap(),
        )
        .unwrap();

        let other = rusqlite::Connection::open(&path).unwrap();
        other.execute_batch("BEGIN IMMEDIATE").unwrap();
        let backing_up = std::thread::spawn(move || {
            db.create_backup(
                serde_json::from_value(json!({"TableName": "source", "BackupName": "waited"}))
                    .unwrap(),
            )
            .unwrap()
        });
        // Long enough for the backup to be waiting for the lock.
        std::thread::sleep(Duration::from_millis(300));
        clock.tick(Duration::from_secs(10));
        other.execute_batch("COMMIT").unwrap();

        let details = backing_up.join().unwrap().backup_details;
        assert_eq!(details.backup_creation_date_time, (START + 10) as f64);
        assert!(
            details
                .backup_arn
                .contains(&format!("/backup/{:014}-", (START + 10) * 1000)),
            "{}",
            details.backup_arn
        );
    }
}
