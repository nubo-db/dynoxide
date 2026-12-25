pub mod backups;
pub mod batch_execute_statement;
pub mod batch_get_item;
pub mod batch_write_item;
// The four bulk put operations reach the engine's bulk operation records and
// worker, which only the native builds have.
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
pub mod cancel_bulk_operation;
pub mod continuous_backups;
pub mod contributor_insights;
pub mod create_table;
pub mod delete_item;
pub mod delete_table;
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
pub mod describe_bulk_operation;
pub mod describe_endpoints;
pub mod describe_limits;
pub mod describe_stream;
pub mod describe_table;
pub mod describe_time_to_live;
pub mod execute_statement;
pub mod execute_transaction;
pub mod get_item;
pub mod get_records;
pub mod get_shard_iterator;
pub(crate) mod gsi;
pub(crate) mod helpers;
pub mod import_items;
// Public because `partiql::executor::StatementPage` carries a `WriteCapacity`
// on a public field, and a consumer reading it has to be able to name the type.
pub mod index_capacity;
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
pub mod list_bulk_operations;
pub mod list_streams;
pub mod list_tables;
pub mod list_tags_of_resource;
pub(crate) mod lsi;
pub(crate) mod partitions;
#[cfg(all(test, any(feature = "native-sqlite", feature = "_has-encryption")))]
pub(crate) mod pre_19_files;
// Public for the handle alone, as `vector_lifecycle` is: a caller driving
// `wasm_api::dispatch` hands the engine's registry to its context.
pub mod pending_changes;
#[cfg(all(test, any(feature = "native-sqlite", feature = "_has-encryption")))]
mod point_in_time_tests;
pub mod put_item;
pub mod query;
pub mod resource_policy;
pub(crate) mod restore;
#[cfg(all(test, any(feature = "native-sqlite", feature = "_has-encryption")))]
mod restore_journal_tests;
pub mod scan;
pub(crate) mod schema_migrations;
pub mod search_vectors;
pub(crate) mod setting_changes;
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
pub mod start_bulk_put_items;
#[cfg(all(test, any(feature = "native-sqlite", feature = "_has-encryption")))]
mod stored_names_tests;
#[cfg(all(test, any(feature = "native-sqlite", feature = "_has-encryption")))]
pub(crate) mod stream_record_order_tests;
pub(crate) mod table_records;
pub mod tag_resource;
pub mod transact_get_items;
pub mod transact_write_items;
pub mod untag_resource;
pub mod update_item;
pub mod update_table;
pub mod update_time_to_live;
pub(crate) mod vector_index;
// Public because the four actions that take a `VectorIndexLifecycle` are
// themselves public, the way `TokenCaches` is public for the transactional
// ones. Only the handle is exposed; the phase derivation stays internal.
pub mod vector_lifecycle;
#[cfg(all(test, any(feature = "native-sqlite", feature = "_has-encryption")))]
mod write_metadata_tests;

use crate::types::{
    AttributeDefinition, GlobalSecondaryIndex, KeySchemaElement, LocalSecondaryIndex, Projection,
    SearchSchemaElement, VectorAttributeDefinition, VectorIndex,
};
use serde::{Deserialize, Serialize};

/// Full table description returned by DescribeTable and CreateTable.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TableDescription {
    #[serde(rename = "TableName")]
    pub table_name: String,

    #[serde(rename = "TableId", skip_serializing_if = "Option::is_none")]
    pub table_id: Option<String>,

    #[serde(rename = "TableArn")]
    pub table_arn: String,

    #[serde(rename = "TableStatus")]
    pub table_status: String,

    #[serde(rename = "KeySchema")]
    pub key_schema: Vec<KeySchemaElement>,

    #[serde(rename = "AttributeDefinitions")]
    pub attribute_definitions: Vec<AttributeDefinition>,

    #[serde(rename = "CreationDateTime", skip_serializing_if = "Option::is_none")]
    pub creation_date_time: Option<f64>,

    #[serde(rename = "ItemCount", skip_serializing_if = "Option::is_none")]
    pub item_count: Option<i64>,

    #[serde(rename = "TableSizeBytes", skip_serializing_if = "Option::is_none")]
    pub table_size_bytes: Option<i64>,

    #[serde(
        rename = "ProvisionedThroughput",
        skip_serializing_if = "Option::is_none"
    )]
    pub provisioned_throughput: Option<TableProvisionedThroughputDescription>,

    #[serde(rename = "BillingModeSummary", skip_serializing_if = "Option::is_none")]
    pub billing_mode_summary: Option<BillingModeSummary>,

    #[serde(
        rename = "TableThroughputModeSummary",
        skip_serializing_if = "Option::is_none"
    )]
    pub table_throughput_mode_summary: Option<TableThroughputModeSummary>,

    #[serde(
        rename = "GlobalSecondaryIndexes",
        skip_serializing_if = "Option::is_none"
    )]
    pub global_secondary_indexes: Option<Vec<GlobalSecondaryIndexDescription>>,

    #[serde(
        rename = "LocalSecondaryIndexes",
        skip_serializing_if = "Option::is_none"
    )]
    pub local_secondary_indexes: Option<Vec<LocalSecondaryIndexDescription>>,

    #[serde(rename = "VectorIndexes", skip_serializing_if = "Option::is_none")]
    pub vector_indexes: Option<Vec<VectorIndexDescription>>,

    #[serde(
        rename = "StreamSpecification",
        skip_serializing_if = "Option::is_none"
    )]
    pub stream_specification: Option<StreamSpecificationDescription>,

    #[serde(rename = "LatestStreamArn", skip_serializing_if = "Option::is_none")]
    pub latest_stream_arn: Option<String>,

    #[serde(rename = "LatestStreamLabel", skip_serializing_if = "Option::is_none")]
    pub latest_stream_label: Option<String>,

    #[serde(rename = "SSEDescription", skip_serializing_if = "Option::is_none")]
    pub sse_description: Option<SseDescription>,

    #[serde(rename = "TableClassSummary", skip_serializing_if = "Option::is_none")]
    pub table_class_summary: Option<TableClassSummary>,

    #[serde(
        rename = "DeletionProtectionEnabled",
        skip_serializing_if = "Option::is_none"
    )]
    pub deletion_protection_enabled: Option<bool>,

    #[serde(rename = "OnDemandThroughput", skip_serializing_if = "Option::is_none")]
    pub on_demand_throughput: Option<crate::types::OnDemandThroughput>,

    /// What the table was restored from, for a table a restore made. Kept for
    /// the life of the table.
    #[serde(
        rename = "RestoreSummary",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub restore_summary: Option<RestoreSummary>,
}

/// What a table was restored from, returned in TableDescription.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct RestoreSummary {
    /// The backup restored, for a restore from a backup.
    #[serde(
        rename = "SourceBackupArn",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub source_backup_arn: Option<String>,
    /// The table restored, for a restore to a point in time.
    #[serde(
        rename = "SourceTableArn",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub source_table_arn: Option<String>,
    /// The point in time the table holds the items of, in seconds since the
    /// Unix epoch: when the backup was made, for a restore from one.
    #[serde(rename = "RestoreDateTime")]
    pub restore_date_time: f64,
    /// Whether the restore is still running: while the table is `CREATING`.
    #[serde(rename = "RestoreInProgress")]
    pub restore_in_progress: bool,
}

/// SSE description returned in TableDescription.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SseDescription {
    #[serde(rename = "Status")]
    pub status: String,
    #[serde(rename = "SSEType", skip_serializing_if = "Option::is_none")]
    pub sse_type: Option<String>,
    #[serde(rename = "KMSMasterKeyArn", skip_serializing_if = "Option::is_none")]
    pub kms_master_key_arn: Option<String>,
}

/// Stream specification description returned in TableDescription.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StreamSpecificationDescription {
    #[serde(rename = "StreamEnabled")]
    pub stream_enabled: bool,
    #[serde(rename = "StreamViewType", skip_serializing_if = "Option::is_none")]
    pub stream_view_type: Option<String>,
}

/// Table class summary returned in TableDescription.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TableClassSummary {
    #[serde(rename = "TableClass")]
    pub table_class: String,
    /// When UpdateTable last changed the class. `None` for a table whose
    /// class is the one it was created with.
    #[serde(
        rename = "LastUpdateDateTime",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub last_update_date_time: Option<f64>,
}

/// Provisioned throughput description (with additional metadata fields).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TableProvisionedThroughputDescription {
    #[serde(rename = "ReadCapacityUnits")]
    pub read_capacity_units: u64,
    #[serde(rename = "WriteCapacityUnits")]
    pub write_capacity_units: u64,
    #[serde(rename = "NumberOfDecreasesToday")]
    pub number_of_decreases_today: u64,
    #[serde(
        rename = "LastIncreaseDateTime",
        skip_serializing_if = "Option::is_none"
    )]
    pub last_increase_date_time: Option<f64>,
    #[serde(
        rename = "LastDecreaseDateTime",
        skip_serializing_if = "Option::is_none"
    )]
    pub last_decrease_date_time: Option<f64>,
}

/// Billing mode summary.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BillingModeSummary {
    #[serde(rename = "BillingMode")]
    pub billing_mode: String,
    #[serde(
        rename = "LastUpdateToPayPerRequestDateTime",
        skip_serializing_if = "Option::is_none"
    )]
    pub last_update_to_pay_per_request_date_time: Option<f64>,
}

/// Table throughput mode summary.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TableThroughputModeSummary {
    #[serde(rename = "TableThroughputMode")]
    pub table_throughput_mode: String,
    #[serde(
        rename = "LastUpdateToPayPerRequestDateTime",
        skip_serializing_if = "Option::is_none"
    )]
    pub last_update_to_pay_per_request_date_time: Option<f64>,
}

/// GSI description (returned in TableDescription).
///
/// `Backfilling` is `false` on an index that is still being created and
/// absent on any other, as the vector index's is.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct GlobalSecondaryIndexDescription {
    #[serde(rename = "IndexName")]
    pub index_name: String,
    #[serde(rename = "IndexArn")]
    pub index_arn: String,
    #[serde(rename = "KeySchema")]
    pub key_schema: Vec<KeySchemaElement>,
    #[serde(rename = "Projection")]
    pub projection: Projection,
    #[serde(rename = "IndexStatus")]
    pub index_status: String,
    #[serde(rename = "Backfilling", skip_serializing_if = "Option::is_none")]
    pub backfilling: Option<bool>,
    #[serde(
        rename = "ProvisionedThroughput",
        skip_serializing_if = "Option::is_none"
    )]
    pub provisioned_throughput: Option<TableProvisionedThroughputDescription>,
    #[serde(rename = "ItemCount", skip_serializing_if = "Option::is_none")]
    pub item_count: Option<i64>,
    #[serde(rename = "IndexSizeBytes", skip_serializing_if = "Option::is_none")]
    pub index_size_bytes: Option<i64>,
}

/// LSI description (returned in TableDescription).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct LocalSecondaryIndexDescription {
    #[serde(rename = "IndexName")]
    pub index_name: String,
    #[serde(rename = "IndexArn")]
    pub index_arn: String,
    #[serde(rename = "KeySchema")]
    pub key_schema: Vec<KeySchemaElement>,
    #[serde(rename = "Projection")]
    pub projection: Projection,
    #[serde(rename = "ItemCount", skip_serializing_if = "Option::is_none")]
    pub item_count: Option<i64>,
    #[serde(rename = "IndexSizeBytes", skip_serializing_if = "Option::is_none")]
    pub index_size_bytes: Option<i64>,
}

/// Vector index description (returned in TableDescription).
///
/// Field set per the AWS response shape: IndexName, SearchSchema (when
/// declared), Projection, VectorAttribute, Dimensions, DistanceFunction,
/// IndexStatus, IndexSizeBytes, ItemCount, IndexArn. `Backfilling` is never
/// present on the CreateTable path, so it stays `None` here and is only
/// populated by paths that observe a backfill.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct VectorIndexDescription {
    #[serde(rename = "IndexName")]
    pub index_name: String,
    #[serde(rename = "SearchSchema", skip_serializing_if = "Option::is_none")]
    pub search_schema: Option<Vec<SearchSchemaElement>>,
    #[serde(rename = "Projection")]
    pub projection: Projection,
    #[serde(rename = "VectorAttribute")]
    pub vector_attribute: VectorAttributeDefinition,
    #[serde(rename = "Dimensions")]
    pub dimensions: u32,
    #[serde(rename = "DistanceFunction")]
    pub distance_function: String,
    #[serde(rename = "IndexStatus")]
    pub index_status: String,
    #[serde(rename = "Backfilling", skip_serializing_if = "Option::is_none")]
    pub backfilling: Option<bool>,
    #[serde(rename = "IndexSizeBytes", skip_serializing_if = "Option::is_none")]
    pub index_size_bytes: Option<i64>,
    #[serde(rename = "ItemCount", skip_serializing_if = "Option::is_none")]
    pub item_count: Option<i64>,
    #[serde(rename = "IndexArn")]
    pub index_arn: String,
}

/// Deterministic fallback `TableId` for a table that has no persisted id.
///
/// The primary scheme persists a random v4 UUID assigned at create time (see
/// `Storage::insert_table_metadata` and the v8 migration's backfill), matching
/// AWS: stable across reads, and a new id for a dropped-and-recreated table.
/// This fallback only applies to a row whose stored `table_id` is `None`: for
/// example one written by an older binary into a newer database. It derives a
/// stable UUID (v5) from the table name and creation timestamp so such a row
/// still reports a consistent id across reads, rather than the per-call random
/// value that #55 fixed.
fn table_id_for(table_name: &str, created_at: i64) -> String {
    uuid::Uuid::new_v5(
        &uuid::Uuid::NAMESPACE_OID,
        format!("dynoxide:table:{table_name}:{created_at}").as_bytes(),
    )
    .to_string()
}

/// A new id for a backup or a bulk operation made at `now`, in epoch seconds:
/// the time in milliseconds zero-padded to 14 digits, a hyphen and eight
/// random hex digits. Ids made later sort after earlier ones as text. DynamoDB
/// gives both kinds of ARN an id of this shape.
pub(crate) fn operation_id(now: f64) -> String {
    let millis = (now * 1000.0) as u64;
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    format!("{millis:014}-{}", &suffix[..8])
}

/// Whether `id` has the shape [`operation_id`] gives: 14 digits, a hyphen
/// and eight hex digits.
pub(crate) fn is_operation_id(id: &str) -> bool {
    let Some((time, suffix)) = id.split_once('-') else {
        return false;
    };
    time.len() == 14
        && time.bytes().all(|b| b.is_ascii_digit())
        && suffix.len() == 8
        && suffix.bytes().all(|b| b.is_ascii_hexdigit())
}

/// The `TableId` a table is described with: the one assigned when it was
/// created, or one derived from its name and creation time for a row that
/// predates stored ids.
pub(crate) fn table_id_of(meta: &crate::storage::TableMetadata) -> String {
    meta.table_id
        .clone()
        .unwrap_or_else(|| table_id_for(&meta.table_name, meta.created_at))
}

/// Helper: Build a TableDescription from stored metadata.
///
/// `vector_phases` carries where each vector index sits in its creation
/// lifecycle, resolved once by the caller. Taking it as an input rather than
/// reading it here is what stops two responses describing the same table at
/// the same instant from disagreeing: an `UpdateTable` touching a GSI while a
/// vector index is creating returns a full table description too.
///
/// `pending` is what the engine still holds as unfinished on the table, read
/// once by the caller for the same reason. A global secondary index's status
/// is derived from it here and nowhere else, and so is the `UPDATING` its
/// table reports while one is being created.
///
/// `changes` is the table's stored record of when its settings last changed,
/// which the billing mode and table class summaries report from.
pub(crate) fn build_table_description(
    meta: &crate::storage::TableMetadata,
    item_count: Option<i64>,
    table_size_bytes: Option<i64>,
    vector_phases: &vector_lifecycle::VectorIndexPhases,
    pending: &pending_changes::PendingOn,
    changes: &setting_changes::SettingChanges,
) -> TableDescription {
    use crate::streams;

    let key_schema: Vec<KeySchemaElement> =
        serde_json::from_str(&meta.key_schema).unwrap_or_default();
    let attribute_definitions: Vec<AttributeDefinition> =
        serde_json::from_str(&meta.attribute_definitions).unwrap_or_default();

    let gsi_definitions: Option<Vec<GlobalSecondaryIndex>> = meta
        .gsi_definitions
        .as_ref()
        .and_then(|s| serde_json::from_str(s).ok());

    let table_name = &meta.table_name;

    // With strict timing on, an index added through UpdateTable is CREATING,
    // with nothing backfilled yet, until the table has been described twice
    // or asked about eight times (see `pending_changes`). With it off nothing is ever pending. Asked
    // of the defined indexes only, so an entry for an index that has gone
    // cannot hold the table at UPDATING.
    let mut an_index_is_creating = false;
    let global_secondary_indexes = gsi_definitions.map(|gsis| {
        gsis.into_iter()
            .map(|gsi| {
                let idx_arn = streams::index_arn(table_name, &gsi.index_name);
                let creating = pending.index(&gsi.index_name);
                an_index_is_creating |= creating;
                GlobalSecondaryIndexDescription {
                    index_name: gsi.index_name,
                    index_arn: idx_arn,
                    key_schema: gsi.key_schema,
                    projection: gsi.projection,
                    // An index made with its table is CREATING for as long as
                    // the table is, as CreateTable answered it.
                    index_status: if creating || pending.creating() {
                        "CREATING"
                    } else {
                        "ACTIVE"
                    }
                    .to_string(),
                    backfilling: creating.then_some(false),
                    provisioned_throughput: Some(if let Some(pt) = gsi.provisioned_throughput {
                        TableProvisionedThroughputDescription {
                            read_capacity_units: pt.read_capacity_units.unwrap_or(0) as u64,
                            write_capacity_units: pt.write_capacity_units.unwrap_or(0) as u64,
                            number_of_decreases_today: 0,
                            last_increase_date_time: None,
                            last_decrease_date_time: None,
                        }
                    } else {
                        // PAY_PER_REQUEST or no PT specified
                        TableProvisionedThroughputDescription {
                            read_capacity_units: 0,
                            write_capacity_units: 0,
                            number_of_decreases_today: 0,
                            last_increase_date_time: None,
                            last_decrease_date_time: None,
                        }
                    }),
                    item_count: Some(0),
                    index_size_bytes: Some(0),
                }
            })
            .collect()
    });

    let lsi_definitions: Option<Vec<LocalSecondaryIndex>> = meta
        .lsi_definitions
        .as_ref()
        .and_then(|s| serde_json::from_str(s).ok());

    let local_secondary_indexes = lsi_definitions.map(|lsis| {
        lsis.into_iter()
            .map(|lsi| {
                let idx_arn = streams::index_arn(table_name, &lsi.index_name);
                LocalSecondaryIndexDescription {
                    index_name: lsi.index_name,
                    index_arn: idx_arn,
                    key_schema: lsi.key_schema,
                    projection: lsi.projection,
                    item_count: Some(0),
                    index_size_bytes: Some(0),
                }
            })
            .collect()
    });

    let vector_index_definitions: Option<Vec<VectorIndex>> = meta
        .vector_index_definitions
        .as_ref()
        .and_then(|s| serde_json::from_str(s).ok());

    // Status and Backfilling both come from the index's lifecycle phase, so an
    // index created with its table reports ACTIVE with the field absent (the
    // CreateTable path, captured from real DynamoDB, eu-west-2, 2026-08-11)
    // while one added to a live table walks CREATING first.
    let vector_indexes = vector_index_definitions.map(|vixs| {
        vixs.into_iter()
            .map(|vix| {
                let idx_arn = streams::index_arn(table_name, &vix.index_name);
                let phase = vector_phases.get(&vix.index_name);
                VectorIndexDescription {
                    index_name: vix.index_name,
                    search_schema: vix.search_schema,
                    projection: vix.projection,
                    vector_attribute: vix.vector_attribute,
                    dimensions: vix.dimensions,
                    distance_function: vix.distance_function,
                    index_status: if pending.creating() {
                        "CREATING".to_string()
                    } else {
                        phase.index_status().to_string()
                    },
                    backfilling: phase.backfilling(),
                    index_size_bytes: Some(0),
                    item_count: Some(0),
                    index_arn: idx_arn,
                }
            })
            .collect()
    });

    // A vector index allocating resources holds the base table at UPDATING;
    // it returns to ACTIVE for the backfill, which is the far longer half and
    // the state a readiness check should be written against (captured
    // eu-west-2, 2026-08-23). So does a global secondary index that is still
    // being created, or a pending change to the table itself.
    //
    // A table that is itself still being created reports CREATING ahead of
    // all of these, with its indexes CREATING beside it, which is how
    // CreateTable answered. That a describe of such a table reports it so is
    // captured (eu-west-2, 29 November 2026); the status of its indexes in
    // that describe is not, and follows CreateTable's answer.
    let table_status = if pending.creating() {
        "CREATING".to_string()
    } else if vector_phases.any_holding_table_updating() || an_index_is_creating || pending.table()
    {
        "UPDATING".to_string()
    } else {
        meta.table_status.clone()
    };

    let billing_mode = meta.billing_mode.clone();

    let provisioned_throughput = if let Some(pt_json) = &meta.provisioned_throughput {
        // Try parsing extended format (with timestamps) first, fall back to basic
        serde_json::from_str::<serde_json::Value>(pt_json)
            .ok()
            .map(|v| {
                let rcu = v
                    .get("ReadCapacityUnits")
                    .and_then(|v| v.as_i64())
                    .unwrap_or(0) as u64;
                let wcu = v
                    .get("WriteCapacityUnits")
                    .and_then(|v| v.as_i64())
                    .unwrap_or(0) as u64;
                let last_inc = v.get("LastIncreaseDateTime").and_then(|v| v.as_f64());
                let last_dec = v.get("LastDecreaseDateTime").and_then(|v| v.as_f64());
                let num_dec = v
                    .get("NumberOfDecreasesToday")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(0);
                TableProvisionedThroughputDescription {
                    read_capacity_units: rcu,
                    write_capacity_units: wcu,
                    number_of_decreases_today: num_dec,
                    last_increase_date_time: last_inc,
                    last_decrease_date_time: last_dec,
                }
            })
    } else if billing_mode.as_deref() == Some("PAY_PER_REQUEST") {
        // PAY_PER_REQUEST tables have zero provisioned throughput
        Some(TableProvisionedThroughputDescription {
            read_capacity_units: 0,
            write_capacity_units: 0,
            number_of_decreases_today: 0,
            last_increase_date_time: None,
            last_decrease_date_time: None,
        })
    } else {
        None
    };

    let stream_specification = if meta.stream_enabled {
        Some(StreamSpecificationDescription {
            stream_enabled: true,
            stream_view_type: meta.stream_view_type.clone(),
        })
    } else {
        None
    };

    // A table keeps its latest stream's ARN once that stream is disabled,
    // though it no longer reports a StreamSpecification (DescribeTable,
    // eu-west-2, 29 November 2026). The label was not captured there, and
    // stays with the ARN it is part of. Nor was the description UpdateTable
    // answers the disabling request with, which is this same one.
    let latest_stream_arn = meta
        .stream_label
        .as_ref()
        .map(|label| streams::stream_arn(table_name, label));

    let latest_stream_label = meta.stream_label.clone();

    // Build SSE description from stored specification. When encryption is
    // enabled, AWS reports SSEType=KMS and a KMS key ARN even if the request
    // only set Enabled=true, so default those here rather than dropping them.
    let sse_description = meta.sse_specification.as_ref().and_then(|json| {
        serde_json::from_str::<crate::types::SseSpecification>(json)
            .ok()
            .map(|spec| {
                let enabled = spec.enabled.unwrap_or(false);
                SseDescription {
                    status: if enabled { "ENABLED" } else { "DISABLED" }.to_string(),
                    sse_type: if enabled {
                        spec.sse_type.or_else(|| Some("KMS".to_string()))
                    } else {
                        spec.sse_type
                    },
                    kms_master_key_arn: if enabled {
                        // New tables persist a synthesised key id at create time;
                        // fall back to a table-derived key for any older row that
                        // enabled SSE without one, so the ARN stays stable across
                        // repeated DescribeTable calls rather than changing each read.
                        Some(
                            spec.kms_master_key_id
                                .map(|id| streams::kms_key_arn(&id))
                                .unwrap_or_else(|| streams::kms_key_arn(table_name)),
                        )
                    } else {
                        None
                    },
                }
            })
    });

    // The time is of the last change UpdateTable made, so a table still in
    // the class it was created with has none (eu-west-2, 29 November 2026).
    let table_class_summary = meta.table_class.as_ref().map(|tc| TableClassSummary {
        table_class: tc.clone(),
        last_update_date_time: changes.table_class_last_update(),
    });

    let on_demand_throughput = meta
        .on_demand_throughput
        .as_ref()
        .and_then(|json| serde_json::from_str::<crate::types::OnDemandThroughput>(json).ok());

    let deletion_protection_enabled = Some(meta.deletion_protection_enabled);

    let creation_date_time = meta.created_at as f64;

    // When an on-demand table became one. DynamoDB reports it in both
    // summaries: for a table created on demand it is the creation time
    // exactly, in DescribeTable's answer and UpdateTable's (eu-west-2 and
    // us-east-1, 9 October 2026, and eu-west-2, 29 November 2026), and after
    // UpdateTable has switched the table to on demand it is the time of that
    // switch (eu-west-2, 29 November 2026). A table with no stored switch,
    // which includes every table an earlier release wrote, falls back to the
    // creation time. A table still CREATING is described without the time,
    // as CreateTable's answer always was.
    let on_demand_since = (table_status != "CREATING").then(|| {
        changes
            .last_update_to_pay_per_request()
            .unwrap_or(creation_date_time)
    });

    TableDescription {
        table_name: meta.table_name.clone(),
        table_id: Some(table_id_of(meta)),
        table_arn: streams::table_arn(table_name),
        table_status,
        key_schema,
        attribute_definitions,
        creation_date_time: Some(creation_date_time),
        item_count,
        table_size_bytes,
        provisioned_throughput,
        // A table UpdateTable has switched to provisioned is described with
        // its billing mode (eu-west-2, 29 November 2026). Whether that
        // summary keeps the time of an earlier switch to on demand wasn't
        // captured, and it is given none. A table that has been provisioned
        // since it was created is described without a summary, as before.
        billing_mode_summary: match billing_mode.as_deref() {
            Some("PAY_PER_REQUEST") => Some(BillingModeSummary {
                billing_mode: "PAY_PER_REQUEST".to_string(),
                last_update_to_pay_per_request_date_time: on_demand_since,
            }),
            _ if changes.billing_mode_switched() => Some(BillingModeSummary {
                billing_mode: "PROVISIONED".to_string(),
                last_update_to_pay_per_request_date_time: None,
            }),
            _ => None,
        },
        // What this summary says of a table switched to provisioned wasn't
        // captured either, and such a table is still described without one.
        table_throughput_mode_summary: match billing_mode.as_deref() {
            Some("PAY_PER_REQUEST") => Some(TableThroughputModeSummary {
                table_throughput_mode: "PAY_PER_REQUEST".to_string(),
                last_update_to_pay_per_request_date_time: on_demand_since,
            }),
            _ => None,
        },
        global_secondary_indexes,
        local_secondary_indexes,
        vector_indexes,
        stream_specification,
        latest_stream_arn,
        latest_stream_label,
        sse_description,
        table_class_summary,
        deletion_protection_enabled,
        on_demand_throughput,
        // Read from the table's records by the answers that give it.
        restore_summary: None,
    }
}
