//! What the two restores share: the table they make, and what it keeps of
//! its restore.
//!
//! A restore makes the table CreateTable would make from the source's schema
//! with the request's overrides applied ([`restored_request`]), creates it
//! through CreateTable's own storage function, writes the items, sizes them
//! for the table's own vector indexes and builds every index from them with
//! the functions that build an index added to a table with items
//! ([`settle_items`]), all inside the restore's write transaction.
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
use super::backups::RestoreOverrides;
use super::create_table::{self, CreateTableRequest, NewTable};
use super::pending_changes::PendingOn;
use super::table_records::{self, Kind};
use crate::errors::{DynoxideError, Result};
use crate::storage::{CreateTableMetadata, TableMetadata};
use crate::storage_backend::{IndexKind, StorageBackend};
use crate::types::{
    GlobalSecondaryIndex, LocalSecondaryIndex, Projection, ProjectionType, ProvisionedThroughput,
    VectorIndex,
};

const PROVISIONED: &str = "PROVISIONED";
const PAY_PER_REQUEST: &str = "PAY_PER_REQUEST";

/// The schema a restore starts from, each member as a table's metadata row
/// stores it: a backup's copy of its table's row, or the source table's own.
pub(crate) struct SourceSchema<'a> {
    pub(crate) key_schema: &'a str,
    pub(crate) attribute_definitions: &'a str,
    pub(crate) gsi_definitions: Option<&'a str>,
    pub(crate) lsi_definitions: Option<&'a str>,
    pub(crate) vector_index_definitions: Option<&'a str>,
    pub(crate) billing_mode: Option<&'a str>,
    pub(crate) provisioned_throughput: Option<&'a str>,
    pub(crate) on_demand_throughput: Option<&'a str>,
}

impl<'a> SourceSchema<'a> {
    /// The schema of the table `meta` describes, as its row stores it.
    pub(crate) fn of(meta: &'a TableMetadata) -> Self {
        SourceSchema {
            key_schema: &meta.key_schema,
            attribute_definitions: &meta.attribute_definitions,
            gsi_definitions: meta.gsi_definitions.as_deref(),
            lsi_definitions: meta.lsi_definitions.as_deref(),
            vector_index_definitions: meta.vector_index_definitions.as_deref(),
            billing_mode: meta.billing_mode.as_deref(),
            provisioned_throughput: meta.provisioned_throughput.as_deref(),
            on_demand_throughput: meta.on_demand_throughput.as_deref(),
        }
    }

    /// The billing mode the restored table takes when the request doesn't
    /// override it: the source's. A source with no throughput stored and no
    /// index with units, which only a table made by a release from before
    /// CreateTable required one or the other can be, is restored on demand,
    /// by the rule schema files and the MCP tool apply to a table that names
    /// neither ([`create_table::defaults_to_on_demand`]). Its row says
    /// PROVISIONED only because those releases stored that by default.
    pub(crate) fn billing_mode(&self) -> Result<&'static str> {
        if self.billing_mode == Some(PAY_PER_REQUEST) {
            return Ok(PAY_PER_REQUEST);
        }
        if self.provisioned_throughput.is_some() {
            return Ok(PROVISIONED);
        }
        let gsis: Vec<GlobalSecondaryIndex> = parsed(self.gsi_definitions)?.unwrap_or_default();
        let index_throughputs = gsis
            .iter()
            .filter_map(|g| g.provisioned_throughput.as_ref());
        Ok(
            if create_table::defaults_to_on_demand(false, false, index_throughputs) {
                PAY_PER_REQUEST
            } else {
                PROVISIONED
            },
        )
    }
}

fn parsed<T: serde::de::DeserializeOwned>(json: Option<&str>) -> Result<Option<T>> {
    json.map(serde_json::from_str)
        .transpose()
        .map_err(|e| DynoxideError::InternalServerError(format!("stored schema: {e}")))
}

/// The refusal of an index override naming an index the source doesn't
/// have. DynamoDB's documentation says the indexes given must match the
/// source's; its wording for one that doesn't was not captured.
fn not_the_sources(member: &str, index: &str) -> DynoxideError {
    DynoxideError::ValidationException(format!(
        "One or more parameter values were invalid: {member} names an index the source \
         doesn't have: {index}"
    ))
}

/// The refusal of a global or local secondary index override that names one
/// of the source's indexes but gives it another projection. Captured for a
/// global secondary index on DynamoDB in eu-west-2 and us-west-2 on 3
/// December 2026; a local secondary index is refused alike by inference.
fn index_not_in_source(index: &str) -> DynoxideError {
    DynoxideError::ValidationException(format!(
        "Invalid Request: Index {index} does not match a secondary index that existed in the \
         source table and cannot be created during the restore operation"
    ))
}

/// The refusal of a vector index override that names one of the source's
/// vector indexes but gives it another structure. DynamoDB's documentation
/// says the indexes given must match the source's; its wording for one that
/// doesn't was not captured.
fn not_as_the_sources(member: &str, index: &str, what: &str) -> DynoxideError {
    DynoxideError::ValidationException(format!(
        "One or more parameter values were invalid: {member} gives index {index} another \
         {what} than the source's"
    ))
}

/// Whether two projections are the same: the same type, `ALL` when none is
/// given, and the same non-key attributes in any order.
fn same_projection(a: &Projection, b: &Projection) -> bool {
    let kind = |p: &Projection| p.projection_type.clone().unwrap_or(ProjectionType::ALL);
    let attributes = |p: &Projection| {
        let mut names = p.non_key_attributes.clone().unwrap_or_default();
        names.sort();
        names.dedup();
        names
    };
    kind(a) == kind(b) && attributes(a) == attributes(b)
}

/// The indexes an override keeps, each built as the source's index of its
/// name is, with `settings` taking what the override may change from the
/// override's entry. `refusal` is the refusal of an entry that changes what
/// the override may not, if it does. An empty list keeps none.
fn kept<T: Clone>(
    member: &str,
    overriding: &[T],
    source: &[T],
    name_of: impl Fn(&T) -> &str,
    refusal: impl Fn(&T, &T) -> Option<DynoxideError>,
    settings: impl Fn(&T, &mut T),
) -> Result<Option<Vec<T>>> {
    let mut kept = Vec::with_capacity(overriding.len());
    for given in overriding {
        let name = name_of(given);
        let Some(index) = source.iter().find(|i| name_of(i) == name) else {
            return Err(not_the_sources(member, name));
        };
        if let Some(refused) = refusal(given, index) {
            return Err(refused);
        }
        let mut index = index.clone();
        settings(given, &mut index);
        kept.push(index);
    }
    Ok((!kept.is_empty()).then_some(kept))
}

/// The CreateTable request for the table a restore of `source` to `target`
/// makes, with `overrides` applied and checked as CreateTable checks a
/// request.
///
/// Captured on DynamoDB in eu-west-2 and us-west-2 on 3 December 2026, for a
/// global secondary index override: an entry naming one of the source's
/// indexes with another key schema is accepted and the index is built on the
/// entry's key schema; one with another projection is refused with
/// "Invalid Request: Index <name> does not match a secondary index that
/// existed in the source table and cannot be created during the restore
/// operation"; and one changing only the provisioned throughput is applied.
/// A local secondary index override follows the same rule by inference.
///
/// Following DynamoDB's documentation, not a capture: each override replaces
/// the source's setting; an index override lists the indexes kept, each one
/// of the source's, and an empty list keeps none; a vector index keeps its
/// structure (attribute, search schema, dimensions, distance function and
/// projection), since one built to another would start without the source's
/// vectors, which is inference; a table switched to on demand drops its
/// throughputs, and one switched to provisioned takes its throughputs from
/// the overrides; `SSESpecificationOverride` is accepted and ignored, as
/// encryption settings are everywhere. The key attributes of an index an
/// override rebuilds are checked as CreateTable checks them.
///
/// The table is checked as CreateTable checks a request whether or not an
/// override is given, so a source CreateTable would refuse, such as a
/// provisioned table with units on its indexes but none of its own, is
/// refused in CreateTable's words until an override makes it whole.
pub(crate) fn restored_request(
    target: &str,
    source: &SourceSchema<'_>,
    overrides: &RestoreOverrides,
) -> Result<CreateTableRequest> {
    let gsis: Option<Vec<GlobalSecondaryIndex>> = parsed(source.gsi_definitions)?;
    let lsis: Option<Vec<LocalSecondaryIndex>> = parsed(source.lsi_definitions)?;
    let vectors: Option<Vec<VectorIndex>> = parsed(source.vector_index_definitions)?;
    let billing_mode = match overrides.billing_mode.as_deref() {
        Some(mode) => mode.to_string(),
        None => source.billing_mode()?.to_string(),
    };
    let provisioned = billing_mode == PROVISIONED;
    let mut request = CreateTableRequest {
        table_name: target.to_string(),
        key_schema: parsed(Some(source.key_schema))?.unwrap_or_default(),
        attribute_definitions: parsed(Some(source.attribute_definitions))?.unwrap_or_default(),
        local_secondary_indexes: lsis.clone(),
        vector_indexes: vectors.clone(),
        provisioned_throughput: if provisioned {
            parsed::<ProvisionedThroughput>(source.provisioned_throughput)?
        } else {
            None
        },
        on_demand_throughput: if provisioned {
            None
        } else {
            parsed(source.on_demand_throughput)?
        },
        global_secondary_indexes: gsis.clone().map(|mut gsis| {
            if !provisioned {
                for gsi in &mut gsis {
                    gsi.provisioned_throughput = None;
                }
            }
            gsis
        }),
        billing_mode: Some(billing_mode),
        ..Default::default()
    };
    if let Some(ref kept_gsis) = overrides.global_secondary_indexes {
        request.global_secondary_indexes = kept(
            "GlobalSecondaryIndexOverride",
            kept_gsis,
            &gsis.unwrap_or_default(),
            |g| &g.index_name,
            |given, source| {
                (!same_projection(&given.projection, &source.projection))
                    .then(|| index_not_in_source(&given.index_name))
            },
            |given, kept| {
                kept.key_schema = given.key_schema.clone();
                kept.provisioned_throughput = given.provisioned_throughput.clone();
            },
        )?;
    }
    if let Some(ref kept_lsis) = overrides.local_secondary_indexes {
        request.local_secondary_indexes = kept(
            "LocalSecondaryIndexOverride",
            kept_lsis,
            &lsis.unwrap_or_default(),
            |l| &l.index_name,
            |given, source| {
                (!same_projection(&given.projection, &source.projection))
                    .then(|| index_not_in_source(&given.index_name))
            },
            |given, kept| kept.key_schema = given.key_schema.clone(),
        )?;
    }
    if let Some(ref kept_vectors) = overrides.vector_indexes {
        request.vector_indexes = kept(
            "VectorIndexOverride",
            kept_vectors,
            &vectors.unwrap_or_default(),
            |v| &v.index_name,
            |given, source| {
                let what = if given.vector_attribute != source.vector_attribute {
                    "vector attribute"
                } else if given.search_schema.as_deref().unwrap_or_default()
                    != source.search_schema.as_deref().unwrap_or_default()
                {
                    "search schema"
                } else if given.dimensions != source.dimensions {
                    "dimensions"
                } else if given.distance_function != source.distance_function {
                    "distance function"
                } else if !same_projection(&given.projection, &source.projection) {
                    "projection"
                } else {
                    return None;
                };
                Some(not_as_the_sources(
                    "VectorIndexOverride",
                    &given.index_name,
                    what,
                ))
            },
            |_, _| {},
        )?;
    }
    if let Some(ref throughput) = overrides.provisioned_throughput {
        request.provisioned_throughput = Some(throughput.clone());
    }
    if let Some(ref throughput) = overrides.on_demand_throughput {
        request.on_demand_throughput = Some(throughput.clone());
    }
    keep_used_definitions(&mut request);
    create_table::check_request(&mut request)?;
    create_table::validate_added_checks(&request)?;
    Ok(request)
}

/// Drop the attribute definitions only an index the overrides left out used,
/// so that leaving one out doesn't leave a definition CreateTable refuses as
/// unused. A definition an index the overrides name uses but the source
/// doesn't define is left for CreateTable's checks to refuse.
fn keep_used_definitions(request: &mut CreateTableRequest) {
    let mut used: Vec<&str> = request
        .key_schema
        .iter()
        .map(|k| k.attribute_name.as_str())
        .collect();
    for gsi in request.global_secondary_indexes.iter().flatten() {
        used.extend(gsi.key_schema.iter().map(|k| k.attribute_name.as_str()));
    }
    for lsi in request.local_secondary_indexes.iter().flatten() {
        used.extend(lsi.key_schema.iter().map(|k| k.attribute_name.as_str()));
    }
    for vector in request.vector_indexes.iter().flatten() {
        used.extend(
            vector
                .search_schema
                .iter()
                .flatten()
                .map(|e| e.attribute_name.as_str()),
        );
    }
    let used: std::collections::HashSet<String> = used.into_iter().map(str::to_string).collect();
    request
        .attribute_definitions
        .retain(|d| used.contains(&d.attribute_name));
}

/// Create the table `request` describes, inside the restore's write
/// transaction, with no stream, tags, table class, encryption settings or
/// deletion protection. Returns its metadata as stored.
pub(crate) async fn create_restored<S: StorageBackend>(
    storage: &S,
    request: &CreateTableRequest,
) -> Result<TableMetadata> {
    let schema = create_table::stored_schema(request)?;
    let now = storage.clock().now_unix_secs() as i64;
    create_table::create_in_transaction(
        storage,
        &NewTable {
            metadata: CreateTableMetadata {
                table_name: &request.table_name,
                key_schema: &schema.key_schema,
                attribute_definitions: &schema.attribute_definitions,
                gsi_definitions: schema.gsi_definitions.as_deref(),
                lsi_definitions: schema.lsi_definitions.as_deref(),
                provisioned_throughput: schema.provisioned_throughput.as_deref(),
                created_at: now,
                sse_specification: None,
                table_class: None,
                deletion_protection_enabled: false,
                billing_mode: request.billing_mode.as_deref(),
                on_demand_throughput: schema.on_demand_throughput.as_deref(),
                vector_index_definitions: schema.vector_index_definitions.as_deref(),
            },
            indexes: create_table::named_indexes(request),
            stream_view_type: None,
            tags: None,
        },
    )
    .await
}

/// Size the items `meta`'s data table holds as its own vector indexes bill
/// them, then build each of its indexes from them, as an index added to a
/// table with items is built.
///
/// An item's billed size depends on the table's vector indexes, and the
/// sizes a restore copies were worked out for the source's indexes: those
/// of a backup's table when it was taken, or, for an item put back from the
/// journal, the source's when it was written. A restore that leaves out a
/// vector index, or a source whose indexes changed since, would otherwise
/// keep sizes another index set billed.
pub(crate) async fn settle_items<S: StorageBackend>(
    storage: &S,
    meta: &TableMetadata,
) -> Result<()> {
    let data = meta.data_table();
    super::vector_index::recompute_billed_sizes(
        storage,
        data,
        &super::vector_index::parse_vector_defs(meta)?,
    )
    .await?;
    let key_schema = super::helpers::parse_key_schema(meta)?;
    // An item whose key attribute for an index has another type than the one
    // the table defines is left out of that index, as an index added to a
    // table with items leaves it out. The source can hold such items under an
    // index added after them, and an override can key an index on an
    // attribute some items hold with another type.
    let attr_defs = super::vector_index::parse_attr_defs(meta)?;
    for def in super::gsi::parse_gsi_defs(meta)? {
        let def = def.checking_key_types(&attr_defs);
        let into = meta.index_table(IndexKind::Gsi, &def.index_name)?;
        super::gsi::backfill_gsi_into(storage, data, &key_schema, &def, &into).await?;
    }
    for def in super::lsi::parse_lsi_defs(meta)? {
        let def = def.checking_key_types(&attr_defs);
        let into = meta.index_table(IndexKind::Lsi, &def.index_name)?;
        super::lsi::backfill_lsi_into(storage, data, &key_schema, &def, &into).await?;
    }
    let vectors = super::vector_index::parse_vector_defs(meta)?;
    if !vectors.is_empty() {
        for def in &vectors {
            let into = meta.index_table(IndexKind::Vector, &def.index_name)?;
            super::update_table::backfill_vector_index(
                storage,
                data,
                &key_schema,
                def,
                &attr_defs,
                &into,
            )
            .await?;
        }
    }
    Ok(())
}

/// The description a restore answers with: the table it has just made,
/// `CREATING` with each of its global secondary and vector indexes, and its
/// restore in progress.
pub(crate) fn in_progress_description(
    meta: &TableMetadata,
    restored: &Restored,
) -> super::TableDescription {
    let mut desc = super::build_table_description(
        meta,
        Some(0),
        Some(0),
        &super::vector_lifecycle::VectorIndexPhases::default(),
        &PendingOn::default(),
        &super::setting_changes::SettingChanges::default(),
    );
    desc.table_status = "CREATING".to_string();
    for gsi in desc.global_secondary_indexes.iter_mut().flatten() {
        gsi.index_status = "CREATING".to_string();
    }
    for vix in desc.vector_indexes.iter_mut().flatten() {
        vix.index_status = "CREATING".to_string();
    }
    desc.restore_summary = Some(restored.summary(true));
    desc
}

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

    const KEY: &str = r#"[{"AttributeName":"pk","KeyType":"HASH"}]"#;
    const DEFS: &str = r#"[{"AttributeName":"pk","AttributeType":"S"}]"#;

    fn schema<'a>(
        billing_mode: Option<&'a str>,
        throughput: Option<&'a str>,
        gsis: Option<&'a str>,
    ) -> SourceSchema<'a> {
        SourceSchema {
            key_schema: KEY,
            attribute_definitions: DEFS,
            gsi_definitions: gsis,
            lsi_definitions: None,
            vector_index_definitions: None,
            billing_mode,
            provisioned_throughput: throughput,
            on_demand_throughput: None,
        }
    }

    /// A table a release from before CreateTable required a billing mode or
    /// a throughput made stores PROVISIONED and no throughput. It is restored
    /// on demand, by the rule schema files and the MCP tool apply, not as a
    /// provisioned table with no throughput.
    #[test]
    fn a_source_with_no_throughput_is_restored_on_demand() {
        let gsi_with_no_units = r#"[{"IndexName":"g","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"},"ProvisionedThroughput":{"ReadCapacityUnits":0,"WriteCapacityUnits":0}}]"#;
        for source in [
            schema(None, None, None),
            schema(Some("PROVISIONED"), None, None),
            schema(Some("PROVISIONED"), None, Some(gsi_with_no_units)),
        ] {
            assert_eq!(source.billing_mode().unwrap(), "PAY_PER_REQUEST");
            let request = restored_request("copy", &source, &RestoreOverrides::default()).unwrap();
            assert_eq!(request.billing_mode.as_deref(), Some("PAY_PER_REQUEST"));
            assert_eq!(request.provisioned_throughput, None);
            for gsi in request.global_secondary_indexes.iter().flatten() {
                assert_eq!(gsi.provisioned_throughput, None);
            }
        }
        let units = r#"{"ReadCapacityUnits":1,"WriteCapacityUnits":2}"#;
        assert_eq!(
            schema(Some("PROVISIONED"), Some(units), None)
                .billing_mode()
                .unwrap(),
            "PROVISIONED"
        );
        assert_eq!(
            schema(Some("PAY_PER_REQUEST"), None, None)
                .billing_mode()
                .unwrap(),
            "PAY_PER_REQUEST"
        );
    }

    /// A provisioned source with units on an index but none of its own,
    /// which CreateTable refuses, is refused in CreateTable's words when no
    /// override is given, and restored once an override gives the table a
    /// throughput or makes it on demand.
    #[test]
    fn a_source_createtable_would_refuse_is_refused_until_an_override_mends_it() {
        let gsi_with_units = r#"[{"IndexName":"byKey","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"},"ProvisionedThroughput":{"ReadCapacityUnits":1,"WriteCapacityUnits":1}}]"#;
        let source = schema(Some("PROVISIONED"), None, Some(gsi_with_units));
        let db = Database::memory().unwrap();
        let expected = db
            .create_table(
                serde_json::from_value(json!({
                    "TableName": "copy",
                    "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                    "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                    "BillingMode": "PROVISIONED",
                    "GlobalSecondaryIndexes": serde_json::from_str::<serde_json::Value>(
                        gsi_with_units
                    )
                    .unwrap()
                }))
                .unwrap(),
            )
            .unwrap_err();
        let refused = restored_request("copy", &source, &RestoreOverrides::default()).unwrap_err();
        assert!(
            matches!(refused, DynoxideError::ValidationException(_)),
            "{refused:?}"
        );
        assert_eq!(refused.to_string(), expected.to_string());

        let with_units = RestoreOverrides {
            provisioned_throughput: Some(ProvisionedThroughput {
                read_capacity_units: Some(2),
                write_capacity_units: Some(3),
            }),
            ..Default::default()
        };
        let request = restored_request("copy", &source, &with_units).unwrap();
        assert_eq!(request.billing_mode.as_deref(), Some("PROVISIONED"));
        let on_demand = RestoreOverrides {
            billing_mode: Some("PAY_PER_REQUEST".to_string()),
            ..Default::default()
        };
        let request = restored_request("copy", &source, &on_demand).unwrap();
        assert_eq!(request.billing_mode.as_deref(), Some("PAY_PER_REQUEST"));
    }

    /// A restore that leaves out the backup's vector index sizes each item
    /// as a table without the index does, not as the backup's table billed
    /// it.
    #[test]
    fn a_restore_without_the_vector_index_sizes_items_without_it() {
        let db = Database::memory().unwrap();
        let vector_table = |name: &str, with_index: bool| {
            let mut table = json!({
                "TableName": name,
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "BillingMode": "PAY_PER_REQUEST"
            });
            if with_index {
                table["VectorIndexes"] = json!([{
                    "IndexName": "cosine",
                    "VectorAttribute": {"AttributeName": "embedding"},
                    "Dimensions": 3,
                    "DistanceFunction": "COSINE",
                    "Projection": {"ProjectionType": "ALL"}
                }]);
            }
            db.create_table(serde_json::from_value(table).unwrap())
                .unwrap();
            db.put_item(
                serde_json::from_value(json!({
                    "TableName": name,
                    "Item": {
                        "pk": {"S": "a"},
                        "embedding": {"L": [
                            {"N": "0.123456789012345"},
                            {"N": "0.223456789012345"},
                            {"N": "0.323456789012345"}
                        ]}
                    }
                }))
                .unwrap(),
            )
            .unwrap();
        };
        vector_table("source", true);
        vector_table("plain", false);
        let backup = db
            .create_backup(
                serde_json::from_value(json!({"TableName": "source", "BackupName": "nightly"}))
                    .unwrap(),
            )
            .unwrap();
        db.restore_table_from_backup(
            serde_json::from_value(json!({
                "TargetTableName": "copy",
                "BackupArn": backup.backup_details.backup_arn,
                "VectorIndexOverride": []
            }))
            .unwrap(),
        )
        .unwrap();
        let sized = |name: &str| {
            let table = describe(&db, name);
            (table.table_size_bytes, table.item_count)
        };
        assert_ne!(sized("source"), sized("plain"), "the sizes must differ");
        assert_eq!(sized("copy"), sized("plain"));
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
