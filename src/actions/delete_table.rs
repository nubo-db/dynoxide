use crate::actions::setting_changes::SettingChanges;
use crate::actions::vector_lifecycle::VectorIndexLifecycle;
use crate::actions::{TableDescription, build_table_description};
use crate::errors::{DynoxideError, Result};
use crate::storage_backend::{IndexKind, StorageBackend};
use serde::{Deserialize, Serialize};

/// Internal deserialization struct for detecting missing TableName.
#[derive(Debug, Default, Deserialize)]
struct DeleteTableRequestRaw {
    #[serde(rename = "TableName", default)]
    table_name: Option<String>,
}

#[derive(Debug, Default)]
pub struct DeleteTableRequest {
    pub table_name: String,
}

impl<'de> serde::Deserialize<'de> for DeleteTableRequest {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let raw = DeleteTableRequestRaw::deserialize(deserializer)?;

        if raw.table_name.is_none() {
            return Err(serde::de::Error::custom(
                "VALIDATION:The parameter 'TableName' is required but was not present in the request",
            ));
        }
        let table_name = raw.table_name.unwrap();

        // The length in UTF-16 units, then the pattern, both listed in the
        // envelope; an empty name gets a bare sentence.
        if let Some(msg) = crate::validation::control_table_name_rejection(&table_name) {
            return Err(serde::de::Error::custom(format!("VALIDATION:{msg}")));
        }

        Ok(DeleteTableRequest { table_name })
    }
}

/// What DeleteTable answers. The description is of a table that is going,
/// and carries less than DescribeTable's: no key schema, attribute
/// definitions, creation time or indexes. Those fields are empty or `None`
/// here, and `KeySchema` and `AttributeDefinitions`, which a description
/// otherwise always has, are left out of the serialised answer.
#[derive(Debug, Default, Serialize)]
pub struct DeleteTableResponse {
    #[serde(
        rename = "TableDescription",
        serialize_with = "serialize_deleted_table"
    )]
    pub table_description: TableDescription,
}

/// What DynamoDB says to a change asked of a table that is still being
/// created (eu-west-2, 29 November 2026), for `DeleteTable` and `UpdateTable`.
pub(crate) fn table_is_being_created(table_name: &str) -> String {
    format!(
        "Attempt to change a resource which is still in use: Table is being created: {table_name}"
    )
}

/// Serialise the description of a deleted table without the two members that
/// a [`TableDescription`] can't leave out by itself.
fn serialize_deleted_table<S: serde::Serializer>(
    description: &TableDescription,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    let mut value = serde_json::to_value(description).map_err(serde::ser::Error::custom)?;
    if let Some(members) = value.as_object_mut() {
        members.remove("KeySchema");
        members.remove("AttributeDefinitions");
    }
    value.serialize(serializer)
}

/// Refuse to delete a table with deletion protection on.
fn refuse_if_protected(meta: &crate::storage::TableMetadata) -> Result<()> {
    if meta.deletion_protection_enabled {
        return Err(DynoxideError::ValidationException(
            "Resource cannot be deleted as it is currently protected against deletion. \
             Disable deletion protection first."
                .to_string(),
        ));
    }
    Ok(())
}

pub async fn execute<S: StorageBackend>(
    storage: &S,
    request: DeleteTableRequest,
    lifecycle: &VectorIndexLifecycle,
) -> Result<DeleteTableResponse> {
    // A table named by its ARN is worked on by its bare name from here, and
    // described by that name in the answer.
    let mut request = request;
    crate::table_arn::resolve(&mut request.table_name, crate::table_arn::Plane::Control)?;
    // Validate table name format before checking existence (DynamoDB validates input first)
    crate::validation::validate_control_table_name(&request.table_name)?;

    // The table as this process has it, for the strict timing checks below.
    // The delete itself reads the row again under the write lock.
    let found = storage.get_table_metadata(&request.table_name).await?;

    // With strict timing on, a table that has been deleted keeps its name,
    // as DELETING, until it has been described twice, and a second delete of
    // it is refused (eu-west-2, 29 November 2026). Asked only when no table
    // is found: the table itself went with the first delete, and a table of
    // the name that is there, made since by another engine on the same file,
    // is deleted as any other is. The eighth delete after the first finds the
    // name let go, so a client that sends the delete again until it is told
    // the table is not there gets that answer.
    if found.is_none() && super::pending_changes::count_delete_of_deleted(&request.table_name) {
        return Err(DynoxideError::ResourceInUseException(format!(
            "Attempt to change a resource which is still in use: Table is being deleted: {}",
            request.table_name
        )));
    }
    // Counted against anything else pending on the table, so a delete sent
    // again after a refusal for a table or an index being created gets
    // through in the end. A table found lets go of a deleted one's name.
    let pending = super::pending_changes::request_about(&request.table_name, found.as_ref());

    // Every check and every drop runs in one write transaction, against the
    // row read from `_tables` under the write lock rather than from this
    // process's cache: another process sharing the file can have deleted the
    // table, created it again under other names, changed its indexes or
    // turned on deletion protection since this process cached it. The table
    // deleted is the one the name holds now, and a failure part way leaves it
    // as it was.
    let (current, vector_phases, changes) =
        super::helpers::with_write_transaction(storage, async {
            let current =
                super::helpers::require_current_table(storage, &request.table_name).await?;
            refuse_if_protected(&current)?;

            // A table cannot be dropped underneath an index that is still being
            // created, and it refuses for as long as the index is creating. Sits
            // after the deletion protection check so a protected table still
            // answers its own message first. Only indexes the table still defines are
            // considered, so a stale entry for one that has gone cannot refuse a
            // delete.
            //
            // Definitions that will not parse read as no indexes, the way every
            // other reader of this column treats them: build_table_description
            // reports none, and the drop loop below has always skipped them. A
            // table whose metadata has become unreadable should stay deletable
            // rather than be pinned by a guard nothing can now satisfy.
            //
            // A table that is itself still being created is refused first, in the
            // words DynamoDB gave (eu-west-2, 29 November 2026). Only with strict
            // timing on is a table ever in that state. Where this refusal sits
            // beside the deletion protection one was not captured.
            if pending.creating() {
                return Err(DynoxideError::ResourceInUseException(
                    table_is_being_created(&request.table_name),
                ));
            }
            // So is a table whose provisioned throughput is still being changed,
            // and the table stays UPDATING (eu-west-2 and us-west-2, 30 November
            // 2026). The delete counted against the change above, so one sent
            // again gets through in the end.
            if pending.table() {
                return Err(DynoxideError::ResourceInUseException(format!(
                    "Attempt to change a resource which is still in use: Table: {} is in the \
                 process of being updated.",
                    request.table_name
                )));
            }
            let vector_indexes: Vec<crate::types::VectorIndex> = current
                .vector_index_definitions
                .as_ref()
                .and_then(|json| serde_json::from_str(json).ok())
                .unwrap_or_default();
            let vector_phases = lifecycle.phases_of(
                storage,
                &request.table_name,
                vector_indexes.iter().map(|v| v.index_name.as_str()),
            );
            // A global secondary index being created holds the table the same
            // way, with the same words (us-west-2, 29 November 2026). Its window
            // ends at the second DescribeTable of the table or the eighth other
            // request about it, so a caller that sends the delete again without
            // describing gets through in the end, as it would once DynamoDB's
            // build finished. The same care is taken over definitions that have
            // gone or will not parse.
            let a_gsi_is_being_created = current
                .gsi_definitions
                .as_ref()
                .and_then(|json| {
                    serde_json::from_str::<Vec<crate::types::GlobalSecondaryIndex>>(json).ok()
                })
                .unwrap_or_default()
                .iter()
                .any(|gsi| pending.index(&gsi.index_name));
            if vector_phases.any_creating() || a_gsi_is_being_created {
                return Err(DynoxideError::ResourceInUseException(
                    "Attempt to change a resource which is still in use: Cannot delete table \
                 while indexes are being created, updated, or deleted."
                        .to_string(),
                ));
            }

            // Drop every table the row records, then the row. Each drop allows
            // for a table that isn't there, as one an interrupted create in an
            // earlier release can have left without its tables. An index whose
            // definition can't be read, or whose stored name is missing, is
            // skipped rather than dropped under the name an earlier release gave
            // it, which may belong to another table; skipping it keeps a damaged
            // row deletable.
            let gsis = super::gsi::parse_gsi_defs(&current).unwrap_or_default();
            for gsi in gsis {
                if let Ok(index) = current.index_table(IndexKind::Gsi, &gsi.index_name) {
                    storage.drop_gsi_table(&index).await?;
                }
            }
            let lsis = super::lsi::parse_lsi_defs(&current).unwrap_or_default();
            for lsi in lsis {
                if let Ok(index) = current.index_table(IndexKind::Lsi, &lsi.index_name) {
                    storage.drop_lsi_table(&index).await?;
                }
            }
            let vixs = super::vector_index::parse_vector_defs(&current).unwrap_or_default();
            for vix in vixs {
                if let Ok(index) = current.index_table(IndexKind::Vector, &vix.index_name) {
                    storage.drop_vector_table(&index).await?;
                }
            }
            storage.drop_data_table(current.data_table()).await?;
            // A table's streams outlive it, as DynamoDB's do (eu-west-2, 26
            // November 2026): the one it has enabled ends here, and each is still
            // described, as DISABLED, listed and read. Ending it and removing the
            // table's row commit together, after every drop has succeeded. A
            // table created again under the name starts a new stream after the
            // last record of this one.
            storage.close_stream(&request.table_name).await?;
            // Read before the table goes, for the description below.
            let changes = SettingChanges::load(storage, &current).await?;
            storage.delete_table_metadata(&request.table_name).await?;
            // The table's records (its setting changes, contributor insights,
            // resource policies, restore summary and recovery setting) and its
            // restore journal go with it, in the same transaction, so a delete
            // that fails part way leaves the table with them. The journal's
            // triggers went with the data table. Its backups are kept, as
            // DynamoDB keeps them.
            super::table_records::forget_table(storage, &request.table_name).await?;
            storage
                .stop_journal(None, &super::table_id_of(&current))
                .await?;
            Ok((current, vector_phases, changes))
        })
        .await?;

    // Forgotten once the table has gone, and not before: a delete that failed
    // has left the table as it was, with whatever was pending on it. What is
    // still pending, an entry for an index that has since gone, goes with the
    // table, so a later table of this name starts with nothing pending.
    lifecycle.forget_table(&request.table_name);
    super::pending_changes::forget_table(&request.table_name);

    // Build response with DELETING status. The guard above ruled out an index
    // being created, so every phase in the set reports ACTIVE, and nothing is
    // pending on a table that has just been forgotten.
    let mut desc = build_table_description(
        &current,
        Some(0),
        Some(0),
        &vector_phases,
        &super::pending_changes::PendingOn::default(),
        &changes,
    );
    desc.table_status = "DELETING".to_string();
    // What DescribeTable reports while the name is held, with strict timing
    // on: the table as DescribeTable describes it, keys, indexes and creation
    // time included, but DELETING. Only DeleteTable's own answer was captured
    // without those members.
    let described = super::pending_changes::strict_timing().then(|| desc.clone());
    // DynamoDB describes the table it is deleting with its name, id, ARN and
    // status, zero counts, its throughput, its billing summary and
    // `DeletionProtectionEnabled`, and with none of the members cleared here.
    // That is what it answered for an on-demand table with a global and a
    // local secondary index (eu-west-2 and us-east-1, 9 October 2026), for
    // one that had a vector index as well (eu-west-2, filed 10 October 2026),
    // and for tables keyed on a hash key alone or with a range key, with a
    // local index, a global one or both, on demand and provisioned
    // (eu-west-2 and us-west-2, 30 November 2026). A provisioned table has
    // its own throughput and no billing summary, and a table with a stream
    // and the infrequent access class keeps `LatestStreamArn`,
    // `LatestStreamLabel`, `StreamSpecification` and `TableClassSummary`, as
    // DescribeTable reports them. Leaving the members out of a vector index's
    // table without the other indexes, and keeping the encryption and
    // on-demand throughput members, are extensions of those captures. An
    // on-demand table also keeps `TableThroughputModeSummary`: DeleteTable
    // and DescribeTable both answered it on 9 October 2026. The 30 November
    // answers were read through an SDK whose model has no such member, so
    // they say nothing about it.
    desc.key_schema = Vec::new();
    desc.attribute_definitions = Vec::new();
    desc.creation_date_time = None;
    desc.global_secondary_indexes = None;
    desc.local_secondary_indexes = None;
    desc.vector_indexes = None;

    // With strict timing on, the name stays held as DELETING, with the
    // description kept above, until it has been described twice, deleted
    // eight more times, or answered by any other request as a table that is
    // not there. Held only once the table has gone, so a delete that failed
    // leaves nothing held.
    if let Some(described) = described {
        super::pending_changes::hold_deleted_table(&request.table_name, &described);
    }

    Ok(DeleteTableResponse {
        table_description: desc,
    })
}
