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

#[derive(Debug, Default, Serialize)]
pub struct DeleteTableResponse {
    #[serde(rename = "TableDescription")]
    pub table_description: TableDescription,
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
    // Validate table name format before checking existence (DynamoDB validates input first)
    crate::validation::validate_control_table_name(&request.table_name)?;

    // Get metadata before deletion (for the response)
    let meta = storage
        .get_table_metadata(&request.table_name)
        .await?
        .ok_or_else(|| {
            DynoxideError::ResourceNotFoundException(format!(
                "Requested resource not found: Table: {} not found",
                request.table_name
            ))
        })?;

    refuse_if_protected(&meta)?;

    // A table cannot be dropped underneath an index that is still being
    // created, and it refuses for as long as the index is creating rather than
    // for a fixed number of calls: the documented readiness pattern polls
    // DescribeTable an unbounded number of times. Sits after the deletion
    // protection check so a protected table still answers its own message
    // first. Only indexes the table still defines are considered, so a stale
    // entry for one that has gone cannot refuse a delete.
    //
    // Definitions that will not parse read as no indexes, the way every other
    // reader of this column treats them: build_table_description reports none,
    // and the drop loop below has always skipped them. A table whose metadata
    // has become unreadable should stay deletable rather than be pinned by a
    // guard nothing can now satisfy.
    let vector_indexes: Vec<crate::types::VectorIndex> = meta
        .vector_index_definitions
        .as_ref()
        .and_then(|json| serde_json::from_str(json).ok())
        .unwrap_or_default();
    let vector_phases = lifecycle.phases_of(
        storage,
        &request.table_name,
        vector_indexes.iter().map(|v| v.index_name.as_str()),
    );
    if vector_phases.any_creating() {
        return Err(DynoxideError::ResourceInUseException(
            "Attempt to change a resource which is still in use: Cannot delete table while \
             indexes are being created, updated, or deleted."
                .to_string(),
        ));
    }

    // Forget the entries here rather than after the drops below: the guard has
    // just proved every one of them has settled, so none can affect an answer,
    // and any of the drops can fail and return early. Left until the end, a
    // half-finished delete would leak an entry per attempt.
    lifecycle.forget_table(&request.table_name);

    // Drop every table the row records, then the row, in one transaction so a
    // failure part way leaves the table as it was. The row is read again from
    // `_tables` under the write lock, and the delete is refused unless it is
    // still the row checked above (see `require_unchanged_table`), so the
    // names dropped are the ones it holds now. Each
    // drop allows for a table that isn't there, as one an interrupted create
    // in an earlier release can have left without its tables. An index whose
    // definition can't be read, or whose stored name is missing, is skipped
    // rather than dropped under the name an earlier release gave it, which may
    // belong to another table; skipping it keeps a damaged row deletable.
    super::helpers::with_write_transaction(storage, async {
        let current = super::helpers::require_unchanged_table(storage, &meta).await?;
        // Another process may have turned deletion protection on since.
        refuse_if_protected(&current)?;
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
        storage.delete_table_metadata(&request.table_name).await?;
        Ok(())
    })
    .await?;

    // Build response with DELETING status. The guard above ruled out a creating
    // index, so every phase in the set reports ACTIVE.
    let mut desc = build_table_description(&meta, Some(0), Some(0), &vector_phases);
    desc.table_status = "DELETING".to_string();

    Ok(DeleteTableResponse {
        table_description: desc,
    })
}
