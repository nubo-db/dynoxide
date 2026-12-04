use crate::actions::helpers;
use crate::errors::{DynoxideError, Result};
use crate::storage_backend::StorageBackend;
use serde::{Deserialize, Serialize};

#[derive(Debug, Default, Deserialize)]
pub struct UntagResourceRequest {
    #[serde(rename = "ResourceArn", default)]
    pub resource_arn: Option<String>,
    #[serde(rename = "TagKeys", default)]
    pub tag_keys: Vec<String>,
}

#[derive(Debug, Default, Serialize)]
pub struct UntagResourceResponse {}

pub async fn execute<S: StorageBackend>(
    storage: &S,
    request: UntagResourceRequest,
) -> Result<UntagResourceResponse> {
    let arn = request.resource_arn.as_deref().unwrap_or("");
    if arn.is_empty() {
        return Err(DynoxideError::ValidationException(
            "Invalid TableArn".to_string(),
        ));
    }
    let table_name = helpers::parse_table_name_from_arn(arn)?;

    // Validate tag keys before checking table existence (DynamoDB validates input first)
    if request.tag_keys.is_empty() {
        return Err(DynoxideError::ValidationException(
            "Atleast one Tag Key needs to be provided as Input.".to_string(),
        ));
    }

    // With strict timing on, the request is served as on an active table,
    // so a table still being created is not reported CREATING again.
    crate::actions::pending_changes::served(table_name);

    // Verify table exists
    if !storage.table_exists(table_name).await? {
        return Err(DynoxideError::ResourceNotFoundException(
            "Requested resource not found".to_string(),
        ));
    }

    // A stream's ARN removes the stream's own tags and leaves its table's
    // (eu-west-2, 29 November 2026). An ARN whose label none of the table's
    // streams has was not captured for this operation. It is refused in the
    // words this operation already has for a table that doesn't exist, since
    // TagResource and ListTagsOfResource refuse such an ARN too.
    //
    // The tags are read and written back inside one write transaction, as
    // TagResource's are, so a tag another connection adds between the read
    // and the write isn't lost.
    helpers::with_write_transaction(storage, async {
        if let Some((_, label)) = crate::streams::parse_stream_arn(arn) {
            if !storage
                .remove_stream_tags(table_name, label, &request.tag_keys)
                .await?
            {
                return Err(DynoxideError::ResourceNotFoundException(
                    "Requested resource not found".to_string(),
                ));
            }
            return Ok(());
        }
        storage.remove_tags(table_name, &request.tag_keys).await?;
        Ok(())
    })
    .await?;

    Ok(UntagResourceResponse {})
}
