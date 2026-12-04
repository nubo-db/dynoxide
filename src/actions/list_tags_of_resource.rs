use crate::actions::helpers;
use crate::errors::{DynoxideError, Result};
use crate::storage_backend::StorageBackend;
use crate::types::Tag;
use serde::{Deserialize, Serialize};

#[derive(Debug, Default, Deserialize)]
pub struct ListTagsOfResourceRequest {
    #[serde(rename = "ResourceArn", default)]
    pub resource_arn: Option<String>,
}

#[derive(Debug, Default, Serialize)]
pub struct ListTagsOfResourceResponse {
    #[serde(rename = "Tags")]
    pub tags: Vec<Tag>,
}

pub async fn execute<S: StorageBackend>(
    storage: &S,
    request: ListTagsOfResourceRequest,
) -> Result<ListTagsOfResourceResponse> {
    let arn = request.resource_arn.as_deref().unwrap_or("");
    if arn.is_empty() {
        return Err(DynoxideError::ValidationException(
            "Invalid TableArn".to_string(),
        ));
    }
    let table_name = helpers::parse_table_name_from_arn(arn)?;

    // With strict timing on, the request is served as on an active table,
    // so a table still being created is not reported CREATING again.
    crate::actions::pending_changes::served(table_name);

    // Verify table exists: real DynamoDB returns AccessDeniedException for non-existent ARNs
    if !storage.table_exists(table_name).await? {
        return Err(DynoxideError::AccessDeniedException(format!(
            "User: arn:aws:iam::000000000000:root is not authorized to perform: dynamodb:ListTagsOfResource on resource: {arn}"
        )));
    }

    // A stream's ARN lists the stream's own tags, not its table's, and an
    // ARN whose label none of the table's streams has is refused (eu-west-2,
    // 29 November 2026).
    if let Some((_, label)) = crate::streams::parse_stream_arn(arn) {
        let stream = storage
            .table_streams(table_name)
            .await?
            .into_iter()
            .find(|stream| stream.label == label)
            .ok_or_else(|| helpers::stream_arn_not_found(arn))?;
        return Ok(ListTagsOfResourceResponse { tags: stream.tags });
    }

    let tags = storage.get_tags(table_name).await?;

    Ok(ListTagsOfResourceResponse { tags })
}
