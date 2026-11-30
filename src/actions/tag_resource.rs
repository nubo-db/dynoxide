use crate::actions::helpers;
use crate::errors::{DynoxideError, Result};
use crate::storage_backend::StorageBackend;
use crate::types::Tag;
use serde::{Deserialize, Serialize};

#[derive(Debug, Default, Deserialize)]
pub struct TagResourceRequest {
    #[serde(rename = "ResourceArn", default)]
    pub resource_arn: Option<String>,
    #[serde(rename = "Tags", default)]
    pub tags: Vec<Tag>,
}

#[derive(Debug, Default, Serialize)]
pub struct TagResourceResponse {}

/// How many tags one TagResource request can carry.
const MAX_TAGS_PER_REQUEST: usize = 50;

/// The prefix DynamoDB keeps for tags of its own.
const RESERVED_KEY_PREFIX: &str = "aws:";

pub async fn execute<S: StorageBackend>(
    storage: &S,
    request: TagResourceRequest,
) -> Result<TagResourceResponse> {
    let arn = request.resource_arn.as_deref().unwrap_or("");
    if arn.is_empty() {
        return Err(DynoxideError::ValidationException(
            "Invalid TableArn".to_string(),
        ));
    }
    let table_name = helpers::parse_table_name_from_arn(arn)?;

    // Validate tags before checking table existence (DynamoDB validates input first)
    if request.tags.is_empty() {
        return Err(DynoxideError::ValidationException(
            "Atleast one Tag needs to be provided as Input.".to_string(),
        ));
    }
    // One request carries at most 50 tags, and one over the limit applies
    // none of them (eu-west-2, 29 November 2026). The limit on what a table
    // holds once the tags are merged is the backend's.
    if request.tags.len() > MAX_TAGS_PER_REQUEST {
        return Err(DynoxideError::ValidationException(
            "Number of Tags exceed the current limit for the provided ResourceArn".to_string(),
        ));
    }
    for tag in &request.tags {
        validate_tag(tag)?;
    }

    // With strict timing on, the request is served as on an active table,
    // so a table still being created is not reported CREATING again.
    crate::actions::pending_changes::served(table_name);

    // Verify table exists
    if !storage.table_exists(table_name).await? {
        return Err(DynoxideError::ResourceNotFoundException(format!(
            "Requested resource not found: ResourcArn: {arn} not found"
        )));
    }

    // A stream has tags of its own: tagging a stream's ARN leaves its
    // table's tags as they were, and an ARN whose label none of the table's
    // streams has is refused (eu-west-2, 29 November 2026). The stream's
    // tags are merged and limited as a table's are, which was not captured.
    if let Some((_, label)) = crate::streams::parse_stream_arn(arn) {
        if !storage
            .set_stream_tags(table_name, label, &request.tags)
            .await?
        {
            return Err(helpers::stream_arn_not_found(arn));
        }
        return Ok(TagResourceResponse {});
    }

    storage.set_tags(table_name, &request.tags).await?;

    Ok(TagResourceResponse {})
}

fn validate_tag(tag: &Tag) -> Result<()> {
    if tag.key.is_empty() || tag.key.len() > 128 {
        return Err(DynoxideError::ValidationException(
            "One or more parameter values were invalid: \
             Tag key must be between 1 and 128 characters"
                .to_string(),
        ));
    }
    // A key with the reserved prefix is refused with the key named, and the
    // request's other tags are not applied (eu-west-2, 29 November 2026).
    if tag.key.starts_with(RESERVED_KEY_PREFIX) {
        return Err(DynoxideError::ValidationException(format!(
            "Tag Key cannot be prefixed with {RESERVED_KEY_PREFIX}, Key: {}",
            tag.key
        )));
    }
    if tag.value.len() > 256 {
        return Err(DynoxideError::ValidationException(
            "One or more parameter values were invalid: \
             Tag value must be between 0 and 256 characters"
                .to_string(),
        ));
    }
    Ok(())
}
