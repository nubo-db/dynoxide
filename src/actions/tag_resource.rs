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

/// How many tags, counted by distinct key, one TagResource request can carry.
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

    // The two refusals below were each captured alone, on a table that
    // exists and with keys and values of ordinary length (eu-west-2,
    // 29 November 2026). Where a request also has a fault checked above, a
    // key or value of the wrong length or a table that doesn't exist,
    // DynamoDB's choice between the two wasn't captured, and the fault above
    // is the one reported, as it was before these two were checked at all.

    // One request carries at most 50 tags, and one over the limit applies
    // none of them: DynamoDB refused a request of 51 keys. Counting distinct
    // keys is by inference from that, so a request that repeats a key and
    // names 50 different ones is still taken, as it was before.
    let distinct_keys: std::collections::BTreeSet<&str> =
        request.tags.iter().map(|tag| tag.key.as_str()).collect();
    if distinct_keys.len() > MAX_TAGS_PER_REQUEST {
        return Err(DynoxideError::ValidationException(
            "Number of Tags exceed the current limit for the provided ResourceArn".to_string(),
        ));
    }

    helpers::with_write_transaction(storage, async {
        // A stream has tags of its own: tagging a stream's ARN leaves its
        // table's tags as they were, and an ARN whose label none of the
        // table's streams has is refused (eu-west-2, 29 November 2026). The
        // stream's tags are merged and limited as a table's are, which was
        // not captured.
        if let Some((_, label)) = crate::streams::parse_stream_arn(arn) {
            if !storage
                .set_stream_tags(table_name, label, &request.tags)
                .await?
            {
                return Err(helpers::stream_arn_not_found(arn));
            }
        } else {
            // The backend merges the tags into the table's and refuses a
            // table that would hold more than 50, as it always has.
            storage.set_tags(table_name, &request.tags).await?;
        }

        // A key with the reserved prefix is refused with the key named, and
        // the request's other tags are not applied: DynamoDB refused a
        // request whose first key was `aws:owner`. It is checked after the
        // merge, and the refusal rolls the merge back, so that a request the
        // backend refuses for the table's limit is still refused for that.
        // Whether DynamoDB reports this ahead of a request over the limit of
        // one request, and which of two reserved keys it names, weren't
        // captured: the count comes first here, and the first key in the
        // request's order is named.
        if let Some(reserved) = (request.tags.iter()).find(|tag| is_reserved_key(&tag.key)) {
            return Err(DynoxideError::ValidationException(format!(
                "Tag Key cannot be prefixed with {RESERVED_KEY_PREFIX}, Key: {}",
                reserved.key
            )));
        }
        Ok(())
    })
    .await?;

    Ok(TagResourceResponse {})
}

/// Whether `key` starts with the prefix DynamoDB keeps for its own tags. The
/// lower-case prefix is the one that was captured, and the match is exact:
/// `AWS:owner` is still taken.
fn is_reserved_key(key: &str) -> bool {
    key.starts_with(RESERVED_KEY_PREFIX)
}

fn validate_tag(tag: &Tag) -> Result<()> {
    if tag.key.is_empty() || tag.key.len() > 128 {
        return Err(DynoxideError::ValidationException(
            "One or more parameter values were invalid: \
             Tag key must be between 1 and 128 characters"
                .to_string(),
        ));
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
