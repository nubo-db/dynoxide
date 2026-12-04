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

/// How many tags a table can hold, and so how many different keys one
/// request can carry.
pub(crate) const MAX_TAGS: usize = 50;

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

    // A reserved or repeated key, and a request of more than 50, are refused
    // before the table is looked up: a table that doesn't exist gets these
    // refusals too (eu-west-2 and us-west-2, 30 November 2026).
    if let Some(fault) = tag_list_fault(&request.tags) {
        return Err(fault);
    }

    // With strict timing on, the request is served as on an active table,
    // so a table still being created is not reported CREATING again.
    crate::actions::pending_changes::served(table_name);

    // Verify table exists
    if !storage.table_exists(table_name).await? {
        return Err(DynoxideError::ResourceNotFoundException(format!(
            "Requested resource not found: ResourceArn: {arn} not found"
        )));
    }

    helpers::with_write_transaction(storage, async {
        // A stream has tags of its own: tagging a stream's ARN leaves its
        // table's tags as they were, and an ARN whose label none of the
        // table's streams has is refused (eu-west-2, 29 November 2026). The
        // stream's tags are counted and merged as a table's are, which was
        // not captured.
        if let Some((_, label)) = crate::streams::parse_stream_arn(arn) {
            let held = storage
                .table_streams(table_name)
                .await?
                .into_iter()
                .find(|stream| stream.label == label)
                .map(|stream| stream.tags)
                .ok_or_else(|| helpers::stream_arn_not_found(arn))?;
            if too_many_held(&held, &request.tags) {
                return Err(too_many_tags());
            }
            if !storage
                .set_stream_tags(table_name, label, &request.tags)
                .await?
            {
                return Err(helpers::stream_arn_not_found(arn));
            }
            return Ok(());
        }

        // A table holds at most 50 tags. A request that would take it past
        // that applies none of its tags, and one that overwrites keys the
        // table already holds is counted only for its new keys: a table
        // holding 30 refused 30 new keys and took 30 of which 10 it held, and
        // a table holding 50 refused one new key and took an overwrite
        // (eu-west-2 and us-west-2, 30 November 2026). Counted inside the
        // write transaction, so that another writer can't add tags between
        // the count and the write.
        let held = storage.get_tags(table_name).await?;
        if too_many_held(&held, &request.tags) {
            return Err(too_many_tags());
        }
        storage.set_tags(table_name, &request.tags).await?;
        Ok(())
    })
    .await?;

    Ok(TagResourceResponse {})
}

/// The refusal of a list of tags that holds a key with the reserved prefix,
/// the same key twice, or more than 50 keys, for TagResource and for
/// CreateTable's `Tags`, which DynamoDB refuses in the same words
/// (eu-west-2 and us-west-2, 30 November 2026).
///
/// The tags are read in the order they were sent, and the first that is
/// reserved or repeats an earlier key is the one reported: `[dup, dup,
/// aws:reserved]` is refused for `dup`, and `[dup, aws:reserved, dup]` and
/// `[aws:reserved, aws:reserved]` for the reserved key. Either comes ahead of
/// the count, so 51 different keys with one of them sent twice are refused for
/// the repeat. Only a list with neither fault is refused for its count.
pub(crate) fn tag_list_fault(tags: &[Tag]) -> Option<DynoxideError> {
    let mut seen = std::collections::BTreeSet::new();
    for tag in tags {
        if is_reserved_key(&tag.key) {
            return Some(DynoxideError::ValidationException(format!(
                "Tag Key cannot be prefixed with {RESERVED_KEY_PREFIX}, Key: {}",
                tag.key
            )));
        }
        if !seen.insert(tag.key.as_str()) {
            return Some(DynoxideError::ValidationException(format!(
                "Duplicate Tag Keys provided as input: Duplicate Tag Key found {}",
                tag.key
            )));
        }
    }
    (seen.len() > MAX_TAGS).then(too_many_tags)
}

/// Whether `held` and `new` together have more than 50 different keys.
fn too_many_held(held: &[Tag], new: &[Tag]) -> bool {
    let keys: std::collections::BTreeSet<&str> = (held.iter().chain(new))
        .map(|tag| tag.key.as_str())
        .collect();
    keys.len() > MAX_TAGS
}

/// The refusal of more tags than a table or stream can hold. `Storage`
/// refuses a merge past [`MAX_TAGS`] in the same words.
pub(crate) fn too_many_tags() -> DynoxideError {
    DynoxideError::ValidationException(
        "Number of Tags exceed the current limit for the provided ResourceArn".to_string(),
    )
}

/// Whether `key` starts with the prefix DynamoDB keeps for its own tags, in
/// any case: `AWS:reserved` was refused as `aws:reserved` was, with the key
/// named as sent (eu-west-2 and us-west-2, 30 November 2026).
fn is_reserved_key(key: &str) -> bool {
    key.get(..RESERVED_KEY_PREFIX.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(RESERVED_KEY_PREFIX))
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
