use crate::errors::{DynoxideError, Result};
use crate::storage_backend::StorageBackend;
use crate::streams;
use serde::{Deserialize, Serialize};

#[derive(Debug, Default, Deserialize)]
pub struct ListStreamsRequest {
    #[serde(rename = "TableName", default)]
    pub table_name: Option<String>,
    #[serde(rename = "ExclusiveStartStreamArn", default)]
    pub exclusive_start_stream_arn: Option<String>,
    #[serde(rename = "Limit", default)]
    pub limit: Option<usize>,
}

#[derive(Debug, Default, Serialize)]
pub struct ListStreamsResponse {
    #[serde(rename = "Streams")]
    pub streams: Vec<StreamSummary>,
    #[serde(
        rename = "LastEvaluatedStreamArn",
        skip_serializing_if = "Option::is_none"
    )]
    pub last_evaluated_stream_arn: Option<String>,
}

#[derive(Debug, Default, Serialize)]
pub struct StreamSummary {
    #[serde(rename = "StreamArn")]
    pub stream_arn: String,
    #[serde(rename = "TableName")]
    pub table_name: String,
    #[serde(rename = "StreamLabel")]
    pub stream_label: String,
}

/// The most streams one page of ListStreams holds.
const MAX_LIMIT: usize = 100;

pub async fn execute<S: StorageBackend>(
    storage: &S,
    request: ListStreamsRequest,
) -> Result<ListStreamsResponse> {
    // ListStreams filters on a table name and takes no ARN in its place. A
    // table's ARN, a stream's ARN, and an ARN for a missing table or another
    // account are each refused with this one sentence, whether or not the
    // table has a stream (captured eu-west-2 and us-west-2, 2026-11-30). The
    // ARN breaks the table-name pattern, and any name that breaks the rules
    // AWS's API reference gives for this TableName (3 to 255 characters from
    // `[a-zA-Z0-9_.-]`) gets the same answer; only ARNs were captured.
    if let Some(ref table_name) = request.table_name
        && !crate::validation::name_meets_the_table_name_rules(table_name)
    {
        return Err(DynoxideError::ValidationException(
            crate::validation::EMPTY_CONTROL_TABLE_NAME_REJECTION.to_string(),
        ));
    }

    // A page holds at most 100 streams, and a larger Limit is refused rather
    // than capped (eu-west-2, 29 November 2026).
    if request.limit.is_some_and(|limit| limit > MAX_LIMIT) {
        return Err(DynoxideError::ValidationException(format!(
            "One or more parameter values were invalid: Limit cannot be greater than the \
             maximum allowed size: {MAX_LIMIT}"
        )));
    }

    // With strict timing on, a request that names a table counts against
    // what is pending on it, as one more request about the table, and a
    // table that has been deleted and is still held as DELETING has its name
    // let go. The table is looked up only for that.
    if let Some(ref table_name) = request.table_name
        && crate::actions::pending_changes::strict_timing()
    {
        let table = storage.get_table_metadata(table_name).await?;
        crate::actions::pending_changes::request_about(table_name, table.as_ref());
    }

    // Every stream of every table name, a table's disabled streams beside
    // the one it has enabled, and a deleted table's streams too, newest first
    // within a table (eu-west-2, 26 and 29 November 2026). The order across
    // tables, which a single table's listing doesn't show, is Dynoxide's
    // choice: by table name. ExclusiveStartStreamArn and Limit walk this
    // order.
    let found = match request.table_name {
        Some(ref table_name) => storage.table_streams(table_name).await?,
        None => storage.all_streams().await?,
    };
    let mut summaries: Vec<StreamSummary> = found
        .into_iter()
        .map(|stream| StreamSummary {
            stream_arn: streams::stream_arn(&stream.table_name, &stream.label),
            table_name: stream.table_name,
            stream_label: stream.label,
        })
        .collect();

    // Apply ExclusiveStartStreamArn pagination
    if let Some(ref start_arn) = request.exclusive_start_stream_arn
        && let Some(pos) = summaries
            .iter()
            .position(|s| streams::same_stream(&s.stream_arn, start_arn))
    {
        summaries = summaries.split_off(pos + 1);
    }

    // Apply limit
    let last_arn = if let Some(limit) = request.limit {
        if summaries.len() > limit {
            summaries.truncate(limit);
            summaries.last().map(|s| s.stream_arn.clone())
        } else {
            None
        }
    } else {
        None
    };

    Ok(ListStreamsResponse {
        streams: summaries,
        last_evaluated_stream_arn: last_arn,
    })
}
