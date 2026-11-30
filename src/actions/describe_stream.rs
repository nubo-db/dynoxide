use crate::errors::{DynoxideError, Result};
use crate::storage_backend::StorageBackend;
use crate::streams;
use crate::types::KeySchemaElement;
use serde::{Deserialize, Serialize};

#[derive(Debug, Default, Deserialize)]
pub struct DescribeStreamRequest {
    #[serde(rename = "StreamArn")]
    pub stream_arn: String,
    #[serde(rename = "ExclusiveStartShardId", default)]
    pub exclusive_start_shard_id: Option<String>,
    #[serde(rename = "Limit", default)]
    pub limit: Option<usize>,
}

#[derive(Debug, Default, Serialize)]
pub struct DescribeStreamResponse {
    #[serde(rename = "StreamDescription")]
    pub stream_description: StreamDescription,
}

#[derive(Debug, Default, Serialize)]
pub struct StreamDescription {
    #[serde(rename = "StreamArn")]
    pub stream_arn: String,
    #[serde(rename = "StreamLabel")]
    pub stream_label: String,
    #[serde(rename = "StreamStatus")]
    pub stream_status: String,
    #[serde(rename = "StreamViewType")]
    pub stream_view_type: String,
    #[serde(rename = "TableName")]
    pub table_name: String,
    /// The key schema of the stream's table.
    #[serde(rename = "KeySchema")]
    pub key_schema: Vec<KeySchemaElement>,
    #[serde(rename = "Shards")]
    pub shards: Vec<Shard>,
    #[serde(rename = "CreationRequestDateTime")]
    pub creation_request_date_time: f64,
}

#[derive(Debug, Default, Serialize)]
pub struct Shard {
    #[serde(rename = "ShardId")]
    pub shard_id: String,
    #[serde(rename = "SequenceNumberRange")]
    pub sequence_number_range: SequenceNumberRange,
}

#[derive(Debug, Default, Serialize)]
pub struct SequenceNumberRange {
    #[serde(
        rename = "StartingSequenceNumber",
        skip_serializing_if = "Option::is_none"
    )]
    pub starting_sequence_number: Option<String>,
    #[serde(
        rename = "EndingSequenceNumber",
        skip_serializing_if = "Option::is_none"
    )]
    pub ending_sequence_number: Option<String>,
}

pub async fn execute<S: StorageBackend>(
    storage: &S,
    request: DescribeStreamRequest,
) -> Result<DescribeStreamResponse> {
    // A stream ARN that names no stream is answered in DynamoDB's words for
    // one whose table does not exist (eu-west-2, 29 November 2026). An ARN
    // with no table in it, and one for a table that has no stream, were not
    // captured and get the same answer, as they did before.
    let not_found = || {
        DynoxideError::ResourceNotFoundException(format!(
            "Requested resource not found: Stream: {} not found",
            request.stream_arn
        ))
    };
    let table_name = parse_table_name_from_arn(&request.stream_arn).ok_or_else(not_found)?;

    let meta = storage
        .get_table_metadata(&table_name)
        .await?
        .ok_or_else(not_found)?;

    if !meta.stream_enabled {
        return Err(not_found());
    }

    let label = meta.stream_label.clone().unwrap_or_default();
    let sid = streams::shard_id(&table_name);
    let public_sid = streams::public_shard_id(&table_name, meta.stream_label.as_deref());
    let (start_seq, end_seq) = storage.get_shard_sequence_range(&table_name, &sid).await?;
    let public = |seq: Option<String>| {
        seq.and_then(|s| s.parse().ok())
            .map(streams::format_sequence_number)
    };
    let (start_seq, end_seq) = (public(start_seq), public(end_seq));

    Ok(DescribeStreamResponse {
        stream_description: StreamDescription {
            stream_arn: request.stream_arn,
            stream_label: label,
            stream_status: "ENABLED".to_string(),
            stream_view_type: meta
                .stream_view_type
                .unwrap_or_else(|| "NEW_AND_OLD_IMAGES".to_string()),
            table_name,
            // The table's key schema, as DynamoDB reports it here (eu-west-2,
            // 29 November 2026).
            key_schema: serde_json::from_str(&meta.key_schema).unwrap_or_default(),
            shards: vec![Shard {
                shard_id: public_sid,
                sequence_number_range: SequenceNumberRange {
                    starting_sequence_number: start_seq,
                    ending_sequence_number: end_seq,
                },
            }],
            creation_request_date_time: meta.created_at as f64,
        },
    })
}

fn parse_table_name_from_arn(arn: &str) -> Option<String> {
    // Format: arn:aws:dynamodb:{region}:000000000000:table/{table_name}/stream/{label}.
    // The region is not compared, so an ARN issued for another region, or by a
    // release that put `dynoxide` in every ARN, still names its stream.
    let parts: Vec<&str> = arn.split('/').collect();
    if parts.len() >= 2 {
        Some(parts[1].to_string())
    } else {
        None
    }
}
