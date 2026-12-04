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
    // with no stream in it, one for a table that has never had a stream and
    // one whose label none of the table's streams has were not captured, and
    // get the same answer by extension.
    let not_found = || {
        DynoxideError::ResourceNotFoundException(format!(
            "Requested resource not found: Stream: {} not found",
            request.stream_arn
        ))
    };
    // The region and account in the ARN are not compared, so an ARN issued
    // for another region, or by a release that put `dynoxide` in every ARN,
    // still names its stream.
    let (table_name, label) =
        streams::parse_stream_arn(&request.stream_arn).ok_or_else(not_found)?;

    // With strict timing on, describing a table's stream counts as describing
    // the table for ending its creation, so a client that waits on the stream
    // also waits out the table. Against anything else pending on the table it
    // counts as one more request.
    // The table is looked up only for that: the stream is read from its own
    // record below, whether or not the table is there.
    let found = if crate::actions::pending_changes::strict_timing() {
        storage.get_table_metadata(table_name).await?
    } else {
        None
    };
    let pending = crate::actions::pending_changes::stream_described(table_name, found.as_ref());

    // The stream the ARN names, which need not be the table's latest: a
    // stream that was disabled is still described, as DISABLED, beside the
    // one enabled after it (eu-west-2, 29 November 2026). So is the stream of
    // a table that has been deleted, which DynamoDB still lists (eu-west-2,
    // 26 November 2026): it is read from the stream's own record, not from
    // the table's.
    let stream = storage
        .table_streams(table_name)
        .await?
        .into_iter()
        .find(|stream| stream.label == label)
        .ok_or_else(not_found)?;

    let public_sid = streams::public_shard_id(table_name, Some(label));

    Ok(DescribeStreamResponse {
        stream_description: StreamDescription {
            stream_arn: request.stream_arn.clone(),
            stream_label: stream.label.clone(),
            // A stream asked for in CreateTable is enabled with its table.
            // DynamoDB's API reference names ENABLING as the state of a
            // stream being enabled; what it reports for a table still being
            // created was not captured.
            stream_status: if !stream.is_enabled() {
                "DISABLED"
            } else if pending.creating() {
                "ENABLING"
            } else {
                "ENABLED"
            }
            .to_string(),
            // A disabled stream keeps the view type it had.
            stream_view_type: stream.view_type,
            table_name: table_name.to_string(),
            // The table's key schema, as DynamoDB reports it here (eu-west-2,
            // 29 November 2026).
            key_schema: serde_json::from_str(&stream.key_schema).unwrap_or_default(),
            shards: vec![Shard {
                shard_id: public_sid,
                // A shard has a StartingSequenceNumber from the moment its
                // stream is enabled, before any record is written to it, and
                // an EndingSequenceNumber only once the stream is disabled,
                // which closes it (eu-west-2, 29 November 2026). DynamoDB's
                // first record had a number above the start and its end was
                // at or after its last record's number. Dynoxide's start is
                // the number its records come after, and its end is the last
                // record's number exactly, or the start of a shard that took
                // no record.
                sequence_number_range: SequenceNumberRange {
                    starting_sequence_number: Some(streams::format_sequence_number(
                        stream.starts_after,
                    )),
                    ending_sequence_number: stream.ends_at.map(streams::format_sequence_number),
                },
            }],
            // When the stream was enabled. A stream from before Dynoxide
            // 1.9.0 recorded no such time, and reports its table's creation,
            // as it always did.
            creation_request_date_time: stream.created_at as f64,
        },
    })
}
