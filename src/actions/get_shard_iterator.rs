use crate::errors::{DynoxideError, Result};
use crate::storage_backend::StorageBackend;
use serde::{Deserialize, Serialize};

#[derive(Debug, Default, Deserialize)]
pub struct GetShardIteratorRequest {
    #[serde(rename = "StreamArn")]
    pub stream_arn: String,
    #[serde(rename = "ShardId")]
    pub shard_id: String,
    #[serde(rename = "ShardIteratorType")]
    pub shard_iterator_type: String,
    #[serde(rename = "SequenceNumber", default)]
    pub sequence_number: Option<String>,
    /// For `AT_TIMESTAMP`, the time to start reading at, in seconds since the
    /// epoch with a fraction, as the wire gives it. Refused with any other
    /// iterator type.
    #[serde(rename = "Timestamp", default)]
    pub timestamp: Option<f64>,
}

/// Where an iterator starts, once the request has been checked.
enum Start {
    /// After this stored sequence number.
    After(i64),
    /// After the shard's last record.
    Latest,
    /// At the shard's first record written at or after this time, in
    /// milliseconds since the epoch.
    AtTimestamp(i64),
}

#[derive(Debug, Default, Serialize)]
pub struct GetShardIteratorResponse {
    #[serde(rename = "ShardIterator", skip_serializing_if = "Option::is_none")]
    pub shard_iterator: Option<String>,
}

/// Shard iterator is a base64-encoded JSON of `{table_name, shard_id, position}`,
/// where `shard_id` is the stored form from `streams::shard_id`, not the
/// `ShardId` DescribeStream returns, with the label of the stream it reads
/// as `stream_label`.
///
/// An iterator from a release before a table kept its disabled streams has
/// no label. GetRecords reads it as an iterator over the stream that holds its
/// position, or, when none does, over the table's enabled stream, or its
/// latest.
#[derive(Debug, Default, Serialize, Deserialize)]
struct ShardIteratorData {
    table_name: String,
    shard_id: String,
    position: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    stream_label: Option<String>,
}

/// An iterator that names no stream, the form releases before 1.9.0 issued.
/// GetShardIterator now issues one that names the stream it reads.
pub fn encode_shard_iterator(table_name: &str, shard_id: &str, position: i64) -> String {
    encode(table_name, shard_id, position, None)
}

/// An iterator over one stream of a table, the one with `stream_label`.
pub(crate) fn encode_stream_iterator(
    table_name: &str,
    shard_id: &str,
    position: i64,
    stream_label: &str,
) -> String {
    encode(table_name, shard_id, position, Some(stream_label))
}

fn encode(table_name: &str, shard_id: &str, position: i64, stream_label: Option<&str>) -> String {
    let data = ShardIteratorData {
        table_name: table_name.to_string(),
        shard_id: shard_id.to_string(),
        position,
        stream_label: stream_label.map(str::to_string),
    };
    let json = serde_json::to_string(&data).unwrap_or_default();
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    STANDARD.encode(json.as_bytes())
}

pub fn decode_shard_iterator(iterator: &str) -> Option<(String, String, i64)> {
    let data = decode_stream_iterator(iterator)?;
    Some((data.table_name, data.shard_id, data.position))
}

/// What an iterator holds, the label of its stream included.
pub(crate) struct StreamIterator {
    pub(crate) table_name: String,
    pub(crate) shard_id: String,
    pub(crate) position: i64,
    /// `None` on an iterator a release before 1.9.0 issued.
    pub(crate) stream_label: Option<String>,
}

pub(crate) fn decode_stream_iterator(iterator: &str) -> Option<StreamIterator> {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    let bytes = STANDARD.decode(iterator).ok()?;
    let data: ShardIteratorData = serde_json::from_slice(&bytes).ok()?;
    Some(StreamIterator {
        table_name: data.table_name,
        shard_id: data.shard_id,
        position: data.position,
        stream_label: data.stream_label,
    })
}

pub async fn execute<S: StorageBackend>(
    storage: &S,
    request: GetShardIteratorRequest,
) -> Result<GetShardIteratorResponse> {
    if let Some(value) = &request.sequence_number {
        check_sequence_number_length(value)?;
    }
    check_iterator_type(&request.shard_iterator_type)?;

    // A stream ARN that names no stream is answered in DynamoDB's words for
    // one whose table does not exist, which do not repeat the ARN as
    // DescribeStream's do (eu-west-2, 29 November 2026). An ARN with no
    // stream in it, one for a table that has never had a stream and one
    // whose label none of the table's streams has were not captured, and get
    // the same answer by extension.
    let not_found = || {
        DynoxideError::ResourceNotFoundException(
            "Requested resource not found: Stream does not exist".to_string(),
        )
    };
    let (table_name, label) =
        crate::streams::parse_stream_arn(&request.stream_arn).ok_or_else(not_found)?;

    // With strict timing on, a stream that hands out an iterator has been
    // served as enabled, and its table as ready: a table still being created
    // is not reported CREATING again. Whether DynamoDB gives an iterator for
    // a stream that is still ENABLING was not captured.
    crate::actions::pending_changes::served(table_name);

    // The stream the ARN names. One that was disabled still hands out
    // iterators, over the records it holds (eu-west-2, 29 November 2026), and
    // so does one whose table has been deleted.
    let streams = storage.table_streams(table_name).await?;
    let stream = streams
        .into_iter()
        .find(|stream| stream.label == label)
        .ok_or_else(not_found)?;

    let kind = request.shard_iterator_type.as_str();
    if matches!(kind, "TRIM_HORIZON" | "LATEST") && request.sequence_number.is_some() {
        return Err(sequence_number_not_wanted());
    }
    // A Timestamp with any other iterator type is refused, past or future
    // (eu-west-2 and us-west-2, 2 December 2026). Which of this and the
    // SequenceNumber refusal above DynamoDB gives when a request earns both
    // was not captured.
    if matches!(
        kind,
        "TRIM_HORIZON" | "LATEST" | "AT_SEQUENCE_NUMBER" | "AFTER_SEQUENCE_NUMBER"
    ) && request.timestamp.is_some()
    {
        return Err(DynoxideError::ValidationException(
            "One or more parameter values were invalid: Timestamp should not be passed for this iterator type"
                .to_string(),
        ));
    }

    // Validate the request before looking up its shard, so a malformed request
    // gets the same answer whether or not the shard exists. LATEST and
    // AT_TIMESTAMP need the shard for their position.
    let start = match kind {
        // The oldest record the stream holds: the first after its start.
        "TRIM_HORIZON" => Start::After(stream.starts_after),
        "LATEST" => Start::Latest,
        // AT includes the named record, so position just before it.
        "AT_SEQUENCE_NUMBER" => Start::After(requested_sequence_number(&request)? - 1),
        "AFTER_SEQUENCE_NUMBER" => Start::After(requested_sequence_number(&request)?),
        _ => Start::AtTimestamp(requested_time(storage, &request)?),
    };

    // A ShardId the stream doesn't answer to is refused as DynamoDB refuses it,
    // a shard of the table's earlier stream given with the ARN of its later
    // one included (eu-west-2, 26 November 2026).
    //
    // Two older forms are still read: the stored form, which releases before
    // 1.8.1 returned from DescribeStream, and `shardId-{table}-000000`, which
    // an import wrote records under before 1.5.0. They name no stream, so
    // each is read through whichever of the table's streams the ARN names,
    // and GetRecords holds the read to that stream's records. Records an
    // import wrote under the second form stay readable through the stream
    // that holds them once a later stream has been enabled.
    let shard_missing = || {
        DynoxideError::ResourceNotFoundException(
            "Requested resource not found: Shard does not exist".to_string(),
        )
    };
    let shard_id = if request.shard_id == crate::streams::public_shard_id(table_name, Some(label)) {
        crate::streams::shard_id(table_name)
    } else if request.shard_id == crate::streams::shard_id(table_name) {
        request.shard_id.clone()
    } else {
        let (first, _) = storage
            .get_shard_sequence_range(table_name, &request.shard_id)
            .await?;
        if first.is_none() {
            return Err(shard_missing());
        }
        request.shard_id.clone()
    };

    let position = match (start, stream.ends_at) {
        (Start::After(position), _) => position,
        // LATEST on a stream that has ended, which was not captured: its
        // end, after which it holds nothing, so the read ends at once.
        (Start::Latest, Some(end)) => end,
        (Start::Latest, None) => {
            // LATEST: position at the shard's last record, so only later ones
            // return, and at the stream's start when it has taken none.
            let (_, last) = storage
                .get_shard_sequence_range(table_name, &shard_id)
                .await?;
            last.and_then(|seq| seq.parse().ok())
                .unwrap_or(0)
                .max(stream.starts_after)
        }
        (Start::AtTimestamp(at_ms), ends_at) => {
            // The first record of the stream, in sequence order, written at
            // or after the time: DynamoDB compares the Timestamp with the
            // record's real write time, not the ApproximateCreationDateTime
            // it shows, which is rounded down to the second (eu-west-2 and
            // us-west-2, 2 December 2026). A file below schema version 18
            // open read-only holds whole seconds only, and its records count
            // as written at the last millisecond of their second.
            let with_ms_column = storage
                .recorded_schema_version()
                .await?
                .is_none_or(|version| {
                    version >= crate::storage_backend::schema::STREAM_RECORD_ORDER
                });
            let (first, last) = storage
                .stream_position_at(
                    table_name,
                    &shard_id,
                    stream.starts_after,
                    ends_at,
                    at_ms,
                    with_ms_column,
                )
                .await?;
            match (first, ends_at) {
                // AT includes the record, so position just before it.
                (Some(first), _) => first - 1,
                // None written at or after the time. A stream that has ended
                // reads nothing from there and gives no next iterator; an
                // enabled one reads the next record written, as after LATEST
                // (eu-west-2 and us-west-2, 2 December 2026).
                (None, Some(end)) => end,
                (None, None) => last.unwrap_or(0).max(stream.starts_after),
            }
        }
    };

    // GetRecords holds the iterator to its stream's range of sequence
    // numbers, so a position before the stream's start reads from its start.
    let iterator = encode_stream_iterator(table_name, &shard_id, position, label);

    Ok(GetShardIteratorResponse {
        shard_iterator: Some(iterator),
    })
}

/// The iterator types DynamoDB accepts, in the order its refusal lists them
/// (eu-west-2 and us-west-2, 2 December 2026, for `AT_TIME`). The refusal is
/// a constraint fault, so it is given before the stream is looked up, as the
/// `SequenceNumber` length fault is; that order, and the answer for a request
/// with both faults, were not captured.
fn check_iterator_type(kind: &str) -> Result<()> {
    if matches!(
        kind,
        "AFTER_SEQUENCE_NUMBER" | "LATEST" | "AT_TIMESTAMP" | "AT_SEQUENCE_NUMBER" | "TRIM_HORIZON"
    ) {
        return Ok(());
    }
    Err(DynoxideError::ValidationException(
        "1 validation error detected: Value at 'shardIteratorType' failed to satisfy constraint: \
         Member must satisfy enum value set: [AFTER_SEQUENCE_NUMBER, LATEST, AT_TIMESTAMP, \
         AT_SEQUENCE_NUMBER, TRIM_HORIZON]"
            .to_string(),
    ))
}

/// DynamoDB's 21 to 40 character constraint on `SequenceNumber`.
fn check_sequence_number_length(value: &str) -> Result<()> {
    let len = value.chars().count();
    let bound = if len < 21 {
        "greater than or equal to 21"
    } else if len > 40 {
        "less than or equal to 40"
    } else {
        return Ok(());
    };
    Err(DynoxideError::ValidationException(format!(
        "1 validation error detected: Value at 'sequenceNumber' failed to satisfy constraint: Member must have length {bound}"
    )))
}

fn sequence_number_not_wanted() -> DynoxideError {
    DynoxideError::ValidationException(
        "One or more parameter values were invalid: SequenceNumber should not be passed for this iterator type"
            .to_string(),
    )
}

/// The time an AT_TIMESTAMP request starts at, in milliseconds since the
/// epoch, rounded to the nearest as a stream record's write time is.
///
/// The answers are DynamoDB's (eu-west-2 and us-west-2, 2 December 2026),
/// apart from the two inferences named below. A missing Timestamp, `null`, `0` or a negative one is refused as
/// missing, also when a SequenceNumber is sent with it. A SequenceNumber with
/// a usable Timestamp is refused. A time more than a second ahead of the
/// clock is refused: DynamoDB accepted one 1 second ahead and refused one 2
/// seconds ahead, so the allowance of exactly 1 second is an inference, as is
/// checking the SequenceNumber before the time. A time before the stream's
/// first record, `1` included, starts where TRIM_HORIZON does. A Timestamp in
/// epoch milliseconds is far in the future, and is refused as such.
fn requested_time<S: StorageBackend>(
    storage: &S,
    request: &GetShardIteratorRequest,
) -> Result<i64> {
    // NaN, which only the typed API can send, is not a usable time either.
    let Some(timestamp) = request.timestamp.filter(|t| *t > 0.0) else {
        return Err(DynoxideError::ValidationException(
            "One or more parameter values were invalid: Valid timestamp must be provided when the iterator type is AT_TIMESTAMP"
                .to_string(),
        ));
    };
    if request.sequence_number.is_some() {
        return Err(sequence_number_not_wanted());
    }
    let at_ms = crate::storage_backend::clock::unix_millis(timestamp);
    let now_ms = crate::storage_backend::clock::now_unix_millis(storage.clock());
    if at_ms > now_ms.saturating_add(FUTURE_ALLOWANCE_MS) {
        return Err(DynoxideError::ValidationException(
            "One or more parameter values were invalid: Timestamp parameter cannot be greater than the current timestamp"
                .to_string(),
        ));
    }
    Ok(at_ms)
}

/// How far ahead of the clock an AT_TIMESTAMP time may be. DynamoDB accepted
/// a time 1 second ahead of a clock within 0.15 seconds of its own, and
/// refused one 2 seconds ahead (eu-west-2 and us-west-2, 2 December 2026).
const FUTURE_ALLOWANCE_MS: i64 = 1_000;

/// The stored sequence number an AT_ or AFTER_SEQUENCE_NUMBER request names.
fn requested_sequence_number(request: &GetShardIteratorRequest) -> Result<i64> {
    let value = request.sequence_number.as_deref().ok_or_else(|| {
        DynoxideError::ValidationException(
            "One or more parameter values were invalid: SequenceNumber cannot be null".to_string(),
        )
    })?;
    crate::streams::parse_sequence_number(value).ok_or_else(|| {
        DynoxideError::ValidationException("Invalid SequenceNumber for the shard".to_string())
    })
}
