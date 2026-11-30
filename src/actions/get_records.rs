use crate::errors::{DynoxideError, Result};
use crate::storage_backend::StorageBackend;
use crate::types::Item;
use serde::{Deserialize, Serialize};

#[derive(Debug, Default, Deserialize)]
pub struct GetRecordsRequest {
    #[serde(rename = "ShardIterator")]
    pub shard_iterator: String,
    #[serde(rename = "Limit", default)]
    pub limit: Option<usize>,
}

#[derive(Debug, Default, Serialize)]
pub struct GetRecordsResponse {
    #[serde(rename = "Records")]
    pub records: Vec<Record>,
    #[serde(rename = "NextShardIterator", skip_serializing_if = "Option::is_none")]
    pub next_shard_iterator: Option<String>,
}

#[derive(Debug, Default, Serialize)]
pub struct Record {
    #[serde(rename = "eventID")]
    pub event_id: String,
    #[serde(rename = "eventName")]
    pub event_name: String,
    #[serde(rename = "eventVersion")]
    pub event_version: String,
    #[serde(rename = "eventSource")]
    pub event_source: String,
    #[serde(rename = "awsRegion")]
    pub aws_region: String,
    #[serde(rename = "dynamodb")]
    pub dynamodb: StreamRecord,
    #[serde(rename = "userIdentity", skip_serializing_if = "Option::is_none")]
    pub user_identity: Option<UserIdentity>,
}

#[derive(Debug, Default, Serialize)]
pub struct UserIdentity {
    #[serde(rename = "type")]
    pub identity_type: String,
    #[serde(rename = "principalId")]
    pub principal_id: String,
}

#[derive(Debug, Default, Serialize)]
pub struct StreamRecord {
    #[serde(rename = "Keys")]
    pub keys: Item,
    #[serde(
        rename = "NewImage",
        skip_serializing_if = "Option::is_none",
        serialize_with = "crate::set_order::item_in_hash_order"
    )]
    // Number sets in Java hash-set order here, as DynamoDB returns them;
    // pinned by set_order's every_response_item_field test.
    pub new_image: Option<Item>,
    #[serde(
        rename = "OldImage",
        skip_serializing_if = "Option::is_none",
        serialize_with = "crate::set_order::item_in_hash_order"
    )]
    // Number sets in Java hash-set order here, as DynamoDB returns them;
    // pinned by set_order's every_response_item_field test.
    pub old_image: Option<Item>,
    #[serde(rename = "SequenceNumber")]
    pub sequence_number: String,
    #[serde(rename = "SizeBytes")]
    pub size_bytes: i64,
    #[serde(rename = "StreamViewType")]
    pub stream_view_type: String,
    #[serde(rename = "ApproximateCreationDateTime")]
    pub approximate_creation_date_time: f64,
}

pub async fn execute<S: StorageBackend>(
    storage: &S,
    request: GetRecordsRequest,
) -> Result<GetRecordsResponse> {
    let super::get_shard_iterator::StreamIterator {
        table_name,
        shard_id,
        position,
        stream_label,
    } = super::get_shard_iterator::decode_stream_iterator(&request.shard_iterator)
        // DynamoDB's wording for a string that is no iterator and for a real
        // iterator cut short (eu-west-2, 29 November 2026).
        .ok_or_else(|| DynoxideError::ValidationException("Invalid ShardIterator".to_string()))?;

    // A stream being read has been served as enabled, and its table as ready.
    crate::actions::pending_changes::served(&table_name);

    // The stream the iterator reads, which outlives its table. One that names
    // a stream the table name has never had is answered as GetShardIterator
    // answers for such a stream; DynamoDB's answer here was not captured.
    let streams = storage.table_streams(&table_name).await?;
    let stream = match &stream_label {
        Some(label) => streams.into_iter().find(|stream| &stream.label == label),
        None => label_less_stream(streams, position),
    }
    .ok_or_else(|| {
        DynoxideError::ResourceNotFoundException(
            "Requested resource not found: Stream does not exist".to_string(),
        )
    })?;

    // A stream's records are those after its start and, once it has ended,
    // up to its end, so a stream enabled later doesn't return what an earlier
    // one holds, and an ended one keeps returning its own. Each record has
    // the view type of its stream.
    let after = position.max(stream.starts_after);
    let up_to = stream.ends_at;
    let label = stream.label;
    let view_type = stream.view_type;

    let limit = request.limit.unwrap_or(1000).min(1000);
    let raw_records = storage
        .get_stream_records_between(&table_name, &shard_id, after, up_to, limit)
        .await?;

    let mut records = Vec::with_capacity(raw_records.len());
    let mut last_seq: i64 = after;

    for (raw, event_id) in &raw_records {
        let keys: Item = serde_json::from_str(&raw.keys_json).unwrap_or_default();
        let new_image: Option<Item> = raw
            .new_image
            .as_ref()
            .and_then(|j| serde_json::from_str(j).ok());
        let old_image: Option<Item> = raw
            .old_image
            .as_ref()
            .and_then(|j| serde_json::from_str(j).ok());

        let seq_num: i64 = raw.sequence_number.parse().unwrap_or(0);
        if seq_num > last_seq {
            last_seq = seq_num;
        }

        // Approximate size
        let size = raw.keys_json.len()
            + raw.new_image.as_ref().map_or(0, |s| s.len())
            + raw.old_image.as_ref().map_or(0, |s| s.len());

        let user_identity = raw.user_identity.as_ref().and_then(|ui| {
            serde_json::from_str::<serde_json::Value>(ui)
                .ok()
                .map(|v| UserIdentity {
                    identity_type: v["type"].as_str().unwrap_or("Service").to_string(),
                    principal_id: v["principalId"]
                        .as_str()
                        .unwrap_or("dynamodb.amazonaws.com")
                        .to_string(),
                })
        });

        let sequence_number = crate::streams::format_sequence_number(seq_num);
        records.push(Record {
            // A row an older build wrote has no id; it reports its stored
            // sequence number, as the open-time backfill would store.
            event_id: event_id
                .clone()
                .unwrap_or_else(|| raw.sequence_number.clone()),
            event_name: raw.event_name.clone(),
            event_version: "1.1".to_string(),
            event_source: "aws:dynamodb".to_string(),
            // The region the request reading the record was signed for. A
            // record stores no region, and DynamoDB's was captured with the
            // writer and the reader in one region, so giving the reader's
            // where the two differ is Dynoxide's choice.
            aws_region: crate::region::with_current(str::to_string),
            dynamodb: StreamRecord {
                keys,
                new_image,
                old_image,
                sequence_number,
                size_bytes: size as i64,
                stream_view_type: view_type.clone(),
                approximate_creation_date_time: raw.created_at as f64,
            },
            user_identity,
        });
    }

    // A disabled stream's shard is closed, and a read of it ends: a page
    // comes back with no NextShardIterator, which is how a reader knows it
    // has everything. An open shard always returns one, with an empty page
    // too (both eu-west-2, 29 November 2026). A closed shard with few
    // records ended on its first read (eu-west-2, 26 November 2026).
    //
    // The page that ends it is the one that reaches the shard's last
    // sequence number, whatever its size, or a page short of its limit,
    // which can only have run out of records. An iterator handed out while
    // the shard was open ends the same way, which was not captured.
    //
    // The next iterator names its stream, an iterator that named none
    // included, so the read stays in the stream it began in.
    let read_to_end = up_to.is_some_and(|end| last_seq >= end || records.len() < limit.max(1));
    let next_shard_iterator = (!read_to_end).then(|| {
        super::get_shard_iterator::encode_stream_iterator(&table_name, &shard_id, last_seq, &label)
    });

    Ok(GetRecordsResponse {
        records,
        next_shard_iterator,
    })
}

/// The stream an iterator that names none reads: one issued by a release
/// before 1.9.0, when a table had one stream at a time and kept none it had
/// disabled. That is the stream whose range holds the iterator's position, so
/// a reader part way through a stream carries on in it and one at its end
/// finds it ended; otherwise (a position of 0, from TRIM_HORIZON, or one
/// before every stream), the table's enabled stream; otherwise, its latest.
/// No two streams' ranges overlap, so at most one holds the position.
/// `streams` is newest first.
fn label_less_stream(
    streams: Vec<crate::storage::TableStream>,
    position: i64,
) -> Option<crate::storage::TableStream> {
    let holding = streams.iter().position(|stream| stream.holds(position));
    let index = holding
        .or_else(|| streams.iter().position(|stream| stream.is_enabled()))
        .or_else(|| (!streams.is_empty()).then_some(0))?;
    streams.into_iter().nth(index)
}
