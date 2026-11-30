//! DynamoDB Streams support.
//!
//! Generates stream records on write operations when streams are enabled on a table.

use crate::errors::Result;
use crate::storage::TableMetadata;
use crate::storage_backend::StorageBackend;
use crate::storage_backend::clock::Clock;
use crate::types::{AttributeValue, Item};
use std::collections::HashMap;

/// Region used in ARNs, and in a stream record's `awsRegion`, when the request
/// names none: the typed Rust API, an MCP tool call and the wasm engine. A
/// request the HTTP server reads is answered for the region in its SigV4
/// credential scope instead.
pub const LOCAL_REGION: &str = "dynoxide";
/// Account ID used in ARNs for the local emulator.
pub const LOCAL_ACCOUNT: &str = "000000000000";

/// The ARN of a table, in the region the request in hand is answered for.
pub fn table_arn(table_name: &str) -> String {
    crate::region::with_current(|region| {
        format!("arn:aws:dynamodb:{region}:{LOCAL_ACCOUNT}:table/{table_name}")
    })
}

/// The ARN of a table's index (GSI, LSI or vector index), in the region the
/// request in hand is answered for.
pub fn index_arn(table_name: &str, index_name: &str) -> String {
    format!("{}/index/{index_name}", table_arn(table_name))
}

/// The ARN of a table's stream, in the region the request in hand is answered
/// for.
pub fn stream_arn(table_name: &str, label: &str) -> String {
    format!("{}/stream/{label}", table_arn(table_name))
}

/// Whether two stream ARNs name the same stream: the table and label after
/// `:table/` are compared and the region and account are not. A page of
/// ListStreams read by a client signing for one region can then be continued
/// by one signing for another, or from an ARN a release that put `dynoxide`
/// in every ARN handed out.
pub(crate) fn same_stream(arn: &str, other: &str) -> bool {
    fn resource(arn: &str) -> Option<&str> {
        arn.split_once(":table/").map(|(_, resource)| resource)
    }
    match (resource(arn), resource(other)) {
        (Some(a), Some(b)) => a == b,
        _ => arn == other,
    }
}

/// The table name and stream label a stream ARN names, or `None` when the
/// ARN has no `:table/<name>/stream/<label>` in it. The region and account
/// are not read.
pub(crate) fn parse_stream_arn(arn: &str) -> Option<(&str, &str)> {
    let (_, resource) = arn.split_once(":table/")?;
    let (table_name, label) = resource.split_once("/stream/")?;
    (!table_name.is_empty()).then_some((table_name, label))
}

/// The moment a stream label was made, in microseconds since the epoch, or
/// `None` for a label not in the `<secs>.<nanos>` shape
/// [`generate_stream_label`] gives one.
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
pub(crate) fn label_micros(label: &str) -> Option<i64> {
    let (secs, nanos) = label.split_once('.')?;
    let secs: i64 = secs.parse().ok()?;
    let nanos: i64 = nanos.parse().ok()?;
    if secs < 0 || !(0..1_000_000_000).contains(&nanos) {
        return None;
    }
    secs.checked_mul(1_000_000)?.checked_add(nanos / 1000)
}

/// The label after `label`: the same moment, one nanosecond on. A table that
/// already has a stream with the label the clock gives takes the next one, so
/// each of its streams keeps an ARN of its own.
pub(crate) fn next_stream_label(label: &str) -> String {
    let parsed = label
        .split_once('.')
        .and_then(|(secs, nanos)| Some((secs.parse::<u64>().ok()?, nanos.parse::<u64>().ok()?)));
    match parsed {
        Some((secs, nanos)) if nanos + 1 < 1_000_000_000 => format!("{secs}.{:09}", nanos + 1),
        Some((secs, _)) => format!("{}.{:09}", secs + 1, 0),
        None => format!("{label}.1"),
    }
}

/// The KMS key ARN reported for a table's stored key.
///
/// A bare key id, which is what a table stores for the key generated when
/// encryption is switched on without one, is wrapped into a `key/<id>` ARN in
/// the region the request in hand is answered for, so the key's ARN names
/// the same region as the table's on every answer. A key ARN the caller
/// supplied in full is returned as supplied.
///
/// Earlier releases stored a generated key as a whole ARN in the fixed
/// region, `arn:aws:kms:dynoxide:000000000000:key/<id>`. That form is read
/// as its key id, so a table created by one of them is answered the same
/// way. The store does not say who wrote the value, so an ARN of exactly
/// that form supplied by a caller is read the same way too.
pub fn kms_key_arn(key: &str) -> String {
    let stored_by_an_earlier_release = format!("arn:aws:kms:{LOCAL_REGION}:{LOCAL_ACCOUNT}:key/");
    let key_id = key
        .strip_prefix(&stored_by_an_earlier_release)
        .unwrap_or(key);
    if key_id.starts_with("arn:") {
        key_id.to_string()
    } else {
        crate::region::with_current(|region| {
            format!("arn:aws:kms:{region}:{LOCAL_ACCOUNT}:key/{key_id}")
        })
    }
}

/// The shard ID a table's stream records are stored under (one shard per
/// table in the simplified model).
///
/// This is the stored form, which shard iterators carry. It is not the
/// `ShardId` that DescribeStream returns, which is derived from the stream's
/// label.
pub fn shard_id(table_name: &str) -> String {
    format!("shardId-00000001-{table_name}")
}

/// The `ShardId` DescribeStream returns for a table's stream: `shardId-`, 20
/// digits, `-` and 8 hex digits, 37 characters whatever the table name, the
/// shape DynamoDB uses and within the 28 to 65 characters its API model allows.
///
/// The digits are the stream's creation time in milliseconds, read from its
/// label, and the hex comes from the table name and label, so a stream keeps
/// its ID and a new stream on the same table gets a new one. A stream with no
/// label gets zeros and a hash of the table name alone.
pub(crate) fn public_shard_id(table_name: &str, label: Option<&str>) -> String {
    let label = label.unwrap_or_default();
    let millis = label
        .split_once('.')
        .and_then(|(secs, nanos)| {
            let secs: u64 = secs.parse().ok()?;
            let nanos: u64 = nanos.parse().ok()?;
            secs.checked_mul(1000)?.checked_add(nanos / 1_000_000)
        })
        .unwrap_or(0);
    let digest = if label.is_empty() {
        md5::compute(table_name.as_bytes())
    } else {
        md5::compute([table_name.as_bytes(), b"\0", label.as_bytes()].concat())
    };
    let hex = format!("{digest:x}");
    format!("shardId-{millis:020}-{}", &hex[..8])
}

/// The stored shard ID a GetShardIterator `ShardId` refers to, when it is one
/// the stream answers to: its public ID, or the stored form, which releases
/// before 1.8.1 returned from DescribeStream. Anything else is `None`.
pub(crate) fn requested_shard_id(
    table_name: &str,
    label: Option<&str>,
    requested: &str,
) -> Option<String> {
    let stored = shard_id(table_name);
    (requested == stored || requested == public_shard_id(table_name, label)).then_some(stored)
}

/// Offset that turns a stored sequence number into its 21-digit public form.
const SEQUENCE_NUMBER_OFFSET: u128 = 100_000_000_000_000_000_000;

/// The public form of a stored sequence number: 21 digits, as DynamoDB's are
/// (21 to 40). Fixed width, so string and numeric order agree.
pub(crate) fn format_sequence_number(stored: i64) -> String {
    (SEQUENCE_NUMBER_OFFSET + stored.max(0) as u128).to_string()
}

/// The stored sequence number a public one names, or `None` when it could
/// not have been issued.
pub(crate) fn parse_sequence_number(public: &str) -> Option<i64> {
    let value: u128 = public.parse().ok()?;
    let stored = i64::try_from(value.checked_sub(SEQUENCE_NUMBER_OFFSET)?).ok()?;
    (stored > 0).then_some(stored)
}

/// The floor for a new stored sequence number: microseconds since the epoch,
/// so a fresh in-memory database doesn't normally reissue an earlier session's
/// numbers.
#[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
pub(crate) fn sequence_number_floor(clock: &dyn Clock) -> i64 {
    (clock.now_unix_secs_f64() * 1_000_000.0) as i64
}

/// Generate a stream label from the current timestamp.
///
/// The label format preserves the historical `<secs>.<nanos>` shape. The
/// caller supplies the clock so production callers route through
/// `Storage::clock()` while tests can pin time via `ManualClock`.
pub fn generate_stream_label(clock: &dyn Clock) -> String {
    let now_f64 = clock.now_unix_secs_f64();
    let secs = now_f64.trunc() as u64;
    let nanos = ((now_f64 - secs as f64) * 1_000_000_000.0) as u32;
    format!("{secs}.{nanos:09}")
}

/// Extract only key attributes from an item given the key schema JSON.
pub fn extract_keys(item: &Item, key_schema_json: &str) -> HashMap<String, AttributeValue> {
    crate::bench_counters::record(&crate::bench_counters::KEY_SCHEMA_PARSES);
    let key_schema: Vec<crate::types::KeySchemaElement> =
        serde_json::from_str(key_schema_json).unwrap_or_default();
    let mut keys = HashMap::new();
    for ks in &key_schema {
        if let Some(val) = item.get(&ks.attribute_name) {
            keys.insert(ks.attribute_name.clone(), val.clone());
        }
    }
    keys
}

/// As [`extract_keys`], for a caller that already holds the parsed schema.
///
/// A sweep is the case that needs it: the JSON form deserialises the schema on
/// every call, and the TTL reaper calls this once per expired item.
pub fn extract_keys_with_schema(
    item: &Item,
    key_schema: &crate::actions::helpers::KeySchema,
) -> HashMap<String, AttributeValue> {
    let mut keys = HashMap::new();
    for name in [
        Some(&key_schema.partition_key),
        key_schema.sort_key.as_ref(),
    ]
    .into_iter()
    .flatten()
    {
        if let Some(val) = item.get(name) {
            keys.insert(name.clone(), val.clone());
        }
    }
    keys
}

/// The new and old images a stream record carries, as JSON, under the table's
/// `StreamViewType`. Shared by every writer of stream records, so an import
/// records what a live write would.
pub(crate) fn stream_images(
    meta: &TableMetadata,
    old_item: Option<&Item>,
    new_item: Option<&Item>,
) -> (Option<String>, Option<String>) {
    let view_type = meta
        .stream_view_type
        .as_deref()
        .unwrap_or("NEW_AND_OLD_IMAGES");
    let to_json = |i: &Item| serde_json::to_string(i).unwrap_or_default();

    let new_image = match view_type {
        "NEW_IMAGE" | "NEW_AND_OLD_IMAGES" => new_item.map(to_json),
        _ => None,
    };
    let old_image = match view_type {
        "OLD_IMAGE" | "NEW_AND_OLD_IMAGES" => old_item.map(to_json),
        _ => None,
    };
    (new_image, old_image)
}

/// Record a stream event if streams are enabled on the table.
///
/// `old_item` and `new_item` are the item before and after the operation.
/// For INSERT: old_item is None, new_item is Some.
/// For MODIFY: both are Some.
/// For REMOVE: old_item is Some, new_item is None.
#[allow(clippy::too_many_arguments)]
pub async fn record_stream_event<S: StorageBackend>(
    storage: &S,
    meta: &TableMetadata,
    old_item: Option<&Item>,
    new_item: Option<&Item>,
) -> Result<()> {
    if !meta.stream_enabled {
        return Ok(());
    }

    let event_name = match (old_item, new_item) {
        (None, Some(_)) => "INSERT",
        (Some(_), Some(_)) => "MODIFY",
        (Some(_), None) => "REMOVE",
        (None, None) => return Ok(()),
    };

    // Get key attributes from whichever image is available
    let ref_item = new_item.or(old_item).unwrap();
    let keys = extract_keys(ref_item, &meta.key_schema);
    let keys_json = serde_json::to_string(&keys).unwrap_or_default();

    let (new_image_json, old_image_json) = stream_images(meta, old_item, new_item);

    let seq_num = storage
        .next_stream_sequence_number(&meta.table_name)
        .await?;
    let sid = shard_id(&meta.table_name);
    let now = storage.clock().now_unix_secs() as i64;

    storage
        .insert_stream_record(
            &meta.table_name,
            event_name,
            &keys_json,
            new_image_json.as_deref(),
            old_image_json.as_deref(),
            &seq_num.to_string(),
            &sid,
            now,
        )
        .await?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_sequence_number_round_trips_through_its_public_form() {
        for stored in [1, 1_761_000_000_000_000, i64::MAX] {
            let public = format_sequence_number(stored);
            assert_eq!(public.len(), 21, "{public}");
            assert_eq!(parse_sequence_number(&public), Some(stored));
        }
        assert!(format_sequence_number(9) < format_sequence_number(10));
    }

    #[test]
    fn a_number_that_was_never_issued_names_nothing() {
        for public in [
            "5",
            "abc",
            "000000000000000000000",
            "100000000000000000000",
            "999999999999999999999999999999999999999",
        ] {
            assert_eq!(parse_sequence_number(public), None, "{public}");
        }
        assert_eq!(parse_sequence_number("+100000000000000000005"), Some(5));
    }
}
