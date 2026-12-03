//! DescribeBulkOperation, and the description every bulk put operation
//! answers with.
//!
//! The description's shape follows what DynamoDB was seen to answer
//! (eu-west-2 and us-west-2, 2 December 2026): while an operation runs it
//! holds the same members as StartBulkPutItems' answer, and once it has ended
//! it adds `EndTime`, `BulkOperationUsage` and, except for a cancelled
//! operation or one that ended before its input was listed, the two byte
//! counts. It has no top-level `TableName`: the table is named in
//! `TableDetails` and in each usage entry, by its bare name also when the
//! operation was started with the table's ARN.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use super::start_bulk_put_items::{InputS3Configuration, OutputS3Configuration};
use crate::bulk_put::EngineState;
use crate::bulk_put::record;
use crate::errors::{DynoxideError, Result};
use crate::storage_backend::StorageBackend;

/// One bulk operation, as DescribeBulkOperation and StartBulkPutItems answer
/// it.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct BulkOperationDescription {
    #[serde(rename = "BulkOperationArn")]
    pub bulk_operation_arn: String,
    /// `IN_PROGRESS`, `CANCELLING`, `CANCELLED`, `COMPLETED`,
    /// `COMPLETED_WITH_ERRORS` or `FAILED`.
    #[serde(rename = "BulkOperationStatus")]
    pub bulk_operation_status: String,
    #[serde(rename = "TableDetails", default)]
    pub table_details: Vec<BulkOperationTableDetail>,
    #[serde(rename = "ClientToken", skip_serializing_if = "Option::is_none")]
    pub client_token: Option<String>,
    #[serde(rename = "InputS3Configuration")]
    pub input_s3_configuration: InputS3Configuration,
    #[serde(rename = "OutputS3Configuration")]
    pub output_s3_configuration: OutputS3Configuration,
    /// When the operation started, in epoch seconds.
    #[serde(rename = "StartTime")]
    pub start_time: f64,
    /// When the operation ended, in epoch seconds. Absent while it runs.
    #[serde(rename = "EndTime", skip_serializing_if = "Option::is_none")]
    pub end_time: Option<f64>,
    /// Records read so far, written or not.
    #[serde(rename = "ProcessedItemCount")]
    pub processed_item_count: i64,
    #[serde(
        rename = "ProcessedInputBytes",
        skip_serializing_if = "Option::is_none"
    )]
    pub processed_input_bytes: Option<i64>,
    #[serde(rename = "TotalInputBytes", skip_serializing_if = "Option::is_none")]
    pub total_input_bytes: Option<i64>,
    /// What the operation wrote, once it has ended.
    #[serde(rename = "BulkOperationUsage", skip_serializing_if = "Option::is_none")]
    pub bulk_operation_usage: Option<Vec<BulkOperationUsage>>,
    /// Records that couldn't be written, not counting condition failures.
    #[serde(rename = "FailedItemCount")]
    pub failed_item_count: i64,
    #[serde(rename = "FailureCode", skip_serializing_if = "Option::is_none")]
    pub failure_code: Option<String>,
    #[serde(rename = "FailureMessage", skip_serializing_if = "Option::is_none")]
    pub failure_message: Option<String>,
    #[serde(
        rename = "MaxWriteRequestUnits",
        skip_serializing_if = "Option::is_none"
    )]
    pub max_write_request_units: Option<i64>,
    /// `STANDARD` or `ACCELERATED`.
    #[serde(rename = "PerformanceTier")]
    pub performance_tier: String,
}

/// The table an operation writes to.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct BulkOperationTableDetail {
    #[serde(rename = "TableName")]
    pub table_name: String,
    #[serde(rename = "TableId")]
    pub table_id: String,
}

/// The bytes an operation wrote to one table and its indexes.
///
/// Each item written counts its size, at least 1,024 bytes, on the table, and
/// the size of its entry, at least 1,024 bytes, on each global and local
/// secondary index it has an entry in. A record whose condition fails counts
/// on the table alone: 1,024 bytes when no item had its key, and the size of
/// the item that had it, at least 1,024, otherwise. `BulkPutBytes` is the
/// table's figure and the secondary indexes' together, and vector indexes
/// count on their own.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct BulkOperationUsage {
    #[serde(rename = "TableName")]
    pub table_name: String,
    #[serde(rename = "BulkPutBytes")]
    pub bulk_put_bytes: i64,
    #[serde(rename = "Table")]
    pub table: BulkOperationBytes,
    #[serde(
        rename = "GlobalSecondaryIndexes",
        skip_serializing_if = "Option::is_none"
    )]
    pub global_secondary_indexes: Option<BTreeMap<String, BulkOperationBytes>>,
    #[serde(
        rename = "LocalSecondaryIndexes",
        skip_serializing_if = "Option::is_none"
    )]
    pub local_secondary_indexes: Option<BTreeMap<String, BulkOperationBytes>>,
    #[serde(rename = "VectorIndexes", skip_serializing_if = "Option::is_none")]
    pub vector_indexes: Option<BTreeMap<String, BulkOperationVectorBytes>>,
}

/// Bytes written to a table or a secondary index.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct BulkOperationBytes {
    #[serde(rename = "BulkPutBytes")]
    pub bulk_put_bytes: i64,
}

/// Bytes written to a vector index.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct BulkOperationVectorBytes {
    #[serde(rename = "BulkPutVectorBytes")]
    pub bulk_put_vector_bytes: i64,
}

/// A request naming one bulk operation by its ARN.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct DescribeBulkOperationRequest {
    #[serde(rename = "BulkOperationArn", default)]
    pub bulk_operation_arn: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DescribeBulkOperationResponse {
    #[serde(rename = "BulkOperationDescription")]
    pub bulk_operation_description: BulkOperationDescription,
}

/// The id the ARN a request names, or the refusal for it.
///
/// A missing ARN is refused as the model's required member. A value that
/// isn't shaped as a bulk operation ARN is `Invalid Bulk operation ARN`, and
/// one that is, but names no operation Dynoxide made, is `Bulk operation with
/// arn: <the ARN as sent> does not exist`, whatever region and account it
/// names (eu-west-2 and us-west-2, 2 December 2026, which sent `abc` and a
/// well-formed ARN in each region). Where well-formed ends was not captured:
/// Dynoxide takes `arn:aws:dynamodb:<region>:<12 digits>:bulk-operation/<id>`
/// with an id of 14 digits, a hyphen and eight hex digits.
pub(crate) fn requested_id(arn: Option<&str>) -> Result<&str> {
    let Some(arn) = arn else {
        return Err(DynoxideError::ValidationException(
            crate::validation::envelope_message(
                "Value null at 'bulkOperationArn' failed to satisfy constraint: Member must not be null",
            ),
        ));
    };
    record::id_from_arn(arn)
        .ok_or_else(|| DynoxideError::ValidationException("Invalid Bulk operation ARN".to_string()))
}

/// The refusal for a well-formed ARN naming no operation.
pub(crate) fn not_found(arn: &str) -> DynoxideError {
    DynoxideError::ResourceNotFoundException(format!(
        "Bulk operation with arn: {arn} does not exist"
    ))
}

/// Describe one bulk operation. An operation whose process stopped before it
/// finished is described as `FAILED` from the moment that is known, before
/// anything has stored it so.
pub(crate) async fn execute<S: StorageBackend>(
    storage: &S,
    request: DescribeBulkOperationRequest,
    engine: &EngineState,
) -> Result<DescribeBulkOperationResponse> {
    let arn = request.bulk_operation_arn.as_deref();
    let id = requested_id(arn)?;
    // The ARN names one operation only in full: the same id under another
    // region or account is another operation, which doesn't exist.
    let row = record::load(storage, id)
        .await?
        .filter(|row| Some(row.arn().as_str()) == arn)
        .ok_or_else(|| not_found(arn.unwrap_or_default()))?;
    let now = storage.clock().now_unix_secs_f64();
    let (row, _) = record::as_it_stands(row, engine, now);
    Ok(DescribeBulkOperationResponse {
        bulk_operation_description: row.description(record::View::Describe),
    })
}
