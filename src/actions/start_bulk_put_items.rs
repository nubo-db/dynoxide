//! StartBulkPutItems: load items from S3 into a table, in the background.
//!
//! S3 is a local folder here, set with `--s3-root` or
//! [`Database::with_s3_root`](crate::Database::with_s3_root). The call checks
//! its parameters, records the operation and starts a thread that reads the
//! input and writes each record through PutItem, then answers at once with
//! the operation `IN_PROGRESS`. DescribeBulkOperation shows how it goes.
//!
//! The order of the checks, and every message below that names no other
//! source, follows what DynamoDB answered in eu-west-2 and us-west-2 on
//! 2 December 2026:
//!
//! 1. The parameters, in two passes. The first lists every fault of the
//!    model's own constraints in the `1 validation error detected: ` form, as
//!    for a missing `OutputS3Configuration`, `MaxWriteRequestUnits` below
//!    1,024, an `InputFormat` or `PerformanceTier` outside its set, an
//!    `S3BucketOwner` that isn't 12 digits or a `ClientToken` holding `$` or
//!    nothing. The second answers the first of the rules DynamoDB words with
//!    `Invalid Request: `: no `ClientToken`, no output `S3Bucket`, an empty
//!    `OutputType`, and the three ways of combining an encryption algorithm
//!    and a KMS key. A build without the feature an input needs refuses it
//!    after both.
//! 2. One write transaction: the `ClientToken` first, so a retried start gets
//!    its operation back; then the table; then the one live operation per
//!    table and five per performance tier DynamoDB documents; then the
//!    operation's record, and its worker, started before the transaction
//!    commits so no request sees the record without its worker.
//!
//! Not captured, and Dynoxide's own: the faults of the bucket name, the key
//! prefix lengths, `InputCompressionType`, `S3SseAlgorithm` and the
//! `OutputType` members, which take the model's form; the order of the
//! `Invalid Request: ` rules among themselves; the order of the values in an
//! enum's message, which is the reverse of the model's as both captured ones
//! are; the message for a second operation on a table and for a sixth in a
//! tier; and the order of a missing table, an index being created and
//! `ACCELERATED` on a table with a vector index.

use serde::{Deserialize, Serialize};

use super::describe_bulk_operation::BulkOperationDescription;
use super::helpers::with_write_transaction;
use super::pending_changes;
use super::vector_lifecycle::VectorIndexLifecycle;
use crate::bulk_put::EngineState;
use crate::bulk_put::record::{self, Liveness, OperationRow};
use crate::errors::{DynoxideError, Result};
use crate::storage_backend::StorageBackend;

/// Where an operation reads its input.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct InputS3Configuration {
    /// The bucket's account. Checked against its pattern, echoed, and
    /// otherwise not used.
    #[serde(
        rename = "S3BucketOwner",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub s3_bucket_owner: Option<String>,
    /// The bucket: the folder of that name inside the S3 root.
    #[serde(rename = "S3Bucket", default, skip_serializing_if = "Option::is_none")]
    pub s3_bucket: Option<String>,
    /// Read every object whose key starts with this text.
    #[serde(
        rename = "S3KeyPrefix",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub s3_key_prefix: Option<String>,
    /// `DYNAMODB_JSON` or `ION`.
    #[serde(
        rename = "InputFormat",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub input_format: Option<String>,
    /// `GZIP`, `ZSTD` or `NONE`, the default.
    #[serde(
        rename = "InputCompressionType",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub input_compression_type: Option<String>,
}

/// Where an operation writes its reports.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct OutputS3Configuration {
    #[serde(
        rename = "S3BucketOwner",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub s3_bucket_owner: Option<String>,
    #[serde(rename = "S3Bucket", default, skip_serializing_if = "Option::is_none")]
    pub s3_bucket: Option<String>,
    #[serde(
        rename = "S3KeyPrefix",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub s3_key_prefix: Option<String>,
    /// `AES256` or `KMS`. Checked and echoed; reports are written
    /// unencrypted.
    #[serde(
        rename = "S3SseAlgorithm",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub s3_sse_algorithm: Option<String>,
    #[serde(
        rename = "S3SseKmsKeyId",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub s3_sse_kms_key_id: Option<String>,
    /// Which reports to write: `ERROR`, `CONDITION_CHECK_FAILURE` or both.
    #[serde(
        rename = "OutputType",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub output_type: Option<Vec<String>>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct StartBulkPutItemsRequest {
    /// Required. The AWS SDKs fill it in when the caller doesn't.
    #[serde(rename = "ClientToken", default)]
    pub client_token: Option<String>,
    #[serde(rename = "InputS3Configuration", default)]
    pub input_s3_configuration: Option<InputS3Configuration>,
    #[serde(rename = "OutputS3Configuration", default)]
    pub output_s3_configuration: Option<OutputS3Configuration>,
    /// The table, by name or ARN.
    #[serde(rename = "TableName", default)]
    pub table_name: Option<String>,
    /// At least 1,024. Stored and echoed; Dynoxide writes as fast as it can.
    #[serde(rename = "MaxWriteRequestUnits", default)]
    pub max_write_request_units: Option<i64>,
    /// `STANDARD`, the default, or `ACCELERATED`. Stored and echoed.
    #[serde(rename = "PerformanceTier", default)]
    pub performance_tier: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StartBulkPutItemsResponse {
    #[serde(rename = "BulkOperationDescription")]
    pub bulk_operation_description: BulkOperationDescription,
}

pub(crate) const STANDARD: &str = "STANDARD";
pub(crate) const ACCELERATED: &str = "ACCELERATED";
pub(crate) const DYNAMODB_JSON: &str = "DYNAMODB_JSON";
pub(crate) const ION: &str = "ION";
pub(crate) const ERROR: &str = "ERROR";
pub(crate) const CONDITION_CHECK_FAILURE: &str = "CONDITION_CHECK_FAILURE";

/// How long a `ClientToken` names its operation, by DynamoDB's documentation.
const TOKEN_WINDOW_SECS: f64 = 8.0 * 3600.0;
/// Operations that may run at once in one performance tier, by DynamoDB's
/// documentation.
const PER_TIER: usize = 5;

fn not_null(path: &str) -> String {
    format!("Value null at '{path}' failed to satisfy constraint: Member must not be null")
}

fn enum_fault(value: &str, path: &str, set: &str) -> String {
    format!(
        "Value '{value}' at '{path}' failed to satisfy constraint: Member must satisfy enum value set: {set}"
    )
}

fn pattern_fault(value: &str, path: &str, pattern: &str) -> String {
    format!(
        "Value '{value}' at '{path}' failed to satisfy constraint: Member must satisfy regular expression pattern: {pattern}"
    )
}

fn max_length_fault(value: &str, path: &str, max: usize) -> Option<String> {
    (value.chars().count() > max).then(|| {
        format!(
            "Value '{value}' at '{path}' failed to satisfy constraint: Member must have length less than or equal to {max}"
        )
    })
}

/// The model's bucket name pattern, `^[a-z0-9A-Z]+[\.\-\w]*[a-z0-9A-Z]+$`.
fn bucket_matches(name: &str) -> bool {
    let bytes = name.as_bytes();
    let edge = |b: &u8| b.is_ascii_alphanumeric();
    bytes.len() >= 2
        && bytes.first().is_some_and(edge)
        && bytes.last().is_some_and(edge)
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
}

fn owner_faults(owner: Option<&str>, path: &str, faults: &mut Vec<String>) {
    if let Some(owner) = owner
        && !(owner.len() == 12 && owner.bytes().all(|b| b.is_ascii_digit()))
    {
        faults.push(pattern_fault(owner, path, "[0-9]{12}"));
    }
}

fn bucket_faults(bucket: Option<&str>, path: &str, faults: &mut Vec<String>) {
    if let Some(bucket) = bucket {
        faults.extend(max_length_fault(bucket, path, 255));
        if !bucket_matches(bucket) {
            faults.push(pattern_fault(
                bucket,
                path,
                r"^[a-z0-9A-Z]+[\.\-\w]*[a-z0-9A-Z]+$",
            ));
        }
    }
}

/// Every fault of the model's own constraints, in the model's member order.
fn model_faults(request: &StartBulkPutItemsRequest) -> Vec<String> {
    let mut faults = Vec::new();
    if let Some(token) = request.client_token.as_deref()
        && (token.is_empty() || token.contains('$'))
    {
        faults.push(pattern_fault(token, "clientToken", r"^[^\$]+$"));
    }
    match &request.input_s3_configuration {
        None => faults.push(not_null("inputS3Configuration")),
        Some(input) => {
            let at = |member: &str| format!("inputS3Configuration.{member}");
            owner_faults(
                input.s3_bucket_owner.as_deref(),
                &at("s3BucketOwner"),
                &mut faults,
            );
            match input.s3_bucket.as_deref() {
                None => faults.push(not_null(&at("s3Bucket"))),
                bucket => bucket_faults(bucket, &at("s3Bucket"), &mut faults),
            }
            if let Some(prefix) = input.s3_key_prefix.as_deref() {
                faults.extend(max_length_fault(prefix, &at("s3KeyPrefix"), 1024));
            }
            match input.input_format.as_deref() {
                None => faults.push(not_null(&at("inputFormat"))),
                Some(format) if ![DYNAMODB_JSON, ION].contains(&format) => faults.push(enum_fault(
                    format,
                    &at("inputFormat"),
                    "[ION, DYNAMODB_JSON]",
                )),
                Some(_) => {}
            }
            if let Some(compression) = input.input_compression_type.as_deref()
                && !["GZIP", "ZSTD", "NONE"].contains(&compression)
            {
                faults.push(enum_fault(
                    compression,
                    &at("inputCompressionType"),
                    "[NONE, ZSTD, GZIP]",
                ));
            }
        }
    }
    match &request.output_s3_configuration {
        None => faults.push(not_null("outputS3Configuration")),
        Some(output) => {
            let at = |member: &str| format!("outputS3Configuration.{member}");
            owner_faults(
                output.s3_bucket_owner.as_deref(),
                &at("s3BucketOwner"),
                &mut faults,
            );
            bucket_faults(output.s3_bucket.as_deref(), &at("s3Bucket"), &mut faults);
            if let Some(prefix) = output.s3_key_prefix.as_deref() {
                faults.extend(max_length_fault(prefix, &at("s3KeyPrefix"), 1024));
            }
            if let Some(algorithm) = output.s3_sse_algorithm.as_deref()
                && !["AES256", "KMS"].contains(&algorithm)
            {
                faults.push(enum_fault(
                    algorithm,
                    &at("s3SseAlgorithm"),
                    "[KMS, AES256]",
                ));
            }
            if let Some(key) = output.s3_sse_kms_key_id.as_deref() {
                if key.is_empty() {
                    faults.push(format!(
                        "Value '' at '{}' failed to satisfy constraint: Member must have length greater than or equal to 1",
                        at("s3SseKmsKeyId")
                    ));
                }
                faults.extend(max_length_fault(key, &at("s3SseKmsKeyId"), 2048));
            }
            match output.output_type.as_deref() {
                None => faults.push(not_null(&at("outputType"))),
                Some(types)
                    if types
                        .iter()
                        .any(|t| ![ERROR, CONDITION_CHECK_FAILURE].contains(&t.as_str())) =>
                {
                    faults.push(format!(
                        "Value '[{}]' at '{}' failed to satisfy constraint: Member must satisfy constraint: [Member must satisfy enum value set: [CONDITION_CHECK_FAILURE, ERROR]]",
                        types.join(", "),
                        at("outputType")
                    ));
                }
                Some(_) => {}
            }
        }
    }
    match request.table_name.as_deref() {
        None => faults.push(not_null("tableName")),
        Some("") => faults.push(
            "Value '' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 1"
                .to_string(),
        ),
        Some(name) => faults.extend(max_length_fault(name, "tableName", 1024)),
    }
    if let Some(units) = request.max_write_request_units
        && units < 1024
    {
        faults.push(format!(
            "Value '{units}' at 'maxWriteRequestUnits' failed to satisfy constraint: Member must have value greater than or equal to 1024"
        ));
    }
    if let Some(tier) = request.performance_tier.as_deref()
        && ![STANDARD, ACCELERATED].contains(&tier)
    {
        faults.push(enum_fault(
            tier,
            "performanceTier",
            "[ACCELERATED, STANDARD]",
        ));
    }
    faults
}

fn invalid_request(message: &str) -> DynoxideError {
    DynoxideError::ValidationException(format!("Invalid Request: {message}"))
}

/// The first of the rules DynamoDB words with `Invalid Request: `, once the
/// model's constraints hold.
fn request_rule_fault(request: &StartBulkPutItemsRequest) -> Option<DynoxideError> {
    if request.client_token.is_none() {
        return Some(invalid_request(&crate::validation::envelope_message(
            &not_null("clientToken"),
        )));
    }
    let output = request.output_s3_configuration.as_ref()?;
    if output.s3_bucket.is_none() {
        return Some(invalid_request("OutputS3Configuration.S3Bucket is invalid"));
    }
    if output.output_type.as_ref().is_some_and(Vec::is_empty) {
        return Some(invalid_request(
            "OutputS3Configuration.OutputType cannot be empty",
        ));
    }
    let key = output.s3_sse_kms_key_id.is_some();
    match output.s3_sse_algorithm.as_deref() {
        Some("KMS") if !key => Some(invalid_request(
            "OutputS3Configuration.S3SseKmsKeyId cannot be empty for when OutputS3Configuration.S3SseAlgorithm is 'KMS'",
        )),
        Some("AES256") if key => Some(invalid_request(
            "Cannot provide OutputS3Configuration.S3SseKmsKeyId when OutputS3Configuration.S3SseAlgorithm is 'AES256'",
        )),
        None if key => Some(invalid_request(
            "OutputS3Configuration.S3SseAlgorithm is required when OutputS3Configuration.S3SseKmsKeyId is provided",
        )),
        _ => None,
    }
}

/// The refusal a build without the feature an input needs gives, after the
/// parameter checks. It doesn't say the operation is unsupported: the four
/// operations exist on every native build, and Describe, List and Cancel work
/// on operations another build started.
fn feature_fault(input: &InputS3Configuration) -> Option<DynoxideError> {
    if !cfg!(feature = "bulk-put") {
        return Some(DynoxideError::ValidationException(
            "This Dynoxide build was compiled without the bulk-put feature, which \
             StartBulkPutItems needs"
                .to_string(),
        ));
    }
    if !cfg!(feature = "bulk-put-ion") && input.input_format.as_deref() == Some(ION) {
        return Some(DynoxideError::ValidationException(
            "This Dynoxide build was compiled without the bulk-put-ion feature, which \
             StartBulkPutItems needs for InputFormat ION"
                .to_string(),
        ));
    }
    None
}

/// The request's parameters as an operation keeps them, once checked.
pub(crate) struct Checked {
    pub(crate) client_token: String,
    pub(crate) table_name: String,
    pub(crate) input: InputS3Configuration,
    pub(crate) output: OutputS3Configuration,
    pub(crate) max_write_request_units: Option<i64>,
    pub(crate) performance_tier: String,
}

/// Check every parameter, in DynamoDB's order.
pub(crate) fn check(request: StartBulkPutItemsRequest) -> Result<Checked> {
    if let Some(message) = crate::validation::format_validation_errors(&model_faults(&request)) {
        return Err(DynoxideError::ValidationException(message));
    }
    if let Some(fault) = request_rule_fault(&request) {
        return Err(fault);
    }
    let input = request.input_s3_configuration.unwrap_or_default();
    if let Some(fault) = feature_fault(&input) {
        return Err(fault);
    }
    Ok(Checked {
        client_token: request.client_token.unwrap_or_default(),
        table_name: request.table_name.unwrap_or_default(),
        input,
        output: request.output_s3_configuration.unwrap_or_default(),
        max_write_request_units: request.max_write_request_units,
        performance_tier: request
            .performance_tier
            .unwrap_or_else(|| STANDARD.to_string()),
    })
}

impl Checked {
    /// The parameters two starts with one `ClientToken` must share to be the
    /// same start: the bare table name, the input with `NONE` for no
    /// compression, the output with its report types as a set, the write
    /// units, and the tier with `STANDARD` for none. Members not sent stay
    /// absent. How DynamoDB compares them was not captured beyond a change
    /// of `MaxWriteRequestUnits`.
    pub(crate) fn idempotency_key(&self) -> String {
        let mut input = self.input.clone();
        input
            .input_compression_type
            .get_or_insert_with(|| "NONE".to_string());
        let mut output = self.output.clone();
        if let Some(types) = output.output_type.as_mut() {
            types.sort();
            types.dedup();
        }
        serde_json::json!({
            "TableName": self.table_name,
            "Input": input,
            "Output": output,
            "MaxWriteRequestUnits": self.max_write_request_units,
            "PerformanceTier": self.performance_tier,
        })
        .to_string()
    }
}

/// Start a bulk put operation. `spawn` starts the operation's worker for the
/// id and nonce given, and is called inside the write transaction that
/// stores the operation, before it commits.
pub(crate) async fn execute<S: StorageBackend>(
    storage: &S,
    request: StartBulkPutItemsRequest,
    engine: &EngineState,
    lifecycle: &VectorIndexLifecycle,
    spawn: impl FnOnce(&str, u64) -> Result<()>,
) -> Result<StartBulkPutItemsResponse> {
    let mut checked = check(request)?;
    // A table named by its ARN is found by its bare name, and the operation
    // names it that way.
    crate::table_arn::resolve(&mut checked.table_name, crate::table_arn::Plane::Control)?;
    let key = checked.idempotency_key();

    let row = with_write_transaction(storage, async {
        let now = storage.clock().now_unix_secs_f64();
        let mut rows = record::all(storage).await?;
        // Whatever this transaction reads as abandoned is stored so.
        let mut live: Vec<&OperationRow> = Vec::new();
        for row in rows.iter_mut() {
            if record::liveness(row, engine, now) == Liveness::Abandoned {
                row.settle_abandoned();
                record::store(storage, row).await?;
            }
        }

        // The token, first: a retried start gets its own operation back,
        // running or ended, and nothing else runs.
        if let Some(earlier) = rows.iter().find(|row| {
            row.client_token == checked.client_token && row.start_time > now - TOKEN_WINDOW_SECS
        }) {
            if earlier.idempotency_key != key {
                return Err(DynoxideError::IdempotentParameterMismatchException(
                    "Specified idempotent token was already used with different request \
                     parameters within the idempotency window"
                        .to_string(),
                ));
            }
            return Ok(Err(earlier.clone()));
        }

        let table_name = checked.table_name.as_str();
        let found = storage.get_table_metadata(table_name).await?;
        let pending = pending_changes::request_about(table_name, found.as_ref());
        let Some(meta) = found else {
            return Err(DynoxideError::ResourceNotFoundException(format!(
                "Requested resource not found: Table: {table_name} not found"
            )));
        };
        let vector_names: Vec<String> = super::vector_index::parse_vector_defs(&meta)?
            .into_iter()
            .map(|v| v.index_name)
            .collect();
        // An index still being built, or the table itself, holds the start
        // off. A vector index's creation window counts whatever strict
        // timing says, as the lifecycle runs either way.
        let vector_creating = lifecycle
            .phases_of(storage, table_name, vector_names.iter().map(String::as_str))
            .any_creating();
        if pending.creating() || !pending.no_index() || vector_creating {
            return Err(DynoxideError::ResourceInUseException(
                "Table has ongoing index operations, please wait and try again".to_string(),
            ));
        }
        if checked.performance_tier == ACCELERATED && !vector_names.is_empty() {
            return Err(invalid_request(
                "Value provided for parameter PerformanceTier is not supported for tables with \
                 vector indexes.",
            ));
        }

        let table_id = super::table_id_of(&meta);
        live.extend(
            rows.iter()
                .filter(|row| record::liveness(row, engine, now) == Liveness::Live),
        );
        if live.iter().any(|row| row.table_id == table_id) {
            return Err(DynoxideError::ResourceInUseException(format!(
                "Table {table_name} already has a bulk operation in progress"
            )));
        }
        if live
            .iter()
            .filter(|row| row.performance_tier == checked.performance_tier)
            .count()
            >= PER_TIER
        {
            return Err(DynoxideError::LimitExceededException(format!(
                "Too many bulk operations in progress for performance tier {}. The limit is \
                 {PER_TIER}",
                checked.performance_tier
            )));
        }

        // A new id, checked against the ones in use.
        let mut id = super::operation_id(now);
        while rows.iter().any(|row| row.id == id) {
            id = super::operation_id(now);
        }
        let row = OperationRow::start(
            id,
            &checked,
            key.clone(),
            &meta,
            table_id,
            engine.owner(),
            now,
        )?;
        record::store(storage, &row).await?;
        engine.prune_finished();
        spawn(&row.id, row.nonce)?;
        Ok(Ok(row))
    })
    .await?;

    let description = match row {
        Ok(row) => row.description(record::View::Start),
        // A replay is answered as the operation now stands, without its
        // usage, as DynamoDB answered one that had ended.
        Err(earlier) => {
            let now = storage.clock().now_unix_secs_f64();
            let (earlier, _) = record::as_it_stands(earlier, engine, now);
            earlier.description(record::View::Replay)
        }
    };
    Ok(StartBulkPutItemsResponse {
        bulk_operation_description: description,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid() -> serde_json::Value {
        serde_json::json!({
            "ClientToken": "token-1",
            "TableName": "Tbl",
            "InputS3Configuration": {"S3Bucket": "in-bucket", "InputFormat": "DYNAMODB_JSON"},
            "OutputS3Configuration": {"S3Bucket": "out-bucket", "OutputType": ["ERROR"]},
        })
    }

    fn refusal(change: impl FnOnce(&mut serde_json::Value)) -> String {
        let mut body = valid();
        change(&mut body);
        let request: StartBulkPutItemsRequest = serde_json::from_value(body).unwrap();
        match check(request) {
            Err(e) => e.to_string(),
            Ok(_) => "accepted".to_string(),
        }
    }

    #[test]
    fn a_bucket_name_is_held_to_the_model_s_pattern() {
        for good in ["ab", "a.b-c_d", "Bucket9"] {
            assert!(bucket_matches(good), "{good}");
        }
        for bad in ["a", "-ab", "ab-", "a b", "a/b", ""] {
            assert!(!bucket_matches(bad), "{bad}");
        }
    }

    #[test]
    fn the_model_s_faults_are_listed_together_in_its_member_order() {
        let message = refusal(|b| {
            b["ClientToken"] = "a$b".into();
            b["PerformanceTier"] = "FAST".into();
            b["MaxWriteRequestUnits"] = 0.into();
        });
        assert_eq!(
            message,
            "3 validation errors detected: Value 'a$b' at 'clientToken' failed to satisfy \
             constraint: Member must satisfy regular expression pattern: ^[^\\$]+$; Value '0' at \
             'maxWriteRequestUnits' failed to satisfy constraint: Member must have value greater \
             than or equal to 1024; Value 'FAST' at 'performanceTier' failed to satisfy \
             constraint: Member must satisfy enum value set: [ACCELERATED, STANDARD]"
        );
    }

    #[test]
    fn the_invalid_request_rules_come_after_the_model_s() {
        // With both kinds of fault, the model's is answered.
        let message = refusal(|b| {
            b.as_object_mut().unwrap().remove("ClientToken");
            b["MaxWriteRequestUnits"] = 1023.into();
        });
        assert!(
            message.starts_with("1 validation error detected: Value '1023'"),
            "{message}"
        );
        let message = refusal(|b| {
            b["OutputS3Configuration"]["OutputType"] = serde_json::json!([]);
            b["OutputS3Configuration"]["S3SseAlgorithm"] = "KMS".into();
        });
        assert_eq!(
            message,
            "Invalid Request: OutputS3Configuration.OutputType cannot be empty"
        );
    }

    // A build without `bulk-put` refuses every start in `check`, which
    // `feature_tests` covers.
    #[cfg(feature = "bulk-put")]
    #[test]
    fn report_types_compare_as_a_set_and_missing_defaults_are_filled_for_the_comparison() {
        let key = |body: serde_json::Value| {
            check(serde_json::from_value(body).unwrap())
                .ok()
                .unwrap()
                .idempotency_key()
        };
        let mut a = valid();
        a["OutputS3Configuration"]["OutputType"] =
            serde_json::json!(["ERROR", "CONDITION_CHECK_FAILURE"]);
        let mut b = a.clone();
        b["OutputS3Configuration"]["OutputType"] =
            serde_json::json!(["CONDITION_CHECK_FAILURE", "ERROR"]);
        b["PerformanceTier"] = "STANDARD".into();
        b["InputS3Configuration"]["InputCompressionType"] = "NONE".into();
        assert_eq!(key(a.clone()), key(b));
        let mut c = a.clone();
        c["MaxWriteRequestUnits"] = 2048.into();
        assert_ne!(key(a), key(c));
    }
}

/// The checks a build makes when it lacks one of the two features.
#[cfg(all(test, any(not(feature = "bulk-put"), not(feature = "bulk-put-ion"))))]
mod feature_tests {
    use serde_json::json;

    use crate::Database;

    fn start(db: &Database, format: &str) -> crate::Result<String> {
        db.create_table(
            serde_json::from_value(json!({
                "TableName": "Things",
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "BillingMode": "PAY_PER_REQUEST"
            }))
            .unwrap(),
        )
        .ok();
        db.start_bulk_put_items(
            serde_json::from_value(json!({
                "ClientToken": format,
                "TableName": "Things",
                "InputS3Configuration": {"S3Bucket": "in", "InputFormat": format},
                "OutputS3Configuration": {"S3Bucket": "out", "OutputType": ["ERROR"]}
            }))
            .unwrap(),
        )
        .map(|r| r.bulk_operation_description.bulk_operation_status)
    }

    #[cfg(not(feature = "bulk-put"))]
    #[test]
    fn without_bulk_put_a_start_is_refused_and_describe_still_answers() {
        let db = Database::memory().unwrap();
        let err = start(&db, "DYNAMODB_JSON").unwrap_err();
        assert_eq!(
            err.to_string(),
            "This Dynoxide build was compiled without the bulk-put feature, which \
             StartBulkPutItems needs"
        );
        let arn = "arn:aws:dynamodb:dynoxide:000000000000:bulk-operation/01796228296813-0a1b2c3d";
        let err = db
            .describe_bulk_operation(
                serde_json::from_value(json!({"BulkOperationArn": arn})).unwrap(),
            )
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            format!("Bulk operation with arn: {arn} does not exist")
        );
        let listed = db
            .list_bulk_operations(serde_json::from_value(json!({})).unwrap())
            .unwrap();
        assert!(listed.bulk_operations_summary_list.is_empty());
        let err = Database::memory()
            .unwrap()
            .with_s3_root(std::env::temp_dir())
            .err()
            .expect("refused");
        assert!(err.to_string().contains("bulk-put feature"), "{err}");
    }

    #[cfg(all(feature = "bulk-put", not(feature = "bulk-put-ion")))]
    #[test]
    fn without_bulk_put_ion_an_ion_start_is_refused_and_a_json_start_runs() {
        let dir = tempfile::tempdir().unwrap();
        for bucket in ["in", "out"] {
            std::fs::create_dir_all(dir.path().join(bucket)).unwrap();
        }
        let db = Database::memory()
            .unwrap()
            .with_s3_root(dir.path())
            .unwrap();
        let err = start(&db, "ION").unwrap_err();
        assert_eq!(
            err.to_string(),
            "This Dynoxide build was compiled without the bulk-put-ion feature, which \
             StartBulkPutItems needs for InputFormat ION"
        );
        assert_eq!(start(&db, "DYNAMODB_JSON").unwrap(), "IN_PROGRESS");
    }
}
