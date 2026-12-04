//! CancelBulkOperation: ask a running bulk operation to stop.
//!
//! A running operation moves to `CANCELLING` at once, and its worker ends it
//! `CANCELLED` at its next page, keeping the items it has written. An
//! operation that has ended is refused, as DynamoDB refused a `COMPLETED` one
//! (eu-west-2 and us-west-2, 2 December 2026), and left as it is. The same
//! refusal for the other final statuses is an inference from that. An
//! operation whose process stopped before it finished is stored as `FAILED`
//! by the cancel's own transaction, and then refused as ended.

use serde::{Deserialize, Serialize};

use super::describe_bulk_operation::{not_found, requested_id};
use super::helpers::with_write_transaction;
use crate::bulk_put::EngineState;
use crate::bulk_put::record::{self, CANCELLING, Liveness};
use crate::errors::{DynoxideError, Result};
use crate::storage_backend::StorageBackend;

#[derive(Debug, Clone, Default, Deserialize)]
pub struct CancelBulkOperationRequest {
    #[serde(rename = "BulkOperationArn", default)]
    pub bulk_operation_arn: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CancelBulkOperationResponse {
    #[serde(rename = "BulkOperationArn")]
    pub bulk_operation_arn: String,
    /// `CANCELLING`.
    #[serde(rename = "BulkOperationStatus")]
    pub bulk_operation_status: String,
}

pub(crate) async fn execute<S: StorageBackend>(
    storage: &S,
    request: CancelBulkOperationRequest,
    engine: &EngineState,
) -> Result<CancelBulkOperationResponse> {
    let arn = request.bulk_operation_arn.as_deref();
    let id = requested_id(arn)?.to_string();
    let arn = arn.unwrap_or_default();
    with_write_transaction(storage, async {
        // The ARN names one operation only in full: the same id under
        // another region or account is another operation, which doesn't
        // exist.
        let mut row = record::load(storage, &id)
            .await?
            .filter(|row| row.arn() == arn)
            .ok_or_else(|| not_found(arn))?;
        let now = storage.clock().now_unix_secs_f64();
        match record::liveness(&row, engine, now) {
            Liveness::Abandoned => {
                row.settle_abandoned();
                record::store(storage, &row).await?;
            }
            Liveness::Live => {
                // The nonce is left alone: the worker reads the request at
                // its next check, and a write it makes meanwhile keeps it.
                row.status = CANCELLING.to_string();
                row.cancel_requested = true;
                record::store(storage, &row).await?;
                return Ok(Ok(CancelBulkOperationResponse {
                    bulk_operation_arn: row.arn(),
                    bulk_operation_status: CANCELLING.to_string(),
                }));
            }
            Liveness::Ended => {}
        }
        // An abandoned operation's settle is committed with the refusal.
        Ok(Err(DynoxideError::ValidationException(format!(
            "Invalid Request: Operation already in terminal state: {}",
            row.status
        ))))
    })
    .await?
}
