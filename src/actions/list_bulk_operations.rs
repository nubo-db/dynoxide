//! ListBulkOperations: the bulk operations started in the last 90 days,
//! newest first.
//!
//! The order, page sizes, summary members and refusals follow what DynamoDB
//! answered in eu-west-2 and us-west-2 on 2 December 2026. Its `NextToken`
//! was 160 lowercase hex characters; what it holds was not seen. Dynoxide's
//! holds the last operation the page returned, in hex, padded with zeros to
//! that length. Operations are ordered by start time and then by id, which
//! starts with the start time, so the token is enough to find where the next
//! page begins.

use serde::{Deserialize, Serialize};

use crate::bulk_put::EngineState;
use crate::bulk_put::record;
use crate::errors::{DynoxideError, Result};
use crate::storage_backend::StorageBackend;

#[derive(Debug, Clone, Default, Deserialize)]
pub struct ListBulkOperationsRequest {
    /// 1 to 25; 10 when not sent.
    #[serde(rename = "MaxResults", default)]
    pub max_results: Option<i64>,
    #[serde(rename = "NextToken", default)]
    pub next_token: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ListBulkOperationsResponse {
    #[serde(rename = "BulkOperationsSummaryList")]
    pub bulk_operations_summary_list: Vec<BulkOperationSummary>,
    #[serde(rename = "NextToken", skip_serializing_if = "Option::is_none")]
    pub next_token: Option<String>,
}

/// One operation in a listing.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BulkOperationSummary {
    #[serde(rename = "BulkOperationArn")]
    pub bulk_operation_arn: String,
    #[serde(rename = "BulkOperationStatus")]
    pub bulk_operation_status: String,
    #[serde(rename = "StartTime")]
    pub start_time: f64,
    #[serde(rename = "EndTime", skip_serializing_if = "Option::is_none")]
    pub end_time: Option<f64>,
}

const DEFAULT_PAGE: usize = 10;
const TOKEN_LENGTH: usize = 160;
/// The shortest token DynamoDB takes, by its refusal of a shorter one.
const TOKEN_MIN: usize = 112;
/// How far back a listing reaches, by DynamoDB's documentation.
const WINDOW_SECS: f64 = 90.0 * 24.0 * 3600.0;
/// What a Dynoxide token holds before the operation's id.
const TOKEN_TAG: &str = "dynoxide-bulk-list:";

fn token_for(id: &str) -> String {
    let hex: String = format!("{TOKEN_TAG}{id}")
        .bytes()
        .map(|b| format!("{b:02x}"))
        .collect();
    format!("{hex:0>TOKEN_LENGTH$}")
}

/// The operation id a token Dynoxide gave holds, or `None` for any other.
fn id_from_token(token: &str) -> Option<String> {
    if token.len() != TOKEN_LENGTH {
        return None;
    }
    let hex = token.trim_start_matches('0');
    if !hex.len().is_multiple_of(2) {
        return None;
    }
    let bytes = (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).ok())
        .collect::<Option<Vec<u8>>>()?;
    let text = String::from_utf8(bytes).ok()?;
    let id = text.strip_prefix(TOKEN_TAG)?;
    super::is_operation_id(id).then(|| id.to_string())
}

/// The model's faults, together, then the token's own rules.
fn check(request: &ListBulkOperationsRequest) -> Result<(usize, Option<String>)> {
    let mut faults = Vec::new();
    if let Some(max) = request.max_results {
        if max < 1 {
            faults.push(format!(
                "Value '{max}' at 'maxResults' failed to satisfy constraint: Member must have value greater than or equal to 1"
            ));
        }
        if max > 25 {
            faults.push(format!(
                "Value '{max}' at 'maxResults' failed to satisfy constraint: Member must have value less than or equal to 25"
            ));
        }
    }
    if let Some(token) = request.next_token.as_deref() {
        if token.is_empty() {
            faults.push(
                "Value '' at 'nextToken' failed to satisfy constraint: Member must have length greater than or equal to 1"
                    .to_string(),
            );
        }
        if token.chars().count() > 1024 {
            faults.push(format!(
                "Value '{token}' at 'nextToken' failed to satisfy constraint: Member must have length less than or equal to 1024"
            ));
        }
        let matches = !token.is_empty()
            && token.len() % 16 == 0
            && token
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
        if !matches {
            faults.push(format!(
                "Value '{token}' at 'nextToken' failed to satisfy constraint: Member must satisfy regular expression pattern: ([0-9a-f]{{16}})+"
            ));
        }
    }
    if let Some(message) = crate::validation::format_validation_errors(&faults) {
        return Err(DynoxideError::ValidationException(message));
    }
    let after = match request.next_token.as_deref() {
        None => None,
        Some(token) if token.len() < TOKEN_MIN => {
            return Err(DynoxideError::ValidationException(format!(
                "Invalid Request: {}",
                crate::validation::envelope_message(&format!(
                    "Value '{token}' at 'nextToken' failed to satisfy constraint: Member must have length greater than or equal to {TOKEN_MIN}"
                ))
            )));
        }
        Some(token) => Some(id_from_token(token).ok_or_else(|| {
            DynoxideError::ValidationException(
                "Invalid Request: The NextToken was not given by ListBulkOperations".to_string(),
            )
        })?),
    };
    let page = request.max_results.map_or(DEFAULT_PAGE, |max| max as usize);
    Ok((page, after))
}

/// List the bulk operations started in the last 90 days, newest first. An
/// operation whose process stopped before it finished is listed as `FAILED`.
pub(crate) async fn execute<S: StorageBackend>(
    storage: &S,
    request: ListBulkOperationsRequest,
    engine: &EngineState,
) -> Result<ListBulkOperationsResponse> {
    let (page, after) = check(&request)?;
    let now = storage.clock().now_unix_secs_f64();
    let mut rows: Vec<_> = record::all(storage)
        .await?
        .into_iter()
        .filter(|row| row.start_time >= now - WINDOW_SECS)
        .filter(|row| after.as_deref().is_none_or(|after| row.id.as_str() < after))
        .collect();
    // Newest first: ids start with the start time in milliseconds.
    rows.sort_by(|a, b| b.id.cmp(&a.id));
    let more = rows.len() > page;
    rows.truncate(page);
    let next_token = more
        .then(|| rows.last().map(|row| token_for(&row.id)))
        .flatten();
    let summaries = rows
        .into_iter()
        .map(|row| {
            let (row, _) = record::as_it_stands(row, engine, now);
            BulkOperationSummary {
                bulk_operation_arn: row.arn(),
                bulk_operation_status: row.status.clone(),
                start_time: row.start_time,
                end_time: row.end_time,
            }
        })
        .collect();
    Ok(ListBulkOperationsResponse {
        bulk_operations_summary_list: summaries,
        next_token,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_token_is_160_lowercase_hex_and_gives_its_id_back() {
        let id = "01796228296813-0a1b2c3d";
        let token = token_for(id);
        assert_eq!(token.len(), 160);
        assert!(
            token
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        );
        assert_eq!(id_from_token(&token).as_deref(), Some(id));
        assert_eq!(id_from_token(&"0".repeat(160)), None);
        assert_eq!(id_from_token(&"ab".repeat(80)), None);
    }

    fn refusal(max: Option<i64>, token: Option<&str>) -> String {
        check(&ListBulkOperationsRequest {
            max_results: max,
            next_token: token.map(str::to_string),
        })
        .err()
        .map(|e| e.to_string())
        .unwrap_or_default()
    }

    #[test]
    fn the_captured_refusals() {
        assert_eq!(
            refusal(Some(0), None),
            "1 validation error detected: Value '0' at 'maxResults' failed to satisfy \
             constraint: Member must have value greater than or equal to 1"
        );
        assert_eq!(
            refusal(Some(26), None),
            "1 validation error detected: Value '26' at 'maxResults' failed to satisfy \
             constraint: Member must have value less than or equal to 25"
        );
        assert_eq!(
            refusal(None, Some("zz")),
            "1 validation error detected: Value 'zz' at 'nextToken' failed to satisfy \
             constraint: Member must satisfy regular expression pattern: ([0-9a-f]{16})+"
        );
        assert_eq!(
            refusal(None, Some("0123456789abcdef")),
            "Invalid Request: 1 validation error detected: Value '0123456789abcdef' at \
             'nextToken' failed to satisfy constraint: Member must have length greater than \
             or equal to 112"
        );
    }
}
