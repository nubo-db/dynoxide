//! The stored record of one bulk operation, and whether it is still running.
//!
//! Each operation is one JSON row in `_config`, under
//! `bulk_operation:<id>`. DeleteTable leaves the rows alone: they are the
//! account's history, as DynamoDB keeps describing an operation whose table
//! has gone.
//!
//! An operation is run by a worker thread in the engine that started it. The
//! row names that engine (`owner`), and the worker renews a lease on it as it
//! goes. Another engine on the same file treats the operation as running
//! until the lease passes; the owning engine knows at once, from its own
//! worker registry, when its worker has gone. Either way an operation whose
//! worker has gone without ending it reads `FAILED`, and the first write
//! transaction that reads it stores it so.
//!
//! Every write the worker makes re-reads the row and checks its `nonce`, a
//! random number each write changes. A row whose nonce isn't the one the
//! worker last wrote was changed under it, by a restore of the file or by
//! another engine settling it, and the worker stops without writing.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use super::EngineState;
use crate::actions::describe_bulk_operation::{
    BulkOperationBytes, BulkOperationDescription, BulkOperationTableDetail, BulkOperationUsage,
    BulkOperationVectorBytes,
};
use crate::actions::gsi::parse_gsi_defs;
use crate::actions::lsi::parse_lsi_defs;
use crate::actions::start_bulk_put_items::{Checked, InputS3Configuration, OutputS3Configuration};
use crate::errors::{DynoxideError, Result};
use crate::storage::TableMetadata;
use crate::storage_backend::StorageBackend;
use crate::storage_backend::sql_builders;
use crate::streams::LOCAL_ACCOUNT;

/// The `_config` record kind for bulk operations.
const KIND: &str = "bulk_operation";

/// How long a worker's lease lasts from its last renewal, in seconds of the
/// storage clock.
pub(crate) const LEASE_SECS: f64 = 60.0;

pub(crate) const IN_PROGRESS: &str = "IN_PROGRESS";
pub(crate) const CANCELLING: &str = "CANCELLING";
pub(crate) const CANCELLED: &str = "CANCELLED";
#[cfg(feature = "bulk-put")]
pub(crate) const COMPLETED: &str = "COMPLETED";
#[cfg(feature = "bulk-put")]
pub(crate) const COMPLETED_WITH_ERRORS: &str = "COMPLETED_WITH_ERRORS";
pub(crate) const FAILED: &str = "FAILED";

/// The failure an operation whose worker went without ending it reads as.
pub(crate) const STOPPED_PROCESS: &str = "The Dynoxide process running this bulk operation \
     stopped before it finished. Items it wrote stay in the table.";

/// One operation, as stored.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct OperationRow {
    pub(crate) id: String,
    pub(crate) region: String,
    pub(crate) client_token: String,
    /// The start's parameters, normalised, for a replayed `ClientToken`.
    pub(crate) idempotency_key: String,
    pub(crate) table_name: String,
    pub(crate) table_id: String,
    pub(crate) input: InputS3Configuration,
    pub(crate) output: OutputS3Configuration,
    pub(crate) max_write_request_units: Option<i64>,
    pub(crate) performance_tier: String,
    pub(crate) status: String,
    pub(crate) start_time: f64,
    pub(crate) end_time: Option<f64>,
    pub(crate) processed_item_count: i64,
    pub(crate) failed_item_count: i64,
    /// The input's size, once it has been listed.
    pub(crate) total_input_bytes: Option<i64>,
    pub(crate) failure_code: Option<String>,
    pub(crate) failure_message: Option<String>,
    pub(crate) usage: Usage,
    /// The table's index definitions when the operation started, as
    /// [`Indexes::shapes`] gives them, for the check that fails an operation
    /// whose table gains an index while it runs.
    #[serde(default)]
    pub(crate) index_shapes: Vec<String>,
    /// Where the worker had got to: the object it was reading, counted from
    /// 0 in the listing's order, and the records it had read from it.
    pub(crate) checkpoint: Checkpoint,
    pub(crate) owner: String,
    pub(crate) lease_until: f64,
    pub(crate) last_renewed: f64,
    pub(crate) nonce: u64,
    pub(crate) cancel_requested: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct Checkpoint {
    pub(crate) object: u64,
    pub(crate) records: u64,
}

/// The bytes an operation has written, as `BulkOperationUsage` reports them.
/// An index map is there only when the table had indexes of that kind at the
/// start, holding each of them from 0.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct Usage {
    pub(crate) table: i64,
    pub(crate) gsi: Option<BTreeMap<String, i64>>,
    pub(crate) lsi: Option<BTreeMap<String, i64>>,
    pub(crate) vector: Option<BTreeMap<String, i64>>,
}

impl Usage {
    fn named(names: &[String]) -> Option<BTreeMap<String, i64>> {
        (!names.is_empty()).then(|| names.iter().map(|n| (n.clone(), 0)).collect())
    }

    /// Add `other` to these figures. An index this usage has no entry for is
    /// added with it.
    #[cfg(any(feature = "bulk-put", test))]
    pub(crate) fn add(&mut self, other: &Usage) {
        fn merge(into: &mut Option<BTreeMap<String, i64>>, from: &Option<BTreeMap<String, i64>>) {
            if let Some(from) = from {
                let into = into.get_or_insert_with(BTreeMap::new);
                for (name, bytes) in from {
                    *into.entry(name.clone()).or_default() += bytes;
                }
            }
        }
        self.table += other.table;
        merge(&mut self.gsi, &other.gsi);
        merge(&mut self.lsi, &other.lsi);
        merge(&mut self.vector, &other.vector);
    }

    fn report(&self, table_name: &str) -> BulkOperationUsage {
        let bytes = |map: &Option<BTreeMap<String, i64>>| {
            map.as_ref().map(|m| {
                m.iter()
                    .map(|(name, b)| (name.clone(), BulkOperationBytes { bulk_put_bytes: *b }))
                    .collect::<BTreeMap<_, _>>()
            })
        };
        let indexed: i64 = [&self.gsi, &self.lsi]
            .into_iter()
            .flatten()
            .flat_map(|m| m.values())
            .sum();
        BulkOperationUsage {
            table_name: table_name.to_string(),
            bulk_put_bytes: self.table + indexed,
            table: BulkOperationBytes {
                bulk_put_bytes: self.table,
            },
            global_secondary_indexes: bytes(&self.gsi),
            local_secondary_indexes: bytes(&self.lsi),
            vector_indexes: self.vector.as_ref().map(|m| {
                m.iter()
                    .map(|(name, b)| {
                        (
                            name.clone(),
                            BulkOperationVectorBytes {
                                bulk_put_vector_bytes: *b,
                            },
                        )
                    })
                    .collect()
            }),
        }
    }
}

/// Every index `meta` defines.
pub(crate) struct Indexes {
    /// The names of the global, local and vector indexes.
    pub(crate) gsi: Vec<String>,
    pub(crate) lsi: Vec<String>,
    pub(crate) vector: Vec<String>,
    /// Each index's definition, as text, sorted: its kind and name, its key
    /// attributes with their types, and its projection, or for a vector
    /// index its whole definition. An index dropped and made again under
    /// its name with another definition reads as a new index.
    pub(crate) shapes: Vec<String>,
}

/// Every index `meta` defines: global, local and vector.
pub(crate) fn indexes(meta: &TableMetadata) -> Result<Indexes> {
    let types: BTreeMap<String, String> =
        serde_json::from_str::<Vec<crate::types::AttributeDefinition>>(&meta.attribute_definitions)
            .map_err(|e| {
                DynoxideError::InternalServerError(format!("Bad attribute definitions JSON: {e}"))
            })?
            .into_iter()
            .map(|d| (d.attribute_name, format!("{:?}", d.attribute_type)))
            .collect();
    let typed = |attrs: &[String]| -> Vec<[String; 2]> {
        attrs
            .iter()
            .map(|a| [a.clone(), types.get(a).cloned().unwrap_or_default()])
            .collect()
    };
    let mut shapes = Vec::new();
    let mut names = |kind: &str, defs: Vec<crate::actions::gsi::IndexDef>| {
        defs.into_iter()
            .map(|d| {
                let mut non_key = d.non_key_attributes.clone().unwrap_or_default();
                non_key.sort();
                shapes.push(
                    serde_json::json!({
                        "kind": kind,
                        "name": d.index_name,
                        "hash": typed(&d.hash_attrs),
                        "range": typed(&d.range_attrs),
                        "projection": format!("{:?}", d.projection_type),
                        "nonKey": non_key,
                    })
                    .to_string(),
                );
                d.index_name
            })
            .collect::<Vec<_>>()
    };
    let gsi = names("gsi", parse_gsi_defs(meta)?);
    let lsi = names("lsi", parse_lsi_defs(meta)?);
    let mut vector = Vec::new();
    for def in crate::actions::vector_index::parse_vector_defs(meta)? {
        let definition = serde_json::to_value(&def)
            .map_err(|e| DynoxideError::InternalServerError(e.to_string()))?;
        shapes.push(serde_json::json!({"kind": "vector", "definition": definition}).to_string());
        vector.push(def.index_name);
    }
    shapes.sort();
    Ok(Indexes {
        gsi,
        lsi,
        vector,
        shapes,
    })
}

/// Which answer a description is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum View {
    /// StartBulkPutItems' answer for a new operation.
    Start,
    /// StartBulkPutItems' answer for a `ClientToken` seen before: the
    /// operation as it stands, without its usage.
    Replay,
    /// DescribeBulkOperation.
    Describe,
}

/// Whether an operation is still running, as this engine can tell.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Liveness {
    /// Its status is final.
    Ended,
    /// Its worker is running, or may be.
    Live,
    /// Its worker has gone without ending it.
    Abandoned,
}

/// A random nonce, different from `previous`.
pub(crate) fn new_nonce(previous: u64) -> u64 {
    loop {
        let bytes = uuid::Uuid::new_v4().into_bytes();
        let nonce = u64::from_le_bytes(bytes[..8].try_into().unwrap_or_default());
        if nonce != previous {
            return nonce;
        }
    }
}

impl OperationRow {
    /// A new operation, `IN_PROGRESS`, owned by `owner` with a fresh lease.
    pub(crate) fn start(
        id: String,
        checked: &Checked,
        idempotency_key: String,
        meta: &TableMetadata,
        table_id: String,
        owner: &str,
        now: f64,
    ) -> Result<Self> {
        let indexes = indexes(meta)?;
        let usage = Usage {
            table: 0,
            gsi: Usage::named(&indexes.gsi),
            lsi: Usage::named(&indexes.lsi),
            vector: Usage::named(&indexes.vector),
        };
        // The bucket owner is filled in when not sent, as DynamoDB fills in
        // the caller's account, and so is no compression.
        let mut input = checked.input.clone();
        input
            .s3_bucket_owner
            .get_or_insert_with(|| LOCAL_ACCOUNT.to_string());
        input
            .input_compression_type
            .get_or_insert_with(|| "NONE".to_string());
        let mut output = checked.output.clone();
        output
            .s3_bucket_owner
            .get_or_insert_with(|| LOCAL_ACCOUNT.to_string());
        Ok(Self {
            id,
            region: crate::region::with_current(str::to_string),
            client_token: checked.client_token.clone(),
            idempotency_key,
            table_name: checked.table_name.clone(),
            table_id,
            input,
            output,
            max_write_request_units: checked.max_write_request_units,
            performance_tier: checked.performance_tier.clone(),
            status: IN_PROGRESS.to_string(),
            start_time: millis(now),
            end_time: None,
            processed_item_count: 0,
            failed_item_count: 0,
            total_input_bytes: None,
            failure_code: None,
            failure_message: None,
            usage,
            index_shapes: indexes.shapes,
            checkpoint: Checkpoint::default(),
            owner: owner.to_string(),
            lease_until: now + LEASE_SECS,
            last_renewed: now,
            nonce: new_nonce(0),
            cancel_requested: false,
        })
    }

    /// The operation's ARN, in the region it was started for.
    pub(crate) fn arn(&self) -> String {
        format!(
            "arn:aws:dynamodb:{}:{LOCAL_ACCOUNT}:bulk-operation/{}",
            self.region, self.id
        )
    }

    /// Whether the status is one an operation can still move on from.
    pub(crate) fn running(&self) -> bool {
        self.status == IN_PROGRESS || self.status == CANCELLING
    }

    /// End the operation with `status`, at `now`.
    pub(crate) fn end(&mut self, status: &str, failure: Option<(&str, String)>, now: f64) {
        self.status = status.to_string();
        self.end_time = Some(millis(now));
        match failure {
            Some((code, message)) => {
                self.failure_code = Some(code.to_string());
                self.failure_message = Some(message);
            }
            None => {
                self.failure_code = None;
                self.failure_message = None;
            }
        }
        self.cancel_requested = false;
    }

    /// End an operation whose worker went without ending it: `FAILED`, at
    /// the time the worker last renewed its lease, with a new nonce so a
    /// worker that comes back to it finds it changed.
    pub(crate) fn settle_abandoned(&mut self) {
        let at = self.last_renewed;
        self.end(
            FAILED,
            Some(("InternalServerError", STOPPED_PROCESS.to_string())),
            at,
        );
        self.nonce = new_nonce(self.nonce);
    }

    /// The operation as an answer describes it.
    pub(crate) fn description(&self, view: View) -> BulkOperationDescription {
        let ended = !self.running();
        let (end_time, usage, bytes) = match view {
            View::Start => (None, None, false),
            View::Replay => (self.end_time, None, ended),
            View::Describe => (
                self.end_time,
                ended.then(|| vec![self.usage.report(&self.table_name)]),
                ended,
            ),
        };
        // The byte counts appear once an operation has ended with its input
        // listed, and not for a cancelled one or one an added index failed,
        // as DynamoDB showed them.
        let bytes = bytes
            && self.status != CANCELLED
            && self.failure_code.as_deref() != Some("ResourceInUseException");
        let total = self.total_input_bytes.filter(|_| bytes);
        let (failure_code, failure_message) = if ended {
            (self.failure_code.clone(), self.failure_message.clone())
        } else {
            (None, None)
        };
        BulkOperationDescription {
            bulk_operation_arn: self.arn(),
            bulk_operation_status: if view == View::Start {
                IN_PROGRESS.to_string()
            } else {
                self.status.clone()
            },
            table_details: vec![BulkOperationTableDetail {
                table_name: self.table_name.clone(),
                table_id: self.table_id.clone(),
            }],
            client_token: Some(self.client_token.clone()),
            input_s3_configuration: self.input.clone(),
            output_s3_configuration: self.output.clone(),
            start_time: self.start_time,
            end_time,
            processed_item_count: if view == View::Start {
                0
            } else {
                self.processed_item_count
            },
            processed_input_bytes: total,
            total_input_bytes: total,
            bulk_operation_usage: usage,
            failed_item_count: if view == View::Start {
                0
            } else {
                self.failed_item_count
            },
            failure_code,
            failure_message,
            max_write_request_units: self.max_write_request_units,
            performance_tier: self.performance_tier.clone(),
        }
    }
}

/// `secs` to the millisecond, as DynamoDB gives an operation's times.
fn millis(secs: f64) -> f64 {
    (secs * 1000.0).floor() / 1000.0
}

/// Whether `row` is still running, as `engine` can tell at `now`.
pub(crate) fn liveness(row: &OperationRow, engine: &EngineState, now: f64) -> Liveness {
    if !row.running() {
        return Liveness::Ended;
    }
    let live = if row.owner == engine.owner() {
        engine.is_running(&row.id)
    } else {
        now <= row.lease_until
    };
    if live {
        Liveness::Live
    } else {
        Liveness::Abandoned
    }
}

/// `row` as a read answers it: settled in memory when abandoned, and whether
/// it was.
pub(crate) fn as_it_stands(
    mut row: OperationRow,
    engine: &EngineState,
    now: f64,
) -> (OperationRow, bool) {
    let abandoned = liveness(&row, engine, now) == Liveness::Abandoned;
    if abandoned {
        row.settle_abandoned();
    }
    (row, abandoned)
}

/// The id in a bulk operation ARN, or `None` for a value that isn't one:
/// `arn:aws:dynamodb:<region>:<12 digits>:bulk-operation/<id>`, with an id of
/// the shape Dynoxide gives. Only the id finds an operation; the region and
/// account aren't compared.
pub(crate) fn id_from_arn(arn: &str) -> Option<&str> {
    let mut parts = arn.splitn(6, ':');
    let ok = parts.next() == Some("arn")
        && parts.next() == Some("aws")
        && parts.next() == Some("dynamodb");
    if !ok {
        return None;
    }
    let region = parts.next()?;
    let account = parts.next()?;
    let resource = parts.next()?;
    let region_ok = !region.is_empty()
        && region
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
    let account_ok = account.len() == 12 && account.bytes().all(|b| b.is_ascii_digit());
    let id = resource.strip_prefix("bulk-operation/")?;
    (region_ok && account_ok && crate::actions::is_operation_id(id)).then_some(id)
}

fn decode(value: &str) -> Result<OperationRow> {
    serde_json::from_str(value).map_err(|e| {
        DynoxideError::InternalServerError(format!("a stored bulk operation can't be read: {e}"))
    })
}

/// The operation stored under `id`, if there is one.
pub(crate) async fn load<S: StorageBackend>(storage: &S, id: &str) -> Result<Option<OperationRow>> {
    storage
        .get_record(&sql_builders::record_key(KIND, id))
        .await?
        .map(|value| decode(&value))
        .transpose()
}

/// Every stored operation, in id order, which is start order.
pub(crate) async fn all<S: StorageBackend>(storage: &S) -> Result<Vec<OperationRow>> {
    storage
        .list_records(KIND)
        .await?
        .iter()
        .map(|(_, value)| decode(value))
        .collect()
}

/// Store `row`, replacing what was stored under its id.
pub(crate) async fn store<S: StorageBackend>(storage: &S, row: &OperationRow) -> Result<()> {
    let json = serde_json::to_string(row)
        .map_err(|e| DynoxideError::InternalServerError(e.to_string()))?;
    storage
        .set_record(&sql_builders::record_key(KIND, &row.id), Some(&json))
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_arn_gives_its_id_only_when_it_has_the_whole_shape() {
        let id = "01796228296813-0a1b2c3d";
        for good in [
            format!("arn:aws:dynamodb:eu-west-2:123456789012:bulk-operation/{id}"),
            format!("arn:aws:dynamodb:us-west-2:000000000000:bulk-operation/{id}"),
        ] {
            assert_eq!(id_from_arn(&good), Some(id), "{good}");
        }
        for bad in [
            "abc".to_string(),
            format!("arn:aws:dynamodb:eu-west-2:12345678901:bulk-operation/{id}"),
            format!("arn:aws:dynamodb::123456789012:bulk-operation/{id}"),
            format!("arn:aws:dynamodb:eu-west-2:123456789012:backup/{id}"),
            "arn:aws:dynamodb:eu-west-2:123456789012:bulk-operation/nope".to_string(),
            format!("arn:aws:s3:eu-west-2:123456789012:bulk-operation/{id}"),
            format!("arn:aws:dynamodb:eu-west-2:123456789012:bulk-operation/{id}/x"),
        ] {
            assert_eq!(id_from_arn(&bad), None, "{bad}");
        }
    }

    #[test]
    fn usage_reports_the_table_and_secondary_indexes_together_and_vectors_apart() {
        let mut usage = Usage {
            table: 2048,
            gsi: Some(BTreeMap::from([("g".to_string(), 1024)])),
            lsi: Some(BTreeMap::from([("l".to_string(), 1100)])),
            vector: Some(BTreeMap::from([("v".to_string(), 40)])),
        };
        usage.add(&Usage {
            table: 1024,
            ..Usage::default()
        });
        let report = usage.report("Tbl");
        assert_eq!(report.bulk_put_bytes, 3072 + 1024 + 1100);
        assert_eq!(report.table.bulk_put_bytes, 3072);
        assert_eq!(
            report.vector_indexes.unwrap()["v"].bulk_put_vector_bytes,
            40
        );
    }
}
