use crate::actions::helpers;
use crate::errors::{DynoxideError, Result};
use crate::storage_backend::StorageBackend;
use crate::types::{self, AttributeValue, Item};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Default, Deserialize)]
#[serde(try_from = "BatchWriteItemWire")]
pub struct BatchWriteItemRequest {
    #[serde(rename = "RequestItems")]
    pub request_items: HashMap<String, Vec<WriteRequest>>,
    #[serde(rename = "ReturnConsumedCapacity", default)]
    pub return_consumed_capacity: Option<String>,
    #[serde(rename = "ReturnItemCollectionMetrics", default)]
    pub return_item_collection_metrics: Option<String>,
}

/// The request as it is read, with every member DynamoDB tells apart when it
/// is missing or null held as an `Option`: `RequestItems`, each table's list
/// of write requests, each write request, and each put's `Item` and delete's
/// `Key`. A member of the wrong JSON type still fails the read, wherever it is
/// written, ahead of the checks on missing and null members (captured
/// eu-west-2 and us-east-1, 11 and 12 November 2026).
#[derive(Deserialize)]
struct BatchWriteItemWire {
    #[serde(rename = "RequestItems", default)]
    request_items: Option<helpers::WrittenTables<Option<Vec<Option<WriteRequestWire>>>>>,
    #[serde(rename = "ReturnConsumedCapacity", default)]
    return_consumed_capacity: Option<String>,
    #[serde(rename = "ReturnItemCollectionMetrics", default)]
    return_item_collection_metrics: Option<String>,
}

/// A write request as it is read. A null `PutRequest` or `DeleteRequest` is
/// read as absent, as DynamoDB reads it (captured eu-west-2 and us-east-1,
/// 13 November 2026).
#[derive(Deserialize)]
struct WriteRequestWire {
    #[serde(rename = "PutRequest", default)]
    put_request: Option<PutRequestWire>,
    #[serde(rename = "DeleteRequest", default)]
    delete_request: Option<DeleteRequestWire>,
}

/// A put as it is read: [`PutRequest`] with its `Item` optional.
#[derive(Deserialize)]
struct PutRequestWire {
    #[serde(rename = "Item", default)]
    item: Option<types::AttributeMap>,
}

/// A delete as it is read: [`DeleteRequest`] with its `Key` optional.
#[derive(Deserialize)]
struct DeleteRequestWire {
    #[serde(rename = "Key", default)]
    key: Option<types::AttributeMap>,
}

/// The serialisation fault one table's entry in `RequestItems` raises when it
/// is read on its own, written as `entry`; `None` when it reads, or fails only
/// a constraint. See `serialization_checks` for the request it decides.
#[cfg(any(
    feature = "http-server",
    feature = "wasm-sqlite",
    feature = "mcp-server",
    feature = "bulk-put",
    test
))]
pub(crate) fn entry_serialization_fault(entry: &str) -> Option<DynoxideError> {
    match crate::serde_errors::deserialize::<Option<Vec<Option<WriteRequestWire>>>>(entry) {
        Err(fault @ DynoxideError::SerializationException(_)) => Some(fault),
        _ => None,
    }
}

impl TryFrom<BatchWriteItemWire> for BatchWriteItemRequest {
    type Error = String;

    /// The checks DynamoDB makes on a missing or null member, in its words
    /// (captured eu-west-2 and us-east-1, 11, 12 and 13 November 2026):
    ///
    /// - A missing or null `RequestItems` is refused alone, ahead of anything
    ///   else.
    /// - A put with no `Item` or a delete with no `Key` is a null member. Its
    ///   fault is listed with the request's other member constraints in the
    ///   older words: the request lists' lengths, with the request echoed in
    ///   its Java model's `toString` (both regions answered this way here on
    ///   13 November, when eu-west-2 worded a list's length differently on
    ///   its own, see [`check_request`]), then the null members, tables in
    ///   the order DynamoDB walks the map, then `ReturnConsumedCapacity` and
    ///   `ReturnItemCollectionMetrics` outside their enums. A table name that
    ///   breaks its constraints is not listed.
    /// - A null list for a table or a null write request is refused alone,
    ///   after those enum faults.
    ///
    /// Every other check is made where it is made for a request that passes
    /// these. The refusal keeps its text whole, since a table name may hold
    /// anything.
    fn try_from(wire: BatchWriteItemWire) -> std::result::Result<Self, String> {
        let refuse = |message: &str| {
            format!(
                "{}{message}",
                crate::serde_errors::VALIDATION_AS_READ_MARKER
            )
        };
        let Some(entries) = wire.request_items else {
            return Err(refuse(
                "The requestItems parameter is required for BatchWriteItem",
            ));
        };
        let tables = entries.walk_order();
        let enum_faults: Vec<String> = crate::validation::return_consumed_capacity_rejection(
            wire.return_consumed_capacity.as_deref(),
        )
        .into_iter()
        .chain(crate::validation::return_item_collection_metrics_rejection(
            wire.return_item_collection_metrics.as_deref(),
        ))
        .collect();

        let mut null_members = Vec::new();
        for (table_name, list) in &tables {
            let requests = list.iter().flatten().enumerate();
            for (i, request) in requests.filter_map(|(i, r)| Some((i + 1, r.as_ref()?))) {
                if request
                    .put_request
                    .as_ref()
                    .is_some_and(|p| p.item.is_none())
                {
                    null_members.push(format!(
                        "Value null at 'requestItems.{table_name}.member.{i}.member.putRequest.item' \
                         failed to satisfy constraint: Member must not be null"
                    ));
                }
                if request
                    .delete_request
                    .as_ref()
                    .is_some_and(|d| d.key.is_none())
                {
                    null_members.push(format!(
                        "Value null at 'requestItems.{table_name}.member.{i}.member.deleteRequest.key' \
                         failed to satisfy constraint: Member must not be null"
                    ));
                }
            }
        }
        if !null_members.is_empty() {
            let lists = || tables.iter().filter_map(|(_, list)| list.as_ref());
            let total_requests: usize = lists().map(Vec::len).sum();
            let mut member_errors = Vec::new();
            if total_requests > 25 || lists().any(Vec::is_empty) {
                member_errors.push(format!(
                    "Value '{}' at 'requestItems' failed to satisfy constraint: {MAP_VALUE_CONSTRAINT}",
                    wire_request_items_echo(&entries)
                ));
            }
            member_errors.extend(null_members);
            member_errors.extend(enum_faults.iter().cloned());
            // DynamoDB lists ten member faults at most.
            member_errors.truncate(10);
            if let Some(message) = crate::validation::format_validation_errors(&member_errors) {
                return Err(refuse(&message));
            }
        }

        for (table_name, list) in &tables {
            let refusal = match list {
                None => format!(
                    "The batch write request list for a table cannot be null or empty: {table_name}"
                ),
                Some(requests) if requests.iter().any(Option::is_none) => {
                    "The batch write request list for a table cannot be null or empty".to_string()
                }
                Some(_) => continue,
            };
            return Err(refuse(
                &crate::validation::format_validation_errors(&enum_faults).unwrap_or(refusal),
            ));
        }

        // Every list, write request, item and key is present by now.
        let request_items = entries
            .0
            .into_iter()
            .filter_map(|(table_name, list)| {
                let requests = list?
                    .into_iter()
                    .flatten()
                    .map(|request| WriteRequest {
                        put_request: request
                            .put_request
                            .and_then(|put| put.item)
                            .map(|item| PutRequest { item: item.0 }),
                        delete_request: request
                            .delete_request
                            .and_then(|delete| delete.key)
                            .map(|key| DeleteRequest { key: key.0 }),
                    })
                    .collect();
                Some((table_name, requests))
            })
            .collect();
        Ok(BatchWriteItemRequest {
            request_items,
            return_consumed_capacity: wire.return_consumed_capacity,
            return_item_collection_metrics: wire.return_item_collection_metrics,
        })
    }
}

/// The constraint on each of `RequestItems`' lists, as DynamoDB words it.
const MAP_VALUE_CONSTRAINT: &str = "Map value must satisfy constraint: \
     [Member must have length less than or equal to 25, \
     Member must have length greater than or equal to 1]";

#[derive(Debug, Default, Deserialize)]
pub struct WriteRequest {
    #[serde(rename = "PutRequest", default)]
    pub put_request: Option<PutRequest>,
    #[serde(rename = "DeleteRequest", default)]
    pub delete_request: Option<DeleteRequest>,
}

#[derive(Debug, Default, Deserialize)]
pub struct PutRequest {
    #[serde(
        rename = "Item",
        deserialize_with = "crate::types::deserialize_required_attribute_map"
    )]
    pub item: Item,
}

#[derive(Debug, Default, Deserialize)]
pub struct DeleteRequest {
    #[serde(
        rename = "Key",
        deserialize_with = "crate::types::deserialize_required_attribute_map"
    )]
    pub key: HashMap<String, AttributeValue>,
}

#[derive(Debug, Default, Serialize)]
pub struct BatchWriteItemResponse {
    #[serde(rename = "UnprocessedItems")]
    pub unprocessed_items: HashMap<String, serde_json::Value>,
    #[serde(rename = "ConsumedCapacity", skip_serializing_if = "Option::is_none")]
    pub consumed_capacity: Option<Vec<crate::types::ConsumedCapacity>>,
    #[serde(
        rename = "ItemCollectionMetrics",
        skip_serializing_if = "Option::is_none"
    )]
    pub item_collection_metrics: Option<HashMap<String, Vec<crate::types::ItemCollectionMetrics>>>,
}

/// Fold one item's per-index units into the running per-table totals. A batch
/// reports the sum across its items, and an index no item in the batch touched
/// stays absent rather than appearing as a zero.
fn accumulate_index_units(
    totals: &mut HashMap<String, HashMap<String, f64>>,
    table_name: &str,
    units: &HashMap<String, f64>,
) {
    if units.is_empty() {
        return;
    }
    let table_entry = totals.entry(table_name.to_string()).or_default();
    for (index_name, units) in units {
        *table_entry.entry(index_name.clone()).or_insert(0.0) += units;
    }
}

/// The request-level checks, in the order eu-west-2 reported them on 13
/// November 2026: an empty `RequestItems`; then each table's request list that
/// is empty or holds more than 25, alone; then more than 25 requests in all,
/// alone; then a table name that breaks its constraints together with
/// ReturnConsumedCapacity and ReturnItemCollectionMetrics outside their enums.
/// eu-west-2 answered three of these requests in other words on 29 November
/// 2026. Each check below says which words it gives and what was captured for
/// them.
///
/// Also run on the request-parsing path for a body nested too deep to decode,
/// so a member error there is still reported ahead of the nesting error.
///
/// `spellings` holds how the request spelled each table whose ARN has been
/// swapped for its bare name, and is empty for a request checked as it was
/// sent. An echo of the request prints each table as it was sent. Not captured
/// for a table given by a sound ARN: the captured echoes for a faulty ARN key
/// print the key as sent.
pub(crate) fn check_request(
    request: &BatchWriteItemRequest,
    spellings: &crate::table_arn::Spellings,
) -> Result<()> {
    // An empty RequestItems is refused in the words of a missing one, with no
    // envelope, where BatchGetItem gives a length error in the standard
    // envelope (captured eu-west-2, 29 November 2026, for the body
    // `{"RequestItems": {}}`). DynamoDB has given both answers to that body:
    // on 11 and 12 November 2026 eu-west-2 gave BatchGetItem's envelope each
    // time it was sent, and us-east-1 gave the envelope to one capture and
    // this sentence to another. Dynoxide follows eu-west-2's latest.
    //
    // Not captured: an empty map beside a ReturnConsumedCapacity or
    // ReturnItemCollectionMetrics outside its enum, which gets this sentence
    // too. The same map given by position, the body `[{}]`, has not been sent
    // since 12 November and keeps the answer captured for it, see
    // [`empty_request_items_by_position`].
    if request.request_items.is_empty() {
        return Err(DynoxideError::ValidationException(
            "The requestItems parameter is required for BatchWriteItem".to_string(),
        ));
    }

    let enum_faults: Vec<String> = crate::validation::return_consumed_capacity_rejection(
        request.return_consumed_capacity.as_deref(),
    )
    .into_iter()
    .chain(crate::validation::return_item_collection_metrics_rejection(
        request.return_item_collection_metrics.as_deref(),
    ))
    .collect();
    let all_names_valid = request
        .request_items
        .keys()
        .all(|name| crate::validation::member_table_name_is_valid(name));

    // The tables whose request list is empty or holds more than 25, in the
    // order of `helpers::length_fault_order`, each with whether it is over.
    let faulty_lists: Vec<(&str, bool)> =
        helpers::length_fault_order(request.request_items.keys().map(String::as_str))
            .into_iter()
            .filter_map(|table_name| match request.request_items[table_name].len() {
                0 => Some((table_name, false)),
                requests if requests > 25 => Some((table_name, true)),
                _ => None,
            })
            .collect();

    // One list over 25, as the request's only fault, is reported once for the
    // whole map, with the request echoed in its Java model's `toString`.
    // Captured on 29 November 2026 for 26 puts to one table:
    //
    // - us-west-2 gave this text in full, each attribute value printed with
    //   its sixteen fields.
    // - eu-west-2 gave the same form. Only the last 3,000 characters of its
    //   answer were kept, which hold the end of the echo and the constraint.
    //   It printed each attribute value as an object identity
    //   (`AttributeValue@c58d821b`), which nothing can reproduce, so the
    //   values here are printed as us-west-2 printed them.
    //
    // On 13 November 2026 eu-west-2 gave this request the form below, with no
    // echo, and us-east-1 gave this one. Not captured: the order of the
    // tables in the echo when the request holds more than one.
    //
    // "Only fault" counts the faults reported with or ahead of a list's
    // length: another list at fault, an enum, a table name, and the null
    // members refused before this is reached. A fault checked after the
    // length, such as a duplicate key or a write request holding both a put
    // and a delete, was never reached before and still isn't, so it doesn't
    // change the form. Not captured: any such request, bar one. The table of
    // us-east-1's request on 13 November didn't exist and the 29 November
    // table did, and both got this form.
    if let [(_, true)] = faulty_lists[..]
        && enum_faults.is_empty()
        && all_names_valid
    {
        return Err(DynoxideError::ValidationException(
            crate::validation::envelope_message(&format!(
                "Value '{}' at 'requestItems' failed to satisfy constraint: {MAP_VALUE_CONSTRAINT}",
                request_items_java_echo(&request.request_items, spellings)
            )),
        ));
    }

    // Every other request with such a list is answered as eu-west-2 answered
    // on 13 November 2026: a fault of its own for each such table up to ten,
    // with no echo, reported ahead of and without the enum faults or a table
    // name that breaks its constraints. That is an empty list, two or more
    // lists at fault, and a list over 25 beside an enum fault or a malformed
    // table name. us-east-1 gave the echoed form above for these that day,
    // listed with the enum faults. Not captured since: none of these was sent
    // on 29 November, when eu-west-2's answer to the one list over 25 had
    // changed, so its answer to them may have changed too.
    let mut length_faults: Vec<String> = faulty_lists
        .iter()
        .map(|(table_name, over)| {
            let bound = if *over {
                "less than or equal to 25"
            } else {
                "greater than or equal to 1"
            };
            format!(
                "Value at 'RequestItems.{table_name}.member' failed to satisfy constraint: \
                 Member must have length {bound}"
            )
        })
        .collect();
    // DynamoDB lists ten member faults at most.
    length_faults.truncate(10);
    if let Some(msg) = crate::validation::format_validation_errors(&length_faults) {
        return Err(DynoxideError::ValidationException(msg));
    }

    // More than 25 requests across tables that each hold 25 or fewer is
    // refused alone, with no envelope (captured eu-west-2 and us-east-1,
    // 13 November 2026). A ReturnConsumedCapacity or
    // ReturnItemCollectionMetrics outside its enum is reported ahead of it,
    // without a table name that breaks its constraints, and a key written
    // twice, an item that doesn't fit its table and a table that doesn't
    // exist come after it (captured eu-west-2 and us-west-2, 2026-11-30, for
    // 13 puts to each of two tables). Not captured: a malformed table name
    // beside the count, which gets the count.
    let total_requests: usize = request.request_items.values().map(Vec::len).sum();
    if total_requests > 25 {
        return Err(DynoxideError::ValidationException(
            crate::validation::format_validation_errors(&enum_faults).unwrap_or_else(|| {
                "Too many items requested for the BatchWriteItem call".to_string()
            }),
        ));
    }

    // A table name that breaks its constraints is a constraint on the
    // RequestItems map's keys, reported once for the map with the request
    // echoed, ahead of the enum faults and listed with them. The echo's form
    // is the one eu-west-2 last gave each shape:
    //
    // - As the only fault, the request is echoed in its Java model's
    //   `toString`. Captured eu-west-2, 29 November 2026, for one request: a
    //   put of an empty item to the name `ab`. Every other request with this
    //   as its only fault follows from that one, and an item that isn't empty
    //   prints each value with its fields, as us-east-1 printed them on 13
    //   November 2026. eu-west-2 echoed such requests as JSON on 12 and 13
    //   November 2026, when us-east-1 gave each form to different requests.
    //   A key that is a table's ARN with a fault in it is echoed in this form
    //   too, under the constraint `table_arn::request_items_key_constraint`
    //   gives it (captured 29 November 2026, for a put of one item under each
    //   of five faulty ARNs).
    // - Beside an enum fault, the request is echoed as JSON (captured
    //   eu-west-2, 13 November 2026). No later answer to this shape has been
    //   captured.
    //
    // Not captured as a rule: no capture shows the form depending on the enum
    // fault. The two forms are what was last captured for each shape, and
    // DynamoDB may give one form to both.
    let member_errors: Vec<String> = (!all_names_valid)
        .then(|| {
            // No ARN has been swapped for its name when a key is at fault,
            // so there is nothing for `spellings` to restore here.
            let echo = if enum_faults.is_empty() {
                request_items_java_echo(&request.request_items, spellings)
            } else {
                request_items_json_echo(&request.request_items)
            };
            format!(
                "Value '{echo}' at 'requestItems' failed to satisfy constraint: {}",
                crate::table_arn::request_items_key_constraint(request.request_items.keys())
            )
        })
        .into_iter()
        .chain(enum_faults)
        .collect();
    if let Some(msg) = crate::validation::format_validation_errors(&member_errors) {
        return Err(DynoxideError::ValidationException(msg));
    }

    Ok(())
}

/// The refusal for an empty `RequestItems` given by position, the body
/// `[{}]`: a length error in the standard envelope, as BatchGetItem answers an
/// empty map (captured eu-west-2, 11 and 12 November 2026; us-east-1 refused
/// the body as an array). The same map given as an object got this answer
/// then too, and the words of a missing member on 29 November 2026 (see
/// [`check_request`]). The positional body was not sent again, so it keeps
/// the answer captured for it. Not captured: whether it has moved as well,
/// and the empty map by position beside the body's other members
/// (`[{}, "TOTAL"]`), which gets this answer too, as it did before.
#[cfg(any(
    feature = "http-server",
    feature = "wasm-sqlite",
    feature = "mcp-server",
    feature = "bulk-put",
    test
))]
pub(crate) fn empty_request_items_by_position() -> DynoxideError {
    DynoxideError::ValidationException(
        "1 validation error detected: Value at 'RequestItems' failed to satisfy constraint: \
         Member must have length greater than or equal to 1"
            .to_string(),
    )
}

/// The `RequestItems` map echoed in its Java model's `toString`, as
/// [`wire_request_items_echo`] prints it, for a request already read: every
/// list, write request, item and key is present. Each table is printed as
/// `spellings` says the request spelled it, and the tables are in order of
/// that spelling. Bounded by [`ECHO_LIMIT`].
fn request_items_java_echo(
    request_items: &HashMap<String, Vec<WriteRequest>>,
    spellings: &crate::table_arn::Spellings,
) -> String {
    fn write(
        out: &mut dyn std::fmt::Write,
        request_items: &HashMap<String, Vec<WriteRequest>>,
        spellings: &crate::table_arn::Spellings,
    ) -> std::fmt::Result {
        let mut tables: Vec<(&str, &Vec<WriteRequest>)> = request_items
            .iter()
            .map(|(table_name, requests)| (spellings.of(table_name), requests))
            .collect();
        tables.sort_by(|a, b| a.0.cmp(b.0));
        out.write_str("{")?;
        for (i, (table_name, requests)) in tables.into_iter().enumerate() {
            if i > 0 {
                out.write_str(", ")?;
            }
            write!(out, "{table_name}=[")?;
            for (j, request) in requests.iter().enumerate() {
                if j > 0 {
                    out.write_str(", ")?;
                }
                write_write_request(
                    out,
                    request.put_request.as_ref().map(|put| Some(&put.item)),
                    request
                        .delete_request
                        .as_ref()
                        .map(|delete| Some(&delete.key)),
                )?;
            }
            out.write_str("]")?;
        }
        out.write_str("}")
    }
    let mut out = BoundedEcho::new();
    let _ = write(&mut out, request_items, spellings);
    out.finish()
}

/// The `RequestItems` map echoed as JSON, as eu-west-2 echoed it for a table
/// name that breaks its constraints on 12 and 13 November 2026, and the echo
/// still given beside an enum fault (see [`check_request`]): each write
/// request as it is written on the wire, with tables and every map's members
/// in order of name, as BatchGetItem's echo is. Bounded by [`ECHO_LIMIT`].
fn request_items_json_echo(request_items: &HashMap<String, Vec<WriteRequest>>) -> String {
    let echo: serde_json::Map<String, serde_json::Value> = request_items
        .iter()
        .map(|(table_name, requests)| {
            let requests = requests
                .iter()
                .map(|request| {
                    let mut members = serde_json::Map::new();
                    if let Some(ref put) = request.put_request {
                        members.insert(
                            "PutRequest".to_string(),
                            serde_json::json!({ "Item": put.item }),
                        );
                    }
                    if let Some(ref delete) = request.delete_request {
                        members.insert(
                            "DeleteRequest".to_string(),
                            serde_json::json!({ "Key": delete.key }),
                        );
                    }
                    serde_json::Value::Object(members)
                })
                .collect();
            (table_name.clone(), serde_json::Value::Array(requests))
        })
        .collect();
    bound_echo(crate::sorted_json(serde_json::Value::Object(echo)).to_string())
}

/// A table's secondary index definitions, and the attribute definitions its
/// vector indexes are read with, as a batch's writes to it use them.
type IndexDefs = (
    Vec<super::gsi::GsiDef>,
    Vec<super::lsi::LsiDef>,
    Vec<types::VectorIndex>,
    Vec<types::AttributeDefinition>,
);

fn parse_index_defs(meta: &crate::storage::TableMetadata) -> Result<IndexDefs> {
    Ok((
        super::gsi::parse_gsi_defs(meta)?,
        super::lsi::parse_lsi_defs(meta)?,
        super::vector_index::parse_vector_defs(meta)?,
        super::vector_index::parse_attr_defs(meta)?,
    ))
}

pub async fn execute<S: StorageBackend>(
    storage: &S,
    mut request: BatchWriteItemRequest,
) -> Result<BatchWriteItemResponse> {
    first_unreadable_value(&request)?;
    // Tables keyed by ARN are worked on by their bare names from here, and
    // the answer keys each table the way the request did. Another account's
    // ARN is refused here, ahead of every other fault in the request
    // (captured eu-west-2 and us-west-2, 2026-11-30).
    let spellings = crate::table_arn::resolve_keys(
        &mut request.request_items,
        crate::table_arn::AnotherAccount::RefusedUpFront,
    )?;
    let mut response = execute_by_name(storage, request, &spellings).await?;
    response.unprocessed_items = spellings.rekey(response.unprocessed_items);
    response.item_collection_metrics = response
        .item_collection_metrics
        .map(|metrics| spellings.rekey(metrics));
    spellings.echo(&mut response.consumed_capacity);
    Ok(response)
}

/// The number or `{"NULL": false}` in an item or a key that the request
/// reader would have refused, for a request built in Rust rather than read
/// from JSON. The reader refuses it as it reads the request, so it comes
/// before every other fault, and the first it meets is the one refused:
/// table by table in [`reader_order`](crate::validation::reader_order), each
/// table's requests in order. This reader is on the older layer, whose
/// number rule is applied, and the NULL's refusal has no envelope here, as
/// over HTTP.
fn first_unreadable_value(request: &BatchWriteItemRequest) -> Result<()> {
    let tables: Vec<&str> = request.request_items.keys().map(String::as_str).collect();
    for at in crate::validation::reader_order(&tables) {
        for wr in &request.request_items[tables[at]] {
            let put = wr.put_request.as_ref().map(|put| &put.item);
            let delete = wr.delete_request.as_ref().map(|delete| &delete.key);
            for map in put.into_iter().chain(delete) {
                let layer = crate::validation::ValueLayer::Older;
                crate::validation::first_unreadable_in_map(map, layer).map_err(|e| match e {
                    DynoxideError::EnvelopedValidation(message) => {
                        DynoxideError::ValidationException(message)
                    }
                    other => other,
                })?;
            }
        }
    }
    Ok(())
}

async fn execute_by_name<S: StorageBackend>(
    storage: &S,
    mut request: BatchWriteItemRequest,
    spellings: &crate::table_arn::Spellings,
) -> Result<BatchWriteItemResponse> {
    const MAX_REQUEST_SIZE: usize = 16 * 1024 * 1024; // 16MB

    check_request(&request, spellings)?;

    // --- Pre-table validations ---
    // DynamoDB validates attribute values, item size, and empty write requests
    // BEFORE checking table existence.

    // An empty attribute name in an item or a key is refused bare, before
    // anything else here, a missing table included (captured in ten regions).
    let empty_name = request.request_items.values().flatten().any(|wr| {
        wr.put_request
            .as_ref()
            .is_some_and(|put| crate::empty_names::map_has_empty_name(&put.item))
            || wr
                .delete_request
                .as_ref()
                .is_some_and(|delete| crate::empty_names::map_has_empty_name(&delete.key))
    });
    if empty_name {
        return Err(crate::empty_names::bare());
    }
    for write_requests in request.request_items.values() {
        for wr in write_requests {
            // A write request holds exactly one of a put and a delete; one
            // holding both is refused in the same words as one holding
            // neither (captured eu-west-2 and us-east-1, 11 November 2026).
            if wr.put_request.is_some() == wr.delete_request.is_some() {
                return Err(DynoxideError::ValidationException(
                    "Supplied AttributeValue has more than one datatypes set, must contain exactly one of the supported datatypes".to_string(),
                ));
            }
            if let Some(ref put_req) = wr.put_request {
                // Validate attribute values (empty strings, empty sets, invalid numbers)
                crate::validation::validate_item_attribute_values(&put_req.item)?;

                // Validate item size before table lookup
                let size = types::item_size(&put_req.item);
                if size > types::MAX_ITEM_SIZE {
                    return Err(DynoxideError::ValidationException(
                        "Item size has exceeded the maximum allowed size".to_string(),
                    ));
                }
            }
            if let Some(ref del_req) = wr.delete_request {
                crate::validation::validate_item_attribute_values(&del_req.key)?;
            }
        }
    }

    // Validate aggregate request size
    let total_size: usize = request
        .request_items
        .values()
        .flat_map(|wrs| wrs.iter())
        .map(|wr| {
            if let Some(ref put_req) = wr.put_request {
                types::item_size(&put_req.item)
            } else if let Some(ref del_req) = wr.delete_request {
                types::item_size(&del_req.key)
            } else {
                0
            }
        })
        .sum();
    if total_size > MAX_REQUEST_SIZE {
        return Err(DynoxideError::ValidationException(
            "Item collection too large: aggregate size of items in BatchWriteItem exceeds 16MB limit".to_string(),
        ));
    }

    // Validate: no duplicate keys across all operations
    {
        let mut seen_keys: std::collections::HashSet<(String, String, String)> =
            std::collections::HashSet::new();
        // The tables with a secondary index, kept for the pass below.
        let mut indexed = Vec::new();
        for (table_name, write_requests) in &request.request_items {
            let meta = helpers::require_table_for_item_op(storage, table_name).await?;
            let key_schema = helpers::parse_key_schema(&meta)?;
            for wr in write_requests {
                // Validate keys BEFORE extract_key_strings: that helper returns
                // InternalServerError (HTTP 500) for a missing partition or sort
                // key, but a key-less request is client input and must surface as
                // a 400 ValidationException. Mirrors put_item.rs, which validates
                // before extracting.
                let key_item = if let Some(ref put) = wr.put_request {
                    require_key_attributes(&put.item, &key_schema)?;
                    helpers::validate_item_keys_for_batch(&put.item, &key_schema, &meta)?;
                    &put.item
                } else if let Some(ref del) = wr.delete_request {
                    helpers::validate_key_only(&del.key, &key_schema)?;
                    &del.key
                } else {
                    continue;
                };
                let (pk, sk) = helpers::extract_key_strings(key_item, &key_schema)?;
                let key = (table_name.clone(), pk, sk);
                if !seen_keys.insert(key) {
                    return Err(DynoxideError::ValidationException(
                        "Provided list of item keys contains duplicates".to_string(),
                    ));
                }
            }
            if meta.gsi_definitions.is_some() || meta.lsi_definitions.is_some() {
                indexed.push((table_name, meta, key_schema));
            }
        }

        // Two limits DynamoDB was captured holding a BatchWriteItem to in
        // eu-west-2 on 2026-11-29, each on a batch with nothing else wrong:
        // an item's entries in the table's local secondary indexes count
        // towards its 400KB (one ALL-projected index), and a secondary index
        // key value is held to the size of a key (a 2,049-byte partition key
        // of a global index). Where they sit among a batch's other faults was
        // not captured, so they are checked in a pass of their own after
        // every other check on every request: a batch with another fault as
        // well, in any table, gets the answer it always got. No item of the
        // batch has been written yet. A table without a secondary index is
        // not visited. The tables are taken in name order, so a batch over
        // either limit in two tables gets the same answer each time it is
        // sent.
        indexed.sort_by_key(|(table_name, _, _)| *table_name);
        for (table_name, meta, key_schema) in &indexed {
            let puts = request.request_items[*table_name]
                .iter()
                .filter_map(|wr| wr.put_request.as_ref());
            for put in puts {
                if meta.lsi_definitions.is_some()
                    && helpers::over_limit_with_local_index_entries(
                        &put.item,
                        types::item_size(&put.item),
                        meta,
                        key_schema,
                    )?
                {
                    return Err(DynoxideError::ValidationException(
                        "Item size has exceeded the maximum allowed size".to_string(),
                    ));
                }
                helpers::refuse_oversized_index_keys(&put.item, meta, key_schema, None)?;
            }
        }
    }

    // Track per-table secondary index capacity and affected partition keys for
    // deferred metrics
    let mut table_gsi_units: HashMap<String, HashMap<String, f64>> = HashMap::new();
    let mut table_lsi_units: HashMap<String, HashMap<String, f64>> = HashMap::new();
    // Vector replication is billed in bytes, so it accumulates on its own map
    // and never joins the unit totals.
    let mut table_vector_bytes: HashMap<String, HashMap<String, f64>> = HashMap::new();
    // Track per-table WCU (table-level, excludes GSI)
    let mut table_wcu: HashMap<String, f64> = HashMap::new();
    // Collect unique (table, pk_str, pk_attr, pk_value) for deferred metrics computation
    let mut affected_partitions: Vec<(String, String, String, AttributeValue)> = Vec::new();

    for (table_name, write_requests) in &mut request.request_items {
        let mut meta = helpers::require_table_for_item_op(storage, table_name).await?;
        let key_schema = helpers::parse_key_schema(&meta)?;
        // Parse the index definitions once per table: the maintain helpers'
        // meta-accepting forms deserialise the JSON on every call, which for
        // a 25-item batch against one table would repeat the work per item.
        // They are parsed again, for this item and the rest, when a write
        // finds the table's indexes changed since.
        let (mut gsi_defs, mut lsi_defs, mut vector_defs, mut attr_defs) = parse_index_defs(&meta)?;
        // Whether `meta` is no longer the row the checks before this loop
        // were made against.
        let mut reread = false;

        for wr in write_requests {
            if let Some(ref mut put_req) = wr.put_request {
                // Validate keys
                helpers::validate_item_keys_for_batch(&put_req.item, &key_schema, &meta)?;
                if reread {
                    helpers::refuse_oversized_index_keys(&put_req.item, &meta, &key_schema, None)?;
                }

                // Validate attribute values (empty strings, empty sets)
                crate::validation::validate_item_attribute_values(&put_req.item)?;

                // Normalize sets (deduplication)
                crate::validation::normalize_item_sets(&mut put_req.item);

                // Validate item size, by the number rule, as DynamoDB does
                if types::item_size(&put_req.item) > types::MAX_ITEM_SIZE {
                    return Err(DynoxideError::ValidationException(
                        "Item size has exceeded the maximum allowed size".to_string(),
                    ));
                }
                // What the row records and the write is charged: the billed
                // size, with a vector attribute at 4 bytes per dimension.
                let mut size = types::billed_item_size(&put_req.item, &vector_defs);

                // TODO: validation must precede this call -- if reaching this line, caller has already validated keys.
                let (pk, sk) = helpers::extract_key_strings(&put_req.item, &key_schema)?;
                let item_json = serde_json::to_string(&put_req.item)
                    .map_err(|e| DynoxideError::InternalServerError(e.to_string()))?;
                // Base write + index fan-out + stream are one atomic unit per
                // item: a mid-fan-out failure rolls this item's write back.
                // BatchWriteItem items are independent, so this is one
                // transaction per write request.
                let (old_size, gsi_units, lsi_units, vector_bytes) =
                    helpers::with_write_transaction(storage, async {
                        if let Some(current) =
                            helpers::changed_table_in_write(storage, &meta).await?
                        {
                            helpers::validate_item_keys_for_batch(
                                &put_req.item,
                                &key_schema,
                                &current,
                            )?;
                            helpers::refuse_oversized_index_keys(
                                &put_req.item,
                                &current,
                                &key_schema,
                                None,
                            )?;
                            (gsi_defs, lsi_defs, vector_defs, attr_defs) =
                                parse_index_defs(&current)?;
                            size = types::billed_item_size(&put_req.item, &vector_defs);
                            meta = current;
                            reread = true;
                        }
                        let old_json = storage
                            .put_item(meta.data_table(), &pk, &sk, &item_json, size)
                            .await?;
                        let old_item: Option<Item> =
                            old_json.and_then(|j| serde_json::from_str(&j).ok());
                        let target = super::gsi::IndexWrite {
                            meta: &meta,
                            pk: &pk,
                            sk: &sk,
                            pk_attr: &key_schema.partition_key,
                            sk_attr: key_schema.sort_key.as_deref(),
                            old_item: old_item.as_ref(),
                            capacity_mode: request.return_consumed_capacity.as_deref(),
                        };
                        let gsi_units = super::gsi::maintain_gsis_after_write_with_defs(
                            storage,
                            &gsi_defs,
                            &target,
                            &put_req.item,
                        )
                        .await?;
                        let lsi_units = super::lsi::maintain_lsis_after_write_with_defs(
                            storage,
                            &lsi_defs,
                            &target,
                            &put_req.item,
                        )
                        .await?;
                        let vector_bytes =
                            super::vector_index::maintain_vector_indexes_after_write_with_defs(
                                storage,
                                &vector_defs,
                                &attr_defs,
                                &target,
                                &put_req.item,
                                false,
                            )
                            .await?;
                        crate::streams::record_stream_event(
                            storage,
                            &meta,
                            old_item.as_ref(),
                            Some(&put_req.item),
                        )
                        .await?;
                        Ok((
                            old_item
                                .as_ref()
                                .map(|old| types::billed_item_size(old, &vector_defs)),
                            gsi_units,
                            lsi_units,
                            vector_bytes,
                        ))
                    })
                    .await?;

                // Accumulate WCU on the larger of the displaced and new images
                *table_wcu.entry(table_name.clone()).or_insert(0.0) +=
                    types::table_write_capacity_units(old_size, Some(size));

                // Accumulate secondary index units per table
                accumulate_index_units(&mut table_gsi_units, table_name, &gsi_units);
                accumulate_index_units(&mut table_lsi_units, table_name, &lsi_units);
                accumulate_index_units(&mut table_vector_bytes, table_name, &vector_bytes);

                // Track affected partition for deferred metrics
                if let Some(pk_val) = put_req.item.get(&key_schema.partition_key) {
                    affected_partitions.push((
                        table_name.clone(),
                        pk.clone(),
                        key_schema.partition_key.clone(),
                        pk_val.clone(),
                    ));
                }
            } else if let Some(ref del_req) = wr.delete_request {
                helpers::validate_key_only(&del_req.key, &key_schema)?;
                // TODO: validation must precede this call -- if reaching this line, caller has already validated keys.
                let (pk, sk) = helpers::extract_key_strings(&del_req.key, &key_schema)?;

                // Base delete + index fan-out + stream are one atomic unit per item.
                let (old_item, gsi_units, lsi_units, vector_bytes) =
                    helpers::with_write_transaction(storage, async {
                        if let Some(current) =
                            helpers::changed_table_in_write(storage, &meta).await?
                        {
                            (gsi_defs, lsi_defs, vector_defs, attr_defs) =
                                parse_index_defs(&current)?;
                            meta = current;
                            reread = true;
                        }
                        let old_json = storage.delete_item(meta.data_table(), &pk, &sk).await?;
                        let old_item: Option<Item> =
                            old_json.as_ref().and_then(|j| serde_json::from_str(j).ok());
                        let target = super::gsi::IndexWrite {
                            meta: &meta,
                            pk: &pk,
                            sk: &sk,
                            pk_attr: &key_schema.partition_key,
                            sk_attr: key_schema.sort_key.as_deref(),
                            old_item: old_item.as_ref(),
                            capacity_mode: request.return_consumed_capacity.as_deref(),
                        };
                        let gsi_units = super::gsi::maintain_gsis_after_delete_with_defs(
                            storage, &gsi_defs, &target,
                        )
                        .await?;
                        let lsi_units = super::lsi::maintain_lsis_after_delete_with_defs(
                            storage, &lsi_defs, &target,
                        )
                        .await?;
                        let vector_bytes =
                            super::vector_index::maintain_vector_indexes_after_delete_with_defs(
                                storage,
                                &vector_defs,
                                &attr_defs,
                                &target,
                            )
                            .await?;
                        if old_item.is_some() {
                            crate::streams::record_stream_event(
                                storage,
                                &meta,
                                old_item.as_ref(),
                                None,
                            )
                            .await?;
                        }
                        Ok((old_item, gsi_units, lsi_units, vector_bytes))
                    })
                    .await?;

                // Accumulate WCU: based on old item size if it existed, else 1 WCU
                *table_wcu.entry(table_name.clone()).or_insert(0.0) +=
                    types::table_write_capacity_units(
                        old_item
                            .as_ref()
                            .map(|old| types::billed_item_size(old, &vector_defs)),
                        None,
                    );

                // Accumulate secondary index units per table
                accumulate_index_units(&mut table_gsi_units, table_name, &gsi_units);
                accumulate_index_units(&mut table_lsi_units, table_name, &lsi_units);
                accumulate_index_units(&mut table_vector_bytes, table_name, &vector_bytes);

                // Track affected partition for deferred metrics
                if let Some(pk_val) = del_req.key.get(&key_schema.partition_key) {
                    affected_partitions.push((
                        table_name.clone(),
                        pk.clone(),
                        key_schema.partition_key.clone(),
                        pk_val.clone(),
                    ));
                }
            } else {
                return Err(DynoxideError::ValidationException(
                    "WriteRequest must contain either PutRequest or DeleteRequest".to_string(),
                ));
            }
        }
    }

    // Build consumed capacity per table using pre-tracked WCU
    let consumed_capacity = if matches!(
        request.return_consumed_capacity.as_deref(),
        Some("TOTAL") | Some("INDEXES")
    ) {
        let mut caps = Vec::new();
        for table_name in request.request_items.keys() {
            let total_wcu = table_wcu.get(table_name).copied().unwrap_or(0.0);
            let gsi_units = table_gsi_units.get(table_name).cloned().unwrap_or_default();
            let lsi_units = table_lsi_units.get(table_name).cloned().unwrap_or_default();
            let vector_bytes = table_vector_bytes
                .get(table_name)
                .cloned()
                .unwrap_or_default();
            if let Some(cc) = crate::types::consumed_capacity_with_vector_indexes(
                table_name,
                total_wcu,
                &gsi_units,
                &lsi_units,
                &vector_bytes,
                &request.return_consumed_capacity,
            ) {
                caps.push(cc);
            }
        }
        Some(caps)
    } else {
        None
    };

    // Item collection metrics are computed once per unique (table, pk), deferred from the write loop
    let mut all_item_collection_metrics: HashMap<String, Vec<crate::types::ItemCollectionMetrics>> =
        HashMap::new();
    if matches!(
        request.return_item_collection_metrics.as_deref(),
        Some("SIZE")
    ) {
        // Deduplicate by (table, pk) to avoid redundant queries
        let mut seen = std::collections::HashSet::new();
        for (tbl, pk_str, pk_attr, pk_val) in &affected_partitions {
            let key = (tbl.as_str(), pk_str.as_str());
            if !seen.insert(key) {
                continue;
            }
            let meta = helpers::require_table(storage, tbl).await?;
            if let Some(icm) = helpers::build_item_collection_metrics(
                storage,
                &meta,
                pk_str,
                pk_attr,
                pk_val,
                &request.return_item_collection_metrics,
            )
            .await?
            {
                all_item_collection_metrics
                    .entry(tbl.clone())
                    .or_default()
                    .push(icm);
            }
        }
    }
    // With SIZE the map is always there, empty when no table in the request
    // has a local secondary index, and a table without one is left out of it
    // (captured eu-west-2 and us-west-2, 2026-11-30).
    let item_collection_metrics = matches!(
        request.return_item_collection_metrics.as_deref(),
        Some("SIZE")
    )
    .then_some(all_item_collection_metrics);

    Ok(BatchWriteItemResponse {
        unprocessed_items: HashMap::new(),
        consumed_capacity,
        item_collection_metrics,
    })
}

/// A put whose item lacks a key attribute is refused with the schema message,
/// where PutItem names the missing key (captured us-east-1 and eu-west-2,
/// 2026-10-09).
fn require_key_attributes(item: &Item, schema: &helpers::KeySchema) -> Result<()> {
    let missing = !item.contains_key(&schema.partition_key)
        || schema
            .sort_key
            .as_ref()
            .is_some_and(|sk| !item.contains_key(sk));
    if missing {
        return Err(DynoxideError::ValidationException(
            "The provided key element does not match the schema".to_string(),
        ));
    }
    Ok(())
}

/// The most of a member a constraint message echoes, in bytes, before the echo
/// is cut. A cut echo is this many bytes (less any partial character at the
/// cut) followed by the three-character `...`.
///
/// DynamoDB echoes the refused member in its Java model's `toString`, which
/// names all sixteen of a value's fields and so runs to about twenty times the
/// request's own size: a rejected request near the 16 MiB body limit would
/// build an echo hundreds of megabytes long. Dynoxide stops the echo here and
/// ends it with `...`. The limit is Dynoxide's own, well above the echo of any
/// ordinary request (26 statements of 8,192 characters echo to about 220 KB);
/// what DynamoDB does with an echo this size has not been captured.
pub(crate) const ECHO_LIMIT: usize = 1024 * 1024;

/// A string that takes writes up to [`ECHO_LIMIT`] bytes and then refuses
/// them, so a formatter writing into it stops as soon as it is full rather than
/// building the whole echo first.
pub(crate) struct BoundedEcho {
    text: String,
    full: bool,
}

impl BoundedEcho {
    pub(crate) fn new() -> Self {
        BoundedEcho {
            text: String::new(),
            full: false,
        }
    }

    /// The echo, ending `...` if it reached the limit.
    pub(crate) fn finish(mut self) -> String {
        if self.full {
            self.text.push_str("...");
        }
        self.text
    }
}

impl std::fmt::Write for BoundedEcho {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        if self.full {
            return Err(std::fmt::Error);
        }
        let room = ECHO_LIMIT - self.text.len();
        if s.len() <= room {
            self.text.push_str(s);
            return Ok(());
        }
        let mut cut = room;
        while !s.is_char_boundary(cut) {
            cut -= 1;
        }
        self.text.push_str(&s[..cut]);
        self.full = true;
        Err(std::fmt::Error)
    }
}

/// Cut an echo already built to [`ECHO_LIMIT`], for an echo that is no larger
/// than the request it comes from.
pub(crate) fn bound_echo(echo: String) -> String {
    let mut out = BoundedEcho::new();
    let _ = std::fmt::Write::write_str(&mut out, &echo);
    out.finish()
}

/// The `RequestItems` map in the older echo, the request object's Java
/// `toString`, which names every field of every value, with a null list, write
/// request, item or key printed `null`. Eleven of twelve regions printed it
/// this way on 2026-10-09 for a request list that was empty or too long and
/// for a table name that broke its constraints. On 13 November 2026 eu-west-2
/// no longer echoed the map for a list's length and echoed it as JSON for a
/// table name, and us-east-1 still gave this echo for both. On 29 November
/// 2026 eu-west-2 gave this echo again, for a table name and for one list
/// too long (see [`check_request`]). On 13 November both regions gave it for
/// a list too long beside a put with no `Item`. Any of these answers may print
/// each attribute value as an object hash instead, so no echo matches every
/// answer byte for byte. Tables are in order of name, where DynamoDB's own
/// order is its map's; attributes follow the Java map's order. Bounded by
/// [`ECHO_LIMIT`].
fn wire_request_items_echo(
    request_items: &helpers::WrittenTables<Option<Vec<Option<WriteRequestWire>>>>,
) -> String {
    let mut out = BoundedEcho::new();
    let _ = write_wire_request_items(&mut out, request_items);
    out.finish()
}

fn write_wire_request_items(
    out: &mut dyn std::fmt::Write,
    request_items: &helpers::WrittenTables<Option<Vec<Option<WriteRequestWire>>>>,
) -> std::fmt::Result {
    let mut tables: Vec<&(String, Option<Vec<Option<WriteRequestWire>>>)> =
        request_items.0.iter().collect();
    tables.sort_by(|a, b| a.0.cmp(&b.0));
    out.write_str("{")?;
    for (i, (table_name, requests)) in tables.into_iter().enumerate() {
        if i > 0 {
            out.write_str(", ")?;
        }
        write!(out, "{table_name}=")?;
        let Some(requests) = requests else {
            out.write_str("null")?;
            continue;
        };
        out.write_str("[")?;
        for (j, request) in requests.iter().enumerate() {
            if j > 0 {
                out.write_str(", ")?;
            }
            match request {
                Some(request) => write_write_request(
                    out,
                    request
                        .put_request
                        .as_ref()
                        .map(|put| put.item.as_ref().map(|item| &item.0)),
                    request
                        .delete_request
                        .as_ref()
                        .map(|delete| delete.key.as_ref().map(|key| &key.0)),
                )?,
                None => out.write_str("null")?,
            }
        }
        out.write_str("]")?;
    }
    out.write_str("}")
}

/// One write request as the Java model prints it: each of its put and delete
/// absent (`None`), present with no item or key (`Some(None)`), or present
/// with one.
fn write_write_request(
    out: &mut dyn std::fmt::Write,
    put: Option<Option<&HashMap<String, AttributeValue>>>,
    delete: Option<Option<&HashMap<String, AttributeValue>>>,
) -> std::fmt::Result {
    let held = |out: &mut dyn std::fmt::Write,
                kind: &str,
                member: &str,
                map: Option<Option<&HashMap<String, AttributeValue>>>|
     -> std::fmt::Result {
        match map {
            Some(map) => {
                write!(out, "{kind}({member}=")?;
                match map {
                    Some(map) => write_java_item(out, map)?,
                    None => out.write_str("null")?,
                }
                out.write_str(", workloadProfileName=null)")
            }
            None => out.write_str("null"),
        }
    };
    out.write_str("WriteRequest(putRequest=")?;
    held(out, "PutRequest", "item", put)?;
    out.write_str(", deleteRequest=")?;
    held(out, "DeleteRequest", "key", delete)?;
    out.write_str(")")
}

/// A map's names in the order the Java model prints them: the iteration order
/// of a hash map sized to its entries (`new HashMap<>(n)`), so 1 name gives
/// two buckets, 2 or 3 give four, 4 to 6 give eight, and so on up, doubling
/// whenever more than three quarters full (captured us-east-1 and eu-west-2,
/// 2026-10-10, for an item's attributes, a nested map and
/// ExpressionAttributeNames, of 1 to 49 names). Names sharing a bucket keep the
/// order they were sent in on DynamoDB, which a decoded map no longer holds;
/// they are taken in order of name.
fn java_map_order<'a, I: Iterator<Item = &'a String>>(names: I) -> Vec<&'a str> {
    let mut names: Vec<&str> = names.map(String::as_str).collect();
    names.sort_unstable();
    crate::validation::java_hash_order(&names, true)
}

/// An attribute map, `{name=AttributeValue(...), ...}`, in the Java model's
/// order.
pub(crate) fn write_java_item(
    out: &mut dyn std::fmt::Write,
    item: &HashMap<String, AttributeValue>,
) -> std::fmt::Result {
    out.write_str("{")?;
    for (i, name) in java_map_order(item.keys()).into_iter().enumerate() {
        if i > 0 {
            out.write_str(", ")?;
        }
        write!(out, "{name}=")?;
        write_java_attribute_value(out, &item[name])?;
    }
    out.write_str("}")
}

/// Expression attribute names as written, a null name printed `null` as the
/// Java model prints it (captured eu-west-2 and us-east-1, 2026-11-12).
pub(crate) fn write_java_written_names(
    out: &mut dyn std::fmt::Write,
    names: Option<&crate::empty_names::WrittenNames>,
) -> std::fmt::Result {
    let Some(names) = names else {
        return out.write_str("null");
    };
    out.write_str("{")?;
    for (i, name) in java_map_order(names.keys()).into_iter().enumerate() {
        if i > 0 {
            out.write_str(", ")?;
        }
        write!(out, "{name}={}", names[name].as_deref().unwrap_or("null"))?;
    }
    out.write_str("}")
}

/// An optional string member as the Java model prints it: the text, or `null`.
pub(crate) fn write_java_text(
    out: &mut dyn std::fmt::Write,
    text: Option<&str>,
) -> std::fmt::Result {
    out.write_str(text.unwrap_or("null"))
}

/// One attribute value with all sixteen of the Java model's fields, the one in
/// use filled in, binary shown as Java prints a `ByteBuffer` (every type
/// captured us-east-1, eu-west-1 and us-west-2, 2026-10-10).
pub(crate) fn write_java_attribute_value(
    out: &mut dyn std::fmt::Write,
    value: &AttributeValue,
) -> std::fmt::Result {
    const FIELDS: [&str; 16] = [
        "s",
        "n",
        "b",
        "iNT",
        "dECIMAL",
        "dOUBLE",
        "sS",
        "nS",
        "bS",
        "iNTSET",
        "dECIMALSET",
        "dOUBLESET",
        "m",
        "l",
        "nULL",
        "bOOL",
    ];
    let slot = match value {
        AttributeValue::S(_) => 0,
        AttributeValue::N(_) => 1,
        AttributeValue::B(_) => 2,
        AttributeValue::SS(_) => 6,
        AttributeValue::NS(_) => 7,
        AttributeValue::BS(_) => 8,
        AttributeValue::M(_) => 12,
        AttributeValue::L(_) => 13,
        AttributeValue::NULL(_) => 14,
        AttributeValue::BOOL(_) => 15,
    };
    out.write_str("AttributeValue(")?;
    for (i, name) in FIELDS.iter().enumerate() {
        if i > 0 {
            out.write_str(", ")?;
        }
        write!(out, "{name}=")?;
        if i == slot {
            write_java_shown(out, value)?;
        } else {
            out.write_str("null")?;
        }
    }
    out.write_str(")")
}

fn write_java_shown(out: &mut dyn std::fmt::Write, value: &AttributeValue) -> std::fmt::Result {
    let byte_buffer = |out: &mut dyn std::fmt::Write, bytes: &[u8]| {
        write!(
            out,
            "java.nio.HeapByteBuffer[pos=0 lim={len} cap={len}]",
            len = bytes.len()
        )
    };
    match value {
        AttributeValue::S(s) => out.write_str(s),
        AttributeValue::N(n) => out.write_str(n),
        AttributeValue::B(b) => byte_buffer(out, b),
        AttributeValue::SS(set) | AttributeValue::NS(set) => {
            out.write_str("[")?;
            for (i, member) in set.iter().enumerate() {
                if i > 0 {
                    out.write_str(", ")?;
                }
                out.write_str(member)?;
            }
            out.write_str("]")
        }
        AttributeValue::BS(set) => {
            out.write_str("[")?;
            for (i, member) in set.iter().enumerate() {
                if i > 0 {
                    out.write_str(", ")?;
                }
                byte_buffer(out, member)?;
            }
            out.write_str("]")
        }
        AttributeValue::M(map) => write_java_item(out, map),
        AttributeValue::L(list) => {
            out.write_str("[")?;
            for (i, member) in list.iter().enumerate() {
                if i > 0 {
                    out.write_str(", ")?;
                }
                write_java_attribute_value(out, member)?;
            }
            out.write_str("]")
        }
        AttributeValue::NULL(null) => write!(out, "{null}"),
        AttributeValue::BOOL(b) => write!(out, "{b}"),
    }
}

#[cfg(test)]
mod tests {
    use super::{BoundedEcho, ECHO_LIMIT, bound_echo};
    use crate::actions::{batch_write_item, create_table};
    use crate::storage::Storage;
    use crate::storage_backend::StorageBackend;
    use std::fmt::Write;

    /// An echo that fits is returned untouched, with no `...`, right up to the
    /// limit itself.
    #[test]
    fn an_echo_of_exactly_the_limit_is_untouched() {
        let echo = "a".repeat(ECHO_LIMIT);
        assert_eq!(bound_echo(echo.clone()), echo);
        assert_eq!(bound_echo("short".to_string()), "short");
    }

    /// One byte over the limit is cut at the limit and ends `...`.
    #[test]
    fn an_echo_one_byte_over_the_limit_is_cut_and_marked() {
        let cut = bound_echo("a".repeat(ECHO_LIMIT + 1));
        assert_eq!(cut.len(), ECHO_LIMIT + 3);
        assert!(cut.ends_with("a..."));
    }

    /// A character that straddles the limit is left out whole rather than
    /// split, for two- and four-byte characters and for an echo written in
    /// many small pieces as well as one large one.
    #[test]
    fn an_echo_is_never_cut_inside_a_character() {
        for (filler, ch) in [(ECHO_LIMIT - 1, "é"), (ECHO_LIMIT - 2, "😀")] {
            let echo = format!("{}{ch}tail", "a".repeat(filler));
            let cut = bound_echo(echo);
            assert_eq!(cut, format!("{}...", "a".repeat(filler)), "cut at {ch}");

            let mut pieces = BoundedEcho::new();
            for _ in 0..filler {
                let _ = pieces.write_str("a");
            }
            assert!(pieces.write_str(ch).is_err(), "{ch} did not fill the echo");
            assert!(pieces.write_str("more").is_err(), "a full echo took more");
            assert_eq!(pieces.finish(), format!("{}...", "a".repeat(filler)));
        }
    }

    /// Each batch put is atomic with its own GSI fan-out: a mid-fan-out failure
    /// rolls that item's base write back rather than leaving a torn index.
    #[test]
    fn batch_put_rolls_back_base_write_when_gsi_fan_out_fails() {
        let storage = Storage::memory().unwrap();

        let create = serde_json::from_value(serde_json::json!({
            "TableName": "Orders",
            "BillingMode": "PAY_PER_REQUEST",
            "KeySchema": [{"AttributeName": "UserId", "KeyType": "HASH"}],
            "AttributeDefinitions": [
                {"AttributeName": "UserId", "AttributeType": "S"},
                {"AttributeName": "Status", "AttributeType": "S"},
                {"AttributeName": "Priority", "AttributeType": "S"}
            ],
            "GlobalSecondaryIndexes": [
                {"IndexName": "StatusIndex", "KeySchema": [{"AttributeName": "Status", "KeyType": "HASH"}], "Projection": {"ProjectionType": "ALL"}},
                {"IndexName": "PriorityIndex", "KeySchema": [{"AttributeName": "Priority", "KeyType": "HASH"}], "Projection": {"ProjectionType": "ALL"}}
            ]
        }))
        .unwrap();
        pollster::block_on(create_table::execute(&storage, create)).unwrap();

        // Break the second GSI's fan-out by dropping its physical table.
        let meta = storage.get_table_metadata("Orders").unwrap().unwrap();
        storage
            .drop_gsi_table(
                &meta
                    .index_table(crate::storage_backend::IndexKind::Gsi, "PriorityIndex")
                    .unwrap(),
            )
            .unwrap();

        let batch = serde_json::from_value(serde_json::json!({
            "RequestItems": {
                "Orders": [
                    {"PutRequest": {"Item": {"UserId": {"S": "u1"}, "Status": {"S": "SHIPPED"}, "Priority": {"S": "HIGH"}}}}
                ]
            }
        }))
        .unwrap();
        let res = pollster::block_on(batch_write_item::execute(&storage, batch));
        assert!(
            res.is_err(),
            "a mid-fan-out failure must surface as an error"
        );

        // The base write must roll back: no item landed.
        let count = pollster::block_on(<Storage as StorageBackend>::count_items(
            &storage,
            meta.data_table(),
        ))
        .unwrap();
        assert_eq!(
            count, 0,
            "batch put base write must roll back when fan-out fails"
        );
    }
}
