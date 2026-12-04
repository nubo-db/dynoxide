use crate::actions::helpers;
use crate::actions::index_capacity::{WriteCapacity, aggregate_by_table, per_table_capacity};
use crate::errors::{CancellationReason, DynoxideError, Result};
use crate::storage_backend::StorageBackend;
use crate::types::{self, AttributeValue, Item};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

#[derive(Debug, Clone, Default, Serialize)]
pub struct TransactWriteItemsRequest {
    #[serde(rename = "TransactItems")]
    pub transact_items: Vec<TransactWriteItem>,
    #[serde(rename = "ClientRequestToken")]
    pub client_request_token: Option<String>,
    #[serde(rename = "ReturnConsumedCapacity")]
    pub return_consumed_capacity: Option<String>,
    #[serde(rename = "ReturnItemCollectionMetrics")]
    pub return_item_collection_metrics: Option<String>,
}

impl<'de> Deserialize<'de> for TransactWriteItemsRequest {
    /// Read the request as it arrives on the wire, where a required member
    /// may be left out, and raise the first stage of DynamoDB's member checks
    /// that finds anything ahead of a value refused in an item. The stages
    /// after that run in `check_request`.
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        wire::Request::deserialize(deserializer)?
            .into_request()
            .map_err(serde::de::Error::custom)
    }
}

/// One action of a transaction write.
///
/// This type and the four action types keep a derived `Deserialize` only so
/// the public API stays as it was. Neither the HTTP API nor the MCP tool reads
/// them with it: both read [`TransactWriteItemsRequest`], whose reader runs
/// DynamoDB's member checks in its order.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct TransactWriteItem {
    #[serde(rename = "Put", default)]
    pub put: Option<TransactPut>,
    #[serde(rename = "Update", default)]
    pub update: Option<TransactUpdate>,
    #[serde(rename = "Delete", default)]
    pub delete: Option<TransactDelete>,
    #[serde(rename = "ConditionCheck", default)]
    pub condition_check: Option<TransactConditionCheck>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct TransactPut {
    #[serde(rename = "TableName")]
    pub table_name: String,
    #[serde(
        rename = "Item",
        deserialize_with = "crate::types::deserialize_required_attribute_map"
    )]
    pub item: Item,
    #[serde(rename = "ConditionExpression", default)]
    pub condition_expression: Option<String>,
    #[serde(
        rename = "ExpressionAttributeNames",
        default,
        deserialize_with = "crate::empty_names::deserialize_names"
    )]
    pub expression_attribute_names: Option<HashMap<String, String>>,
    #[serde(rename = "ExpressionAttributeValues", default)]
    pub expression_attribute_values: Option<HashMap<String, AttributeValue>>,
    #[serde(rename = "ReturnValuesOnConditionCheckFailure", default)]
    pub return_values_on_condition_check_failure: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct TransactUpdate {
    #[serde(rename = "TableName")]
    pub table_name: String,
    #[serde(
        rename = "Key",
        deserialize_with = "crate::types::deserialize_required_attribute_map"
    )]
    pub key: HashMap<String, AttributeValue>,
    #[serde(rename = "UpdateExpression")]
    pub update_expression: String,
    #[serde(rename = "ConditionExpression", default)]
    pub condition_expression: Option<String>,
    #[serde(
        rename = "ExpressionAttributeNames",
        default,
        deserialize_with = "crate::empty_names::deserialize_names"
    )]
    pub expression_attribute_names: Option<HashMap<String, String>>,
    #[serde(rename = "ExpressionAttributeValues", default)]
    pub expression_attribute_values: Option<HashMap<String, AttributeValue>>,
    #[serde(rename = "ReturnValuesOnConditionCheckFailure", default)]
    pub return_values_on_condition_check_failure: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct TransactDelete {
    #[serde(rename = "TableName")]
    pub table_name: String,
    #[serde(
        rename = "Key",
        deserialize_with = "crate::types::deserialize_required_attribute_map"
    )]
    pub key: HashMap<String, AttributeValue>,
    #[serde(rename = "ConditionExpression", default)]
    pub condition_expression: Option<String>,
    #[serde(
        rename = "ExpressionAttributeNames",
        default,
        deserialize_with = "crate::empty_names::deserialize_names"
    )]
    pub expression_attribute_names: Option<HashMap<String, String>>,
    #[serde(rename = "ExpressionAttributeValues", default)]
    pub expression_attribute_values: Option<HashMap<String, AttributeValue>>,
    #[serde(rename = "ReturnValuesOnConditionCheckFailure", default)]
    pub return_values_on_condition_check_failure: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct TransactConditionCheck {
    #[serde(rename = "TableName")]
    pub table_name: String,
    #[serde(
        rename = "Key",
        deserialize_with = "crate::types::deserialize_required_attribute_map"
    )]
    pub key: HashMap<String, AttributeValue>,
    #[serde(rename = "ConditionExpression")]
    pub condition_expression: String,
    #[serde(
        rename = "ExpressionAttributeNames",
        default,
        deserialize_with = "crate::empty_names::deserialize_names"
    )]
    pub expression_attribute_names: Option<HashMap<String, String>>,
    #[serde(rename = "ExpressionAttributeValues", default)]
    pub expression_attribute_values: Option<HashMap<String, AttributeValue>>,
    #[serde(rename = "ReturnValuesOnConditionCheckFailure", default)]
    pub return_values_on_condition_check_failure: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct TransactWriteItemsResponse {
    #[serde(rename = "ConsumedCapacity", skip_serializing_if = "Option::is_none")]
    pub consumed_capacity: Option<Vec<crate::types::ConsumedCapacity>>,
    /// Item collection metrics per table, when the request asks for `SIZE`
    /// and a Put, Update or Delete addressed a table with a local secondary
    /// index: one entry for each item collection written to.
    #[serde(
        rename = "ItemCollectionMetrics",
        skip_serializing_if = "Option::is_none"
    )]
    pub item_collection_metrics: Option<HashMap<String, Vec<crate::types::ItemCollectionMetrics>>>,
}

/// A first-call result together with what a same-token replay needs to bill it.
///
/// The replay is charged against the images each action was sized on, which the
/// request cannot supply: a `Delete` or a `ConditionCheck` carries only a key.
/// Those sizes are internal bookkeeping, so they live here, on the type the
/// idempotency cache holds, rather than on the response type callers see.
#[derive(Debug, Clone, Default)]
pub(crate) struct CachedWrite {
    pub(crate) response: TransactWriteItemsResponse,
    /// Per-action `(table, image size)`.
    pub(crate) replay_sizes: Vec<(String, usize)>,
}

/// Run a transactional write.
///
/// Callers driving idempotency want `execute_cached`, which also hands back
/// the sizes a replay is billed against.
pub async fn execute<S: StorageBackend>(
    storage: &S,
    request: TransactWriteItemsRequest,
) -> Result<TransactWriteItemsResponse> {
    Ok(execute_cached(storage, request).await?.response)
}

/// Refuse an empty attribute name in one action: in the item or key (bare),
/// in its expression names, or in its expression values. The values are
/// reported naming their key, as eight of ten regions do; eu-west-2 and
/// eu-north-1 answer the bare message.
fn empty_name_in_write_action(item: &TransactWriteItem) -> Result<()> {
    let (attributes, names, values) = if let Some(ref put) = item.put {
        (
            &put.item,
            put.expression_attribute_names.as_ref(),
            put.expression_attribute_values.as_ref(),
        )
    } else if let Some(ref update) = item.update {
        (
            &update.key,
            update.expression_attribute_names.as_ref(),
            update.expression_attribute_values.as_ref(),
        )
    } else if let Some(ref delete) = item.delete {
        (
            &delete.key,
            delete.expression_attribute_names.as_ref(),
            delete.expression_attribute_values.as_ref(),
        )
    } else if let Some(ref check) = item.condition_check {
        (
            &check.key,
            check.expression_attribute_names.as_ref(),
            check.expression_attribute_values.as_ref(),
        )
    } else {
        return Ok(());
    };
    if crate::empty_names::map_has_empty_name(attributes) {
        return Err(crate::empty_names::bare());
    }
    crate::empty_names::check_names(names)?;
    if let Some(key) = crate::empty_names::value_placeholder(values, None) {
        return Err(DynoxideError::ValidationException(
            crate::empty_names::value_placeholder_message(key),
        ));
    }
    Ok(())
}

/// `TransactItems` holding no action, or more than 100, in the older form
/// DynamoDB words it in, with no list echoed.
const NO_ACTIONS: &str = "Value at 'TransactItems' failed to satisfy constraint: Member must have length greater than or equal to 1";
const TOO_MANY_ACTIONS: &str = "Value at 'TransactItems' failed to satisfy constraint: Member must have length less than or equal to 100";

/// An item that names no action, as DynamoDB words it beside the request's
/// enums.
const EMPTY_ACTION: &str = "Value '' at 'transactItems' failed to satisfy constraint: TransactWriteRequest should contain Delete or Put or Update or ConditionCheck";

/// The second stage of the member checks: the token's length, then the
/// length of `TransactItems`, in the older form and listed together. When
/// either is wrong nothing else is listed beside them, not the request's enums,
/// an empty action or a value refused in an item (captured eu-west-2 and
/// us-east-1, 2026-11-11).
fn length_errors(token: Option<&str>, actions: usize) -> Option<String> {
    let mut errors: Vec<String> = Vec::new();
    errors.extend(crate::older_token_constraint_error(token));
    if actions == 0 {
        errors.push(NO_ACTIONS.to_string());
    } else if actions > 100 {
        errors.push(TOO_MANY_ACTIONS.to_string());
    }
    crate::validation::format_validation_errors(&errors)
}

/// How many of the four actions an item names.
fn action_count(item: &TransactWriteItem) -> usize {
    [
        item.put.is_some(),
        item.update.is_some(),
        item.delete.is_some(),
        item.condition_check.is_some(),
    ]
    .into_iter()
    .filter(|&present| present)
    .count()
}

/// The request's two enums refused, if either is.
fn enum_errors(
    return_consumed_capacity: Option<&str>,
    return_item_collection_metrics: Option<&str>,
) -> Vec<String> {
    [
        crate::validation::return_consumed_capacity_rejection(return_consumed_capacity),
        crate::validation::return_item_collection_metrics_rejection(return_item_collection_metrics),
    ]
    .into_iter()
    .flatten()
    .collect()
}

/// Every action's table name errors, under its position and action type, such
/// as `transactItems.2.member.update.tableName`.
fn table_name_errors(items: &[TransactWriteItem]) -> Vec<String> {
    let mut errors = Vec::new();
    for (position, item) in items.iter().enumerate() {
        let (action, table_name) = if let Some(ref put) = item.put {
            ("put", &put.table_name)
        } else if let Some(ref update) = item.update {
            ("update", &update.table_name)
        } else if let Some(ref delete) = item.delete {
            ("delete", &delete.table_name)
        } else if let Some(ref check) = item.condition_check {
            ("conditionCheck", &check.table_name)
        } else {
            continue;
        };
        errors.extend(crate::validation::member_table_name_errors(
            table_name,
            &format!("transactItems.{}.member.{action}.tableName", position + 1),
        ));
    }
    errors
}

/// The third stage of the member checks. An item naming no action is
/// reported ahead of a bad `ReturnConsumedCapacity` or
/// `ReturnItemCollectionMetrics`, and every refused table name is left out
/// beside it. Otherwise every refused table name is listed, ahead of either
/// enum (captured eu-west-2 and us-east-1, 2026-11-11).
fn enum_stage_errors(
    items: &[TransactWriteItem],
    return_consumed_capacity: Option<&str>,
    return_item_collection_metrics: Option<&str>,
) -> Option<String> {
    let enums = enum_errors(return_consumed_capacity, return_item_collection_metrics);
    let ahead = if items.iter().any(|item| action_count(item) == 0) {
        vec![EMPTY_ACTION.to_string()]
    } else {
        table_name_errors(items)
    };
    crate::validation::format_validation_errors(&[ahead, enums].concat())
}

/// The stages of the member checks a value refused in an item comes after:
/// the token's length and the length of `TransactItems` (see
/// [`length_errors`]), then the request's enums with an item naming no action
/// or the table names (see [`enum_stage_errors`]), then whether any item names
/// more than one action (captured eu-west-2, us-east-1, eu-west-1 and
/// us-west-2, 2026-11-11). The request decoder runs them when it holds such a
/// value, and [`check_request`] runs them first.
fn stages_before_values(request: &TransactWriteItemsRequest) -> Option<String> {
    let items = &request.transact_items;
    length_errors(request.client_request_token.as_deref(), items.len())
        .or_else(|| {
            enum_stage_errors(
                items,
                request.return_consumed_capacity.as_deref(),
                request.return_item_collection_metrics.as_deref(),
            )
        })
        .or_else(|| {
            items.iter().any(|item| action_count(item) > 1).then(|| {
                "TransactItems can only contain one of Check, Put, Update or Delete".to_string()
            })
        })
}

/// The first action, in request order, whose
/// `ReturnValuesOnConditionCheckFailure` DynamoDB refuses. Only that one is
/// reported, however many are wrong (captured eu-west-2 and us-east-1,
/// 2026-11-11).
fn first_mode_error(items: &[TransactWriteItem]) -> Option<String> {
    items.iter().enumerate().find_map(|(position, item)| {
        [
            (
                "put",
                item.put
                    .as_ref()
                    .map(|a| &a.return_values_on_condition_check_failure),
            ),
            (
                "update",
                item.update
                    .as_ref()
                    .map(|a| &a.return_values_on_condition_check_failure),
            ),
            (
                "delete",
                item.delete
                    .as_ref()
                    .map(|a| &a.return_values_on_condition_check_failure),
            ),
            (
                "conditionCheck",
                item.condition_check
                    .as_ref()
                    .map(|a| &a.return_values_on_condition_check_failure),
            ),
        ]
        .into_iter()
        .find_map(|(action, value)| {
            crate::validation::return_values_on_condition_check_failure_rejection(
                value?.as_deref(),
                &format!(
                    "transactItems.{}.member.{action}.returnValuesOnConditionCheckFailure",
                    position + 1
                ),
            )
        })
    })
}

/// The request-level checks, in the order DynamoDB reports them, as
/// eu-west-2 and us-east-1 answered on 2026-11-11.
///
/// A required member left null comes first, but a request with one never
/// gets here: it is refused as it is read. So is a value refused in an item,
/// once the stages [`stages_before_values`] runs have passed. Last comes the
/// first action's `ReturnValuesOnConditionCheckFailure` that is wrong.
///
/// Called at the entry point ahead of the idempotency cache as well as at the
/// start of `execute_cached`. A same-token replay never reaches
/// `execute_cached`, so the checks run in both places, which keeps their
/// order the same whichever path answers.
pub(crate) fn check_request(request: &TransactWriteItemsRequest) -> Result<()> {
    let items = &request.transact_items;
    let refuse = |msg: String| Err(DynoxideError::ValidationException(msg));

    if let Some(msg) = stages_before_values(request) {
        return refuse(msg);
    }
    first_unreadable_value(items)?;
    if let Some(msg) = first_mode_error(items) {
        return refuse(crate::validation::envelope_message(&msg));
    }
    Ok(())
}

/// The number or `{"NULL": false}` the request reader would have refused,
/// for a request built in Rust rather than read from JSON. The reader refuses
/// it as it reads the request, before any action is run, so a request built
/// in Rust gets the same top-level `ValidationException` and not a cancelled
/// transaction or a write.
///
/// It is the value the reader meets first: action by action, each action's
/// item or key before its expression values, and the members of each map in
/// the order a Java `HashMap` iterates them, as the reader takes them. A
/// request built in Rust can hold no JSON null, so the reader would be on the
/// current layer, whose number rule is applied.
fn first_unreadable_value(items: &[TransactWriteItem]) -> Result<()> {
    fn in_map(map: &HashMap<String, AttributeValue>) -> Result<()> {
        let names: Vec<&str> = map.keys().map(String::as_str).collect();
        let mut order: Vec<usize> = (0..names.len()).collect();
        match crate::validation::java_hash_map_order(&names) {
            Some(ranks) => order.sort_by_key(|&at| ranks[at]),
            // Past where the reader follows the map's order it takes the
            // members as written, which a map built in Rust doesn't keep.
            None => order.sort_by_key(|&at| names[at]),
        }
        order
            .into_iter()
            .try_for_each(|at| in_value(&map[names[at]]))
    }
    fn in_value(value: &AttributeValue) -> Result<()> {
        let check = |n: &String| crate::validation::ValueLayer::Current.check_number(n);
        match value {
            AttributeValue::N(n) => check(n),
            AttributeValue::NS(set) => set.iter().try_for_each(check),
            AttributeValue::NULL(false) => Err(DynoxideError::EnvelopedValidation(
                crate::serde_errors::NULL_NOT_TRUE.to_string(),
            )),
            AttributeValue::L(list) => list.iter().try_for_each(in_value),
            AttributeValue::M(map) => in_map(map),
            _ => Ok(()),
        }
    }
    let in_action = |attributes: &HashMap<String, AttributeValue>,
                     values: &Option<HashMap<String, AttributeValue>>| {
        in_map(attributes)?;
        values.as_ref().map_or(Ok(()), in_map)
    };
    for item in items {
        if let Some(a) = &item.put {
            in_action(&a.item, &a.expression_attribute_values)?;
        }
        if let Some(a) = &item.update {
            in_action(&a.key, &a.expression_attribute_values)?;
        }
        if let Some(a) = &item.delete {
            in_action(&a.key, &a.expression_attribute_values)?;
        }
        if let Some(a) = &item.condition_check {
            in_action(&a.key, &a.expression_attribute_values)?;
        }
    }
    Ok(())
}

mod wire;

/// The checks made of each action from the request alone, one action at a
/// time in request order, the first problem met being the one reported.
///
/// What DynamoDB was seen to do is narrower than that. In 14 requests, a value
/// nested too deep stood in one action and one of five other faults in
/// another, or in the same one: an empty attribute name, a condition's syntax
/// error, an unused expression value, a condition that is too long and an
/// UpdateExpression that is too long. Across two actions the earlier action's
/// fault was the one reported (captured in eu-west-2 and us-east-1,
/// 2026-10-09, and in eight more regions). That any two of the faults checked
/// here are reported in action order is taken from those rows and is not
/// captured.
///
/// Three kinds of fault are outside this order. [`check_request`] has looked
/// for them in every action already, so one in a later action is reported
/// ahead of anything here in an earlier one: a value refused as the request is
/// read (a malformed number, say), a table name outside its pattern, and a
/// `ReturnValuesOnConditionCheckFailure` outside its values. And what needs
/// the tables comes after every action has passed here: a later action's
/// syntax error or unused value is reported ahead of an earlier action's
/// missing table, and ahead of a duplicate target (captured in us-east-1 and
/// eu-west-2, 2026-10-09).
///
/// Within an action an empty attribute name comes first, then the checks of
/// [`validate_action_request`], and a Delete, ConditionCheck or Update key
/// nested too deep last: a condition's syntax error, its size and an unused
/// value all beat the same action's key (among the 14 requests). A Delete's or
/// ConditionCheck's condition that is too long beats the key only when the key
/// nests 61 levels or more (see [`validate_keyed_condition_size`]). Each is a
/// top-level rejection, never a cancellation reason.
///
/// A request whose values nest deeper than the JSON parser follows is checked
/// here too, with a shallower stand-in for each of them (see
/// `crate::deep_nesting`), so both paths answer in the same order.
pub(crate) fn check_actions(items: &[TransactWriteItem]) -> Result<()> {
    check_actions_with_deep_keys(items, &[])
}

/// [`check_actions`] for a request whose deepest values were swapped for
/// shallower stand-ins: `deep_keys` lists the actions whose key nested
/// [`KEY_NESTING_FOR_SIZE_FIGURE`] levels or more before the swap.
pub(crate) fn check_actions_with_deep_keys(
    items: &[TransactWriteItem],
    deep_keys: &[usize],
) -> Result<()> {
    for (index, item) in items.iter().enumerate() {
        empty_name_in_write_action(item)?;
        validate_action_request(item, deep_keys.contains(&index))?;
        let key = item
            .delete
            .as_ref()
            .map(|d| &d.key)
            .or(item.condition_check.as_ref().map(|c| &c.key))
            .or(item.update.as_ref().map(|u| &u.key));
        if let Some(key) = key {
            crate::value_nesting::check_key(key)?;
        }
    }
    Ok(())
}

pub(crate) async fn execute_cached<S: StorageBackend>(
    storage: &S,
    mut request: TransactWriteItemsRequest,
) -> Result<CachedWrite> {
    // A table named by its ARN is worked on by its bare name from here, so
    // an action naming an item by ARN and another naming it by name are two
    // operations on one item. The answer's ConsumedCapacity names each table
    // the way the request did, and so does a same-token replay's, which is
    // billed from the sizes kept here. ItemCollectionMetrics is keyed the same
    // way, as BatchWriteItem's is. Not captured: DynamoDB's metrics for a
    // transaction were captured for a table given by name only.
    //
    // The sizes kept for a same-token replay stay under the bare name, as
    // the replay names each table the way it spells it (see
    // [`replay_response`]).
    let spellings =
        crate::table_arn::Spellings::resolve_each(&mut request.transact_items, action_table_name)?;
    let mut cached = execute_cached_by_name(storage, request).await?;
    spellings.echo(&mut cached.response.consumed_capacity);
    cached.response.item_collection_metrics = cached
        .response
        .item_collection_metrics
        .map(|metrics| spellings.rekey(metrics));
    Ok(cached)
}

/// The table name an action carries.
fn action_table_name(item: &mut TransactWriteItem) -> Option<&mut String> {
    if let Some(put) = item.put.as_mut() {
        Some(&mut put.table_name)
    } else if let Some(update) = item.update.as_mut() {
        Some(&mut update.table_name)
    } else if let Some(delete) = item.delete.as_mut() {
        Some(&mut delete.table_name)
    } else {
        item.condition_check
            .as_mut()
            .map(|check| &mut check.table_name)
    }
}

async fn execute_cached_by_name<S: StorageBackend>(
    storage: &S,
    request: TransactWriteItemsRequest,
) -> Result<CachedWrite> {
    check_request(&request)?;
    let items = &request.transact_items;

    // The request's own members come first, as DynamoDB reports them
    // (captured 2026-10-09), then each action's checks from the request
    // alone, before any table is looked up (#223).
    check_actions(items)?;

    // Validate: no duplicate item targets. A key that can't be stringified (non-scalar
    // or missing) is skipped here and reported by the in-loop validation instead (#95).
    let mut seen_targets = HashSet::new();
    for item in items {
        if let Some(target) = get_item_target(storage, item).await?
            && !seen_targets.insert(target)
        {
            return Err(DynoxideError::ValidationException(
                "Transaction request cannot include multiple operations on one item".to_string(),
            ));
        }
    }

    // The actions may come to 4 MB between them and no more. AWS's API
    // reference gives the limit ("The aggregate size of the items in the
    // transaction cannot exceed 4 MB", read 30 November 2026); that it is
    // 4,194,304 bytes exactly is inferred, not captured.
    let total_size: usize = items.iter().map(|i| get_action_table_and_size(i).1).sum();
    if total_size > 4 * 1024 * 1024 {
        // Run on DynamoDB in eu-west-2, 2026-11-29: eleven Puts of 399,372
        // bytes give `Payload Size: 4393092`, the sum of their items' sizes.
        // What an Update, a Delete or a ConditionCheck adds to the figure
        // (see `get_action_table_and_size`) extends that capture, which held
        // Puts only.
        return Err(DynoxideError::ValidationException(format!(
            "Transaction payload size cannot exceed 4MB. Payload Size: {total_size}"
        )));
    }

    // The first condition, in request order, whose operands DynamoDB refuses.
    // It is reported once the actions have been run, and only if nothing
    // else stops the transaction (see `validate_condition_operands`).
    let operand_fault = items
        .iter()
        .find_map(|item| validate_condition_operands(item).err());

    // All actions run inside one SQLite transaction (all-or-nothing), and so
    // do the reads the item collection metrics are sized from.
    let capacity_mode = request.return_consumed_capacity.as_deref();
    let (capacity, item_collection_metrics) = helpers::with_write_transaction(
        storage,
        execute_within_transaction(
            storage,
            items,
            capacity_mode,
            &request.return_item_collection_metrics,
            operand_fault,
        ),
    )
    .await?;

    Ok(CachedWrite {
        response: TransactWriteItemsResponse {
            consumed_capacity: build_write_capacity(&capacity, &request.return_consumed_capacity),
            item_collection_metrics,
        },
        replay_sizes: replay_sizes(&capacity),
    })
}

/// The refusal of an Update whose DELETE clause has an operand that is not a
/// set, judged from the request alone. `None` for any other action.
///
/// It refuses the whole request with a top-level `ValidationException`, not a
/// cancellation reason, worded as UpdateItem words it but without the
/// `1 validation error detected: ` lead, and no action is applied, whatever
/// the key holds and although the Update's own condition fails (captured in
/// eu-west-2 and us-west-2, 2026-11-30). A set of the wrong member type is a
/// valid operand and still cancels the transaction as the action runs.
fn delete_operand_refusal(item: &TransactWriteItem) -> Option<DynoxideError> {
    let update = item.update.as_ref()?;
    // Every UpdateExpression parsed in `check_actions`.
    let parsed = crate::expressions::update::parse(&update.update_expression).ok()?;
    crate::expressions::update::validate_delete_operands(
        &parsed,
        update.expression_attribute_values.as_ref(),
    )
    .err()
    .map(DynoxideError::ValidationException)
}

/// The image size each action was charged on, kept for a same-token replay.
///
/// The write is sized on the larger of the two images, and a capture shows the
/// replay charging against that same image, so the choice is made once here
/// rather than twice with a chance of drifting apart.
fn replay_sizes(capacity: &[WriteCapacity]) -> Vec<(String, usize)> {
    capacity
        .iter()
        .map(|record| {
            let larger = record
                .old_size
                .unwrap_or(0)
                .max(record.new_size.unwrap_or(0));
            (record.table_name.clone(), larger)
        })
        .collect()
}

/// Fold the per-action records into one `ConsumedCapacity` per table.
///
/// The transactional factor reaches the base table arm only. Index arms are
/// charged at their single-write cost, which is what a capture against real
/// DynamoDB reports: a transactional put of an indexed item costs table 2 and
/// gsi 1, where the same put outside a transaction costs table 1 and gsi 1.
fn build_write_capacity(
    capacity: &[WriteCapacity],
    mode: &Option<String>,
) -> Option<Vec<crate::types::ConsumedCapacity>> {
    // Checked before aggregating, not just inside the shared builder. Most
    // calls ask for no capacity at all, and aggregation walks every action and
    // allocates a map per table before the builder could discard it.
    if !matches!(mode.as_deref(), Some("TOTAL") | Some("INDEXES")) {
        return None;
    }

    let by_table = aggregate_by_table(capacity, crate::types::TRANSACTIONAL_CAPACITY_FACTOR);
    per_table_capacity(
        &by_table,
        mode,
        crate::types::transactional_write_capacity_with_indexes,
    )
}

/// What a `ClientRequestToken` is matched on: the actions, and both return
/// options.
///
/// A replay that changes `ReturnConsumedCapacity` or
/// `ReturnItemCollectionMetrics` is a mismatch, and either option left out is
/// `NONE`: of the twelve ordered pairs of INDEXES, TOTAL, NONE and left out,
/// only NONE and left out replay each other, and the same goes for SIZE, NONE
/// and left out (captured in eu-west-2 and us-west-2, 2026-11-30). That goes
/// for these two options only: an action's
/// `ReturnValuesOnConditionCheckFailure` left out, then sent as `NONE`, is a
/// mismatch as it was before, and that is not captured.
///
/// A set is matched as a set. Under one token, a Put whose item held
/// `NS ["1","2"]` and then `NS ["1.0","2"]` replayed, and so did a number set
/// and a string set with their members in another order, and an item with its
/// attributes in another order (captured eu-west-2 and us-east-1, 2026-10-09,
/// each on a top-level attribute of a Put's item). The order is dealt with by
/// how a set is serialised and the material hashed; the spelling of a number
/// set's members is dealt with here. A number set inside a list or a map, or
/// in an expression's values, is matched the same way, which extends the
/// capture.
///
/// A number that is one of an Update's `ExpressionAttributeValues` is matched
/// by value: an ADD operand of `1`, then `1.0` or `1e0`, replayed, and `2` did
/// not (captured in eu-west-2 and us-west-2, 2026-11-30). Any other number
/// outside a set, in an item, a key, a list or a map, or among the values of
/// another action, is matched as it is spelt, as it was before, so `{"N":"1"}`
/// then `{"N":"1.0"}` there is a mismatch. That is not captured.
pub(crate) fn token_material(request: &TransactWriteItemsRequest) -> impl Serialize {
    fn number_by_value(value: &mut AttributeValue) {
        if let AttributeValue::N(n) = value {
            *n = types::normalize_dynamo_number(n);
        }
    }
    fn sets_by_value(value: &mut AttributeValue) {
        match value {
            AttributeValue::NS(set) => {
                for n in set {
                    *n = types::normalize_dynamo_number(n);
                }
            }
            AttributeValue::L(list) => list.iter_mut().for_each(sets_by_value),
            AttributeValue::M(map) => map.values_mut().for_each(sets_by_value),
            _ => {}
        }
    }
    fn all_sets_by_value(values: &mut HashMap<String, AttributeValue>) {
        values.values_mut().for_each(sets_by_value);
    }
    let mut items = request.transact_items.clone();
    for item in &mut items {
        // A table is matched as the table it is, so a replay that names it by
        // its ARN where the first request gave its name, or the other way
        // round, is the same request (captured eu-west-2 and us-west-2,
        // 2026-11-30, for an Update replayed each way round). An ARN the
        // request is refused for is left as sent: the work refuses it, and a
        // refusal is never kept against the token.
        if let Some(table_name) = action_table_name(item) {
            let _ = crate::table_arn::resolve(table_name, crate::table_arn::Plane::Data);
        }
        // A key cannot hold a set, so only an item and an expression's values
        // are walked.
        if let Some(put) = &mut item.put {
            all_sets_by_value(&mut put.item);
        }
        if let Some(values) = item
            .update
            .as_mut()
            .and_then(|update| update.expression_attribute_values.as_mut())
        {
            values.values_mut().for_each(number_by_value);
        }
        let values = [
            item.put
                .as_mut()
                .map(|put| &mut put.expression_attribute_values),
            item.update
                .as_mut()
                .map(|update| &mut update.expression_attribute_values),
            item.delete
                .as_mut()
                .map(|delete| &mut delete.expression_attribute_values),
            item.condition_check
                .as_mut()
                .map(|check| &mut check.expression_attribute_values),
        ];
        for values in values.into_iter().flatten().flatten() {
            all_sets_by_value(values);
        }
    }
    let option = |value: &Option<String>| value.clone().unwrap_or_else(|| "NONE".to_string());
    (
        items,
        option(&request.return_consumed_capacity),
        option(&request.return_item_collection_metrics),
    )
}

/// Build the response for a same-token idempotent replay. The request matched
/// the first call's, return options included (see [`token_material`]), so
/// capacity is recomputed as a transactional READ against the image sizes the
/// first call recorded rather than re-serving its write numbers, in the
/// request's `ReturnConsumedCapacity` mode. The read cost is computed at 4KB
/// read granularity, which diverges from the first-call write magnitude above
/// 1KB. `cached` is what the first call stored: its response, and the image
/// sizes to bill against, under each table's bare name.
///
/// The replay's `ConsumedCapacity` names each table the way the replay did,
/// not the way the first request did (captured eu-west-2 and us-west-2,
/// 2026-11-30). Its `ItemCollectionMetrics` is keyed the same way, so one
/// answer spells its table one way; that is not captured.
pub(crate) fn replay_response(
    cached: &CachedWrite,
    request: &TransactWriteItemsRequest,
) -> CachedWrite {
    // The replay matched a request that went through, so its tables resolve.
    let mut items = request.transact_items.clone();
    let spellings = crate::table_arn::Spellings::resolve_each(&mut items, action_table_name)
        .unwrap_or_default();
    let mut consumed_capacity = crate::types::build_transactional_capacity(
        &crate::actions::index_capacity::transactional_read_units(&cached.replay_sizes),
        &request.return_consumed_capacity,
        crate::types::transactional_read_capacity,
    );
    spellings.echo(&mut consumed_capacity);
    // The first call's metrics are keyed as it spelt each table.
    let item_collection_metrics = cached
        .response
        .item_collection_metrics
        .clone()
        .map(|metrics| {
            spellings.rekey(
                metrics
                    .into_iter()
                    .map(|(mut table, metrics)| {
                        let _ =
                            crate::table_arn::resolve(&mut table, crate::table_arn::Plane::Data);
                        (table, metrics)
                    })
                    .collect(),
            )
        });
    CachedWrite {
        response: TransactWriteItemsResponse {
            consumed_capacity,
            item_collection_metrics,
        },
        replay_sizes: cached.replay_sizes.clone(),
    }
}

/// Run every action, returning what each contributed to `ConsumedCapacity`
/// and the item collection metrics, when the request asks for them.
///
/// Both are only meaningful when the whole transaction commits; a
/// cancellation returns an error and reports neither.
///
/// Every action runs even after one has failed, so the cancellation gives a
/// reason for each. A failure of the storage itself (a full disk, an I/O
/// error, anything not reported as a failed condition or a validation error)
/// stops the transaction there and is returned as it is: SQLite may already
/// have rolled the whole transaction back for it, and an action run after
/// that would commit on its own.
///
/// An action whose key does not match its table's schema cancels the
/// transaction with that reason and every other action is reported `None`,
/// one whose own condition fails or whose update is refused included, before
/// it or after it (run on DynamoDB in eu-west-2, 2026-11-29, for a Delete key
/// of the wrong type beside a failing ConditionCheck and a refused Update).
///
/// An Update whose DELETE operand is not a set (see [`delete_operand_refusal`])
/// refuses the request in place of the cancellation when it is the only thing
/// wrong, or when what else failed is that Update's own condition or its
/// operand against the stored attribute: those are the cases captured. Any
/// other failure, in that action or another, a condition `operand_fault`
/// refuses included, is reported as it would be without the refusal, since
/// how DynamoDB orders the two is not captured.
/// The refusal is decided after every action has run, so a fault found as an
/// action runs, such as an empty key value, still comes first. The size
/// limits an [`Outcome`] holds back are judged after it, so where one of them
/// meets the refusal, the refusal is given; nothing captured orders the two.
///
/// `operand_fault` is what [`validate_condition_operands`] found in the
/// request, if anything. It is returned in place of a commit, or of a
/// cancellation made of failed conditions alone, and the transaction is
/// rolled back for it as it is for a cancellation. An action that cannot be
/// run at all (a key that doesn't fit its table, an update that fails) still
/// cancels the transaction with its own reason, as it did before the operand
/// rules existed.
async fn execute_within_transaction<S: StorageBackend>(
    storage: &S,
    items: &[TransactWriteItem],
    capacity_mode: Option<&str>,
    return_item_collection_metrics: &Option<String>,
    operand_fault: Option<DynoxideError>,
) -> Result<(Vec<WriteCapacity>, Option<CollectionMetrics>)> {
    let mut cancellation_reasons: Vec<CancellationReason> = Vec::with_capacity(items.len());
    let mut capacity: Vec<WriteCapacity> = Vec::with_capacity(items.len());
    let mut has_failure = false;
    let mut delete_refusal: Option<DynoxideError> = None;
    let mut failure_outside_refusal = false;
    // The actions held back for a size limit, by position: see `Outcome`.
    let mut held_back: Vec<(usize, DynoxideError, bool)> = Vec::new();
    // Whether an Update is over the statement limit: see `Outcome`.
    let mut over_statement_limit = false;

    for (position, item) in items.iter().enumerate() {
        let own_refusal = delete_operand_refusal(item);
        let reason = execute_single_action(storage, item, capacity_mode).await;
        match reason {
            Ok(outcome) => {
                match outcome {
                    Outcome::Written(action_capacity) => capacity.push(action_capacity),
                    Outcome::HeldBack { refusal, cancels } => {
                        held_back.push((position, refusal, cancels));
                    }
                    Outcome::OverStatementLimit => over_statement_limit = true,
                }
                cancellation_reasons.push(CancellationReason {
                    code: "None".to_string(),
                    message: None,
                    item: None,
                });
            }
            Err(e) => {
                // An empty-value key (empty string or empty binary) surfaces top-level:
                // returning here rolls the transaction back. Other errors become
                // cancellation reasons below (#95).
                if matches!(e, DynoxideError::KeyEmptyValueValidation(_)) {
                    return Err(e);
                }
                let explained_by_refusal = own_refusal.is_some()
                    && match &e {
                        DynoxideError::ConditionalCheckFailedException(..) => true,
                        DynoxideError::ValidationException(message) => {
                            message == crate::expressions::OPERAND_TYPE
                        }
                        _ => false,
                    };
                failure_outside_refusal |= !explained_by_refusal;
                let message = Some(e.to_string());
                let (code, item) = match e {
                    DynoxideError::ConditionalCheckFailedException(_, item) => {
                        ("ConditionalCheckFailed".to_string(), item)
                    }
                    DynoxideError::ValidationException(_) => ("ValidationError".to_string(), None),
                    storage_failure => return Err(storage_failure),
                };
                has_failure = true;
                cancellation_reasons.push(CancellationReason {
                    code,
                    message,
                    item,
                });
            }
        }
        if delete_refusal.is_none() {
            delete_refusal = own_refusal;
        }
    }

    // A condition the operand rules refuse is a fault beside the refusal too,
    // and is answered below as it would be without it.
    if let Some(refusal) = delete_refusal
        && !failure_outside_refusal
        && operand_fault.is_none()
    {
        return Err(refusal);
    }

    let unrunnable = cancellation_reasons
        .iter()
        .any(|reason| reason.code == "ValidationError");
    if let Some(fault) = operand_fault
        && !unrunnable
    {
        return Err(fault);
    }

    if has_failure {
        let is_key_mismatch = |reason: &CancellationReason| {
            reason.code == "ValidationError"
                && reason.message.as_deref() == Some(helpers::KEY_SCHEMA_MISMATCH)
        };
        if cancellation_reasons.iter().any(is_key_mismatch) {
            for reason in &mut cancellation_reasons {
                if !is_key_mismatch(reason) {
                    *reason = CancellationReason {
                        code: "None".to_string(),
                        message: None,
                        item: None,
                    };
                }
            }
        }
        let codes: Vec<&str> = cancellation_reasons
            .iter()
            .map(|r| r.code.as_str())
            .collect();
        let message = format!(
            "Transaction cancelled, please refer cancellation reasons for specific reasons [{}]",
            codes.join(", ")
        );
        return Err(DynoxideError::TransactionCanceledException(
            message,
            cancellation_reasons,
        ));
    }

    // Every action has been tried and none cancelled the transaction for a
    // fault it always had an answer for, so the size limits held back are
    // reported now. Returning here rolls back whatever the other actions
    // wrote.
    //
    // A Put over 400KB is a ValidationException for the whole request, not a
    // cancellation, and so is one that is over it with its index entries.
    if let Some(position) = held_back.iter().position(|(_, _, cancels)| !cancels) {
        return Err(held_back.swap_remove(position).1);
    }
    if !held_back.is_empty() {
        for (position, refusal, _) in held_back {
            cancellation_reasons[position] = CancellationReason {
                code: "ValidationError".to_string(),
                message: Some(refusal.to_string()),
                item: None,
            };
        }
        let codes: Vec<&str> = cancellation_reasons
            .iter()
            .map(|r| r.code.as_str())
            .collect();
        let message = format!(
            "Transaction cancelled, please refer cancellation reasons for specific reasons [{}]",
            codes.join(", ")
        );
        return Err(DynoxideError::TransactionCanceledException(
            message,
            cancellation_reasons,
        ));
    }

    // An Update over the statement limit is refused for the whole request,
    // in UpdateItem's words. Returning here rolls back whatever the other
    // actions wrote.
    if over_statement_limit {
        return Err(DynoxideError::ValidationException(
            "Item size to update has exceeded the maximum allowed size".to_string(),
        ));
    }

    let metrics = item_collection_metrics(storage, items, return_item_collection_metrics).await?;
    Ok((capacity, metrics))
}

/// `ItemCollectionMetrics` as the response carries them: per table, one entry
/// for each item collection.
type CollectionMetrics = HashMap<String, Vec<crate::types::ItemCollectionMetrics>>;

/// The item collection metrics of a transaction whose actions have all run,
/// built as BatchWriteItem builds them: asked for with `SIZE`, for tables
/// with a local secondary index, one entry per collection written to however
/// many actions wrote to it, under the table's name (run on DynamoDB in
/// eu-west-2, 2026-11-29, for one Put). `None` when there is nothing to
/// report.
///
/// A Put, an Update and a Delete each count for the collection their key
/// names. A ConditionCheck writes nothing and is left out; whether DynamoDB
/// reports its collection is not captured.
///
/// Read inside the write transaction, so the sizes are those the transaction
/// leaves behind and nothing else can write between it and the read.
async fn item_collection_metrics<S: StorageBackend>(
    storage: &S,
    items: &[TransactWriteItem],
    return_item_collection_metrics: &Option<String>,
) -> Result<Option<CollectionMetrics>> {
    if return_item_collection_metrics.as_deref() != Some("SIZE") {
        return Ok(None);
    }
    let mut metrics = CollectionMetrics::new();
    let mut seen: HashSet<(&str, String)> = HashSet::new();
    for item in items {
        let (table_name, key_source) = if let Some(ref put) = item.put {
            (put.table_name.as_str(), &put.item)
        } else if let Some(ref update) = item.update {
            (update.table_name.as_str(), &update.key)
        } else if let Some(ref delete) = item.delete {
            (delete.table_name.as_str(), &delete.key)
        } else {
            continue;
        };
        let meta = helpers::require_table(storage, table_name).await?;
        if meta.lsi_definitions.is_none() {
            continue;
        }
        let key_schema = helpers::parse_key_schema(&meta)?;
        let Some(pk_value) = key_source.get(&key_schema.partition_key) else {
            continue;
        };
        let Some(pk) = pk_value.to_key_string() else {
            continue;
        };
        if !seen.insert((table_name, pk.clone())) {
            continue;
        }
        if let Some(entry) = helpers::build_item_collection_metrics(
            storage,
            &meta,
            &pk,
            &key_schema.partition_key,
            pk_value,
            return_item_collection_metrics,
        )
        .await?
        {
            metrics
                .entry(table_name.to_string())
                .or_default()
                .push(entry);
        }
    }
    Ok((!metrics.is_empty()).then_some(metrics))
}

/// What an action came to when nothing a transaction was always refused for
/// is wrong with it.
enum Outcome {
    /// It did its write, or its check passed.
    Written(WriteCapacity),
    /// It wrote nothing, because its item is over one of two size limits
    /// taken from the standalone writes, where DynamoDB was captured holding
    /// them in eu-west-2 on 2026-11-29: an item's entries in the table's local
    /// secondary indexes count towards its 400KB, and a secondary index key
    /// value is held to the size of a key. A transaction was not captured,
    /// neither that it is held to them nor where they sit among its other
    /// faults. So the refusal is kept until every action has been tried, and
    /// given only when no other fault cancelled the transaction: a
    /// transaction with another fault as well, in any action, gets the answer
    /// it always got.
    HeldBack {
        refusal: DynoxideError,
        /// Whether it is this action's cancellation reason, or a
        /// ValidationException for the whole request as a Put over 400KB is.
        cancels: bool,
    },
    /// It wrote nothing, because it is an Update whose SET and ADD clauses
    /// are given more than an item may hold, sized as UpdateItem sizes them
    /// (see `UpdateExpr::statement_size`).
    ///
    /// DynamoDB was captured holding a transacted Update to this limit, to
    /// the byte and per action, in eu-west-2 and us-west-2 on 30 November and
    /// 1 December 2026: the refusal is a top-level ValidationException, and a
    /// Put beside it is not written. Where it sits among the transaction's
    /// other faults was not captured, so it is reported once every action has
    /// been tried, and only when nothing else cancelled the transaction or
    /// was held back: a transaction with another fault as well, in any
    /// action, gets the answer it always got.
    OverStatementLimit,
}

/// Carry out one action.
async fn execute_single_action<S: StorageBackend>(
    storage: &S,
    item: &TransactWriteItem,
    capacity_mode: Option<&str>,
) -> Result<Outcome> {
    if let Some(ref put) = item.put {
        execute_put(storage, put, capacity_mode).await
    } else if let Some(ref update) = item.update {
        execute_update(storage, update, capacity_mode).await
    } else if let Some(ref delete) = item.delete {
        execute_delete(storage, delete, capacity_mode)
            .await
            .map(Outcome::Written)
    } else if let Some(ref check) = item.condition_check {
        execute_condition_check(storage, check)
            .await
            .map(Outcome::Written)
    } else {
        Err(DynoxideError::ValidationException(
            "TransactItem must contain exactly one of Put, Update, Delete, or ConditionCheck"
                .to_string(),
        ))
    }
}

/// The checks DynamoDB makes on one action from the request alone, before the
/// transaction looks at any table.
///
/// Each failure is a top-level ValidationException rather than a cancellation
/// reason, so nothing is written even when an earlier action was fine. The
/// actions are taken in request order (see [`check_actions`]) and the first
/// failure wins, ahead of a missing table, a duplicate target or an empty key
/// value anywhere in the request. Captured in us-east-1, us-east-2, us-west-2,
/// sa-east-1, eu-west-1, eu-central-1, ap-northeast-1 and ap-southeast-2,
/// 2026-10-08, and in us-east-1 again for the order within an action,
/// 2026-10-09.
///
/// Within one action the `ExpressionAttributeValues` depth comes first, then a
/// Put's item depth, its condition size and its item size, or an Update's
/// UpdateExpression size and then its condition size. The condition's syntax
/// comes last; where it sits against the other checks in the same action was
/// not captured, only that it runs up front.
///
/// eu-west-2 and eu-north-1 are part way through a change: on 2026-10-08 and
/// 2026-10-09 they refused an `ExpressionAttributeValues` entry from 32 levels
/// with the bare nesting message, left the size figure off the
/// ConditionExpression message, and put a Put's item depth ahead of its
/// condition size, where us-east-1 reports the size first. Dynoxide follows
/// the majority except on that last point, which keeps PutItem's order.
fn validate_action_request(item: &TransactWriteItem, deep_key: bool) -> Result<()> {
    // Every action's sets are checked first, empty or with a repeated member,
    // in its item or key and its expression values: ahead of a missing table
    // and a condition's syntax error, as a top-level refusal (us-east-1,
    // eu-west-1 and us-west-2, 2026-10-09), worded on the current layer in
    // every region (captured eu-west-2, us-east-1, eu-west-1 and us-west-2,
    // 2026-11-11).
    validate_action_sets(item)?;
    if let Some(ref put) = item.put {
        validate_expression_value_depth(&put.expression_attribute_values)?;
        for value in put.item.values() {
            crate::validation::validate_nesting_depth(value)?;
        }
        validate_condition_size(put.condition_expression.as_deref())?;
        // A put's size is knowable from the request, unlike an update's, which
        // depends on the stored item and comes back as a cancellation reason.
        if types::item_size(&put.item) > types::MAX_ITEM_SIZE {
            return Err(DynoxideError::ValidationException(
                "Item size has exceeded the maximum allowed size".to_string(),
            ));
        }
        validate_condition_syntax(put.condition_expression.as_deref())?;
        validate_expression_references(
            &put.expression_attribute_names,
            &put.expression_attribute_values,
            put.condition_expression.as_deref(),
            None,
        )?;
    } else if let Some(ref update) = item.update {
        validate_expression_value_depth(&update.expression_attribute_values)?;
        // Unlike the ConditionExpression form, this message carries no size
        // figure, in every region captured.
        if update.update_expression.len() > crate::expressions::MAX_EXPRESSION_BYTES {
            return Err(DynoxideError::ValidationException(
                "Invalid UpdateExpression: Expression size has exceeded the maximum allowed size;"
                    .to_string(),
            ));
        }
        // An empty expression is refused here, ahead of the table lookup,
        // where it used to parse as an update that changes nothing and write
        // the key alone (captured eu-west-2 and us-east-1, 2026-10-09).
        if update.update_expression.is_empty() {
            return Err(DynoxideError::ValidationException(
                "Invalid UpdateExpression: The expression can not be empty;".to_string(),
            ));
        }
        let update_expression = crate::expressions::update::parse(&update.update_expression)
            .map_err(DynoxideError::ValidationException)?;
        validate_condition_size(update.condition_expression.as_deref())?;
        validate_condition_syntax(update.condition_expression.as_deref())?;
        validate_expression_references(
            &update.expression_attribute_names,
            &update.expression_attribute_values,
            update.condition_expression.as_deref(),
            Some(&update_expression),
        )?;
    } else if let Some(ref delete) = item.delete {
        validate_expression_value_depth(&delete.expression_attribute_values)?;
        validate_keyed_condition_size(
            delete.condition_expression.as_deref(),
            &delete.key,
            deep_key,
        )?;
        validate_condition_syntax(delete.condition_expression.as_deref())?;
        validate_expression_references(
            &delete.expression_attribute_names,
            &delete.expression_attribute_values,
            delete.condition_expression.as_deref(),
            None,
        )?;
    } else if let Some(ref check) = item.condition_check {
        validate_expression_value_depth(&check.expression_attribute_values)?;
        validate_keyed_condition_size(Some(&check.condition_expression), &check.key, deep_key)?;
        validate_condition_syntax(Some(&check.condition_expression))?;
        validate_expression_references(
            &check.expression_attribute_names,
            &check.expression_attribute_values,
            Some(&check.condition_expression),
            None,
        )?;
    }
    Ok(())
}

/// The empty or duplicated sets in one action, item or key first and then its
/// expression values, each in key order, worded by the layer the request's
/// values were read on. A refused expression value is reported bare, as
/// DynamoDB reports it in every region (captured eu-west-2, us-east-1,
/// eu-west-1 and us-west-2, 2026-11-11).
fn validate_action_sets(item: &TransactWriteItem) -> Result<()> {
    let (values, values_map) = if let Some(ref put) = item.put {
        (&put.item, &put.expression_attribute_values)
    } else if let Some(ref update) = item.update {
        (&update.key, &update.expression_attribute_values)
    } else if let Some(ref delete) = item.delete {
        (&delete.key, &delete.expression_attribute_values)
    } else if let Some(ref check) = item.condition_check {
        (&check.key, &check.expression_attribute_values)
    } else {
        return Ok(());
    };
    let layer = crate::types::current_value_layer();
    let in_key_order = |map: &HashMap<String, AttributeValue>| {
        let mut names: Vec<&String> = map.keys().collect();
        names.sort();
        names
            .into_iter()
            .find_map(|name| crate::validation::find_set_error(&map[name], layer))
    };
    match in_key_order(values).or_else(|| values_map.as_ref().and_then(in_key_order)) {
        Some(message) => Err(DynoxideError::ValidationException(message)),
        None => Ok(()),
    }
}

/// The names and values an action's expressions refer to, checked from the
/// request alone: a value the condition names but the request doesn't define,
/// then any name or value no expression uses (names first). Both are refused
/// up front, ahead of a missing table, a duplicate target or a bad key, and in
/// request order against the other actions' checks. Captured us-east-1 and
/// eu-west-2, 2026-10-09.
///
/// An action with no expression at all is left alone. us-east-1 accepts a Put
/// that carries ExpressionAttributeValues and no ConditionExpression and
/// writes it; eu-west-2 refuses it ("ExpressionAttributeValues can only be
/// specified when using expressions"). Dynoxide follows us-east-1.
///
/// An UpdateExpression's references are only marked as used here; whether
/// they resolve is still checked as the action runs.
fn validate_expression_references(
    names: &Option<HashMap<String, String>>,
    values: &Option<HashMap<String, AttributeValue>>,
    condition: Option<&str>,
    update: Option<&crate::expressions::update::UpdateExpr>,
) -> Result<()> {
    if condition.is_none() && update.is_none() {
        return Ok(());
    }
    let tracker = crate::expressions::TrackedExpressionAttributes::new(names, values);
    if let Some(update) = update {
        tracker.track_update_expr(update);
        // Overlapping target paths are refused here, before anything is
        // written, without the envelope UpdateItem's carries.
        crate::expressions::update::check_target_overlaps(update, &tracker)
            .map_err(DynoxideError::ValidationException)?;
    }
    if let Some(condition) = condition {
        // Syntax has already been checked, so this parses.
        let parsed = crate::expressions::condition::parse(condition).map_err(|e| {
            DynoxideError::ValidationException(format!("Invalid ConditionExpression: {e}"))
        })?;
        crate::expressions::condition::track_references(&parsed, &tracker).map_err(|e| {
            DynoxideError::ValidationException(format!("Invalid ConditionExpression: {e}"))
        })?;
    }
    tracker.check_unused()
}

/// The deepest `ExpressionAttributeValues` entry a transaction accepts, one past
/// the stored-item limit. A 32-level entry that is only compared is evaluated,
/// and one an Update writes is caught by the stored-item cap on the finished
/// item; from 33 levels the entry is refused up front, used or not.
const MAX_EXPRESSION_VALUE_DEPTH: usize = 32;

fn validate_expression_value_depth(values: &Option<HashMap<String, AttributeValue>>) -> Result<()> {
    let Some(values) = values else {
        return Ok(());
    };
    let mut keys: Vec<&String> = values.keys().collect();
    keys.sort();
    for key in keys {
        if crate::validation::nesting_depth(&values[key]) > MAX_EXPRESSION_VALUE_DEPTH {
            return Err(DynoxideError::ValidationException(format!(
                "ExpressionAttributeValues contains invalid value: Nesting Levels have exceeded \
                 supported limits: Attributes in the item have nested levels beyond supported \
                 limit for key {key}"
            )));
        }
    }
    Ok(())
}

/// An empty or unparseable ConditionExpression is refused up front, where it
/// used to surface as a cancellation reason. Captured for a ConditionCheck in
/// us-east-1 and eu-west-2, 2026-10-09; the other actions take the same member
/// and PutItem, UpdateItem and DeleteItem refuse it the same way.
fn validate_condition_syntax(expression: Option<&str>) -> Result<()> {
    let Some(expr) = expression else {
        return Ok(());
    };
    if expr.is_empty() {
        return Err(DynoxideError::ValidationException(
            "Invalid ConditionExpression: The expression can not be empty;".to_string(),
        ));
    }
    crate::expressions::condition::parse(expr).map_err(|e| {
        DynoxideError::ValidationException(format!("Invalid ConditionExpression: {e}"))
    })?;
    Ok(())
}

/// A condition whose operands DynamoDB refuses whatever the item holds is a
/// top-level ValidationException, where it used to cancel the transaction as
/// a failed condition. The message is PutItem's without the envelope.
///
/// Captured on DynamoDB in eu-west-2, 2026-11-29: `n > :v` with a BOOL on each
/// of the four actions, and `attribute_type` with a type name DynamoDB doesn't
/// have on a ConditionCheck, each as the only fault in its request. The other
/// operand rules ([`condition::validate_static`],
/// [`condition::validate_operand_semantics`] and the rest of
/// [`condition::validate_operand_rules`]) are refused the same way without a
/// capture of their own: BETWEEN with bounds of two types or the wrong way
/// round, `begins_with` with a value that is no string, an operand compared
/// with itself.
///
/// Nothing captured says where DynamoDB puts this among a transaction's other
/// refusals, so a request with another fault besides still reports that one.
/// The fault found here is kept until every check made before the
/// transaction starts has passed, the tables' existence included, and the
/// actions have been run: an empty key value, or an action that cancels the
/// transaction with a `ValidationError` reason, is reported as it was. Only a
/// transaction that would otherwise commit, or be cancelled for failed
/// conditions alone, is refused for its operands.
///
/// [`condition::validate_static`]: crate::expressions::condition::validate_static
/// [`condition::validate_operand_semantics`]: crate::expressions::condition::validate_operand_semantics
/// [`condition::validate_operand_rules`]: crate::expressions::condition::validate_operand_rules
fn validate_condition_operands(item: &TransactWriteItem) -> Result<()> {
    use crate::expressions::condition;
    let (expression, names, values) = if let Some(ref put) = item.put {
        (
            put.condition_expression.as_deref(),
            &put.expression_attribute_names,
            &put.expression_attribute_values,
        )
    } else if let Some(ref update) = item.update {
        (
            update.condition_expression.as_deref(),
            &update.expression_attribute_names,
            &update.expression_attribute_values,
        )
    } else if let Some(ref delete) = item.delete {
        (
            delete.condition_expression.as_deref(),
            &delete.expression_attribute_names,
            &delete.expression_attribute_values,
        )
    } else if let Some(ref check) = item.condition_check {
        (
            Some(check.condition_expression.as_str()),
            &check.expression_attribute_names,
            &check.expression_attribute_values,
        )
    } else {
        return Ok(());
    };
    let Some(expr) = expression else {
        return Ok(());
    };
    // Syntax has already been checked, so this parses.
    condition::parse(expr)
        .and_then(|parsed| {
            condition::validate_static(&parsed, values)?;
            condition::validate_operand_semantics(&parsed, names, values)?;
            condition::validate_operand_rules(expr, &parsed, names, values)
        })
        .map_err(|e| {
            DynoxideError::ValidationException(format!("Invalid ConditionExpression: {e}"))
        })
}

/// How deep a Delete's or ConditionCheck's key nests before a condition that
/// is too long is refused with its size in bytes.
pub(crate) const KEY_NESTING_FOR_SIZE_FIGURE: usize = 61;

/// A Delete's or ConditionCheck's condition over 4,096 bytes, which DynamoDB
/// answers by how deep the same action's key nests. Captured in eu-west-2 and
/// us-west-2 on 1 December 2026, with the same answers in both, for a table
/// that doesn't exist, a key holding a string inside N maps, and a condition
/// of 4,097 bytes (one function call) or 4,109 bytes (an AND chain):
///
/// - to 31 levels, `...size;` with no figure (N = 0, 1 and 31);
/// - from 32 to 60 levels, the key's nesting refusal, as with a short
///   condition or none (N = 32 and 33, and on a Delete every level from 34 to
///   60 that was sampled);
/// - from 61 levels, `...size; expression size: <bytes>` (on a Delete at
///   every level sampled from 61 to 100, and on a ConditionCheck at 100).
///
/// The switch at 61 levels is DynamoDB's, seen on a Delete between 60 and 61;
/// a ConditionCheck between 34 and 99 is inferred to switch at the same
/// level. `deep_key` says the key nested that far before it was swapped for a
/// stand-in (see `crate::deep_nesting`); otherwise the key is measured here.
fn validate_keyed_condition_size(
    expression: Option<&str>,
    key: &HashMap<String, AttributeValue>,
    deep_key: bool,
) -> Result<()> {
    let Some(expr) = expression else {
        return Ok(());
    };
    if crate::expressions::check_expression_size(expr).is_ok() {
        return Ok(());
    }
    if deep_key || crate::value_nesting::key_wraps_more_than(key, KEY_NESTING_FOR_SIZE_FIGURE - 1) {
        return Err(DynoxideError::ValidationException(format!(
            "Invalid ConditionExpression: Expression size has exceeded the maximum allowed size; \
             expression size: {}",
            expr.len()
        )));
    }
    crate::value_nesting::check_key(key)?;
    validate_condition_size(Some(expr))
}

fn validate_condition_size(expression: Option<&str>) -> Result<()> {
    if let Some(expr) = expression {
        crate::expressions::check_expression_size(expr).map_err(|e| {
            DynoxideError::ValidationException(format!("Invalid ConditionExpression: {e}"))
        })?;
    }
    Ok(())
}

async fn execute_put<S: StorageBackend>(
    storage: &S,
    put: &TransactPut,
    capacity_mode: Option<&str>,
) -> Result<Outcome> {
    crate::validation::validate_table_name(&put.table_name)?;
    let meta = helpers::require_table_for_item_op(storage, &put.table_name).await?;
    let key_schema = helpers::parse_key_schema(&meta)?;

    helpers::validate_item_keys(&put.item, &key_schema, &meta)?;
    crate::validation::validate_item_attribute_values(&put.item)?;

    // Deduplicate sets - need a mutable copy since put is borrowed immutably
    let mut item = put.item.clone();
    crate::validation::normalize_item_sets(&mut item);

    // The item-size limit was applied to this put before the transaction opened,
    // and normalising cannot grow the item, so there is nothing to recheck here.
    // What the row records and the write is charged is the billed size, with a
    // vector attribute at 4 bytes per dimension.
    let vector_defs = super::vector_index::parse_vector_defs(&meta)?;
    let size = types::billed_item_size(&item, &vector_defs);

    // TODO: validation must precede this call -- if reaching this line, caller has already validated keys.
    let (pk, sk) = helpers::extract_key_strings(&item, &key_schema)?;

    let tracker = crate::expressions::TrackedExpressionAttributes::new(
        &put.expression_attribute_names,
        &put.expression_attribute_values,
    );

    // Pre-register references statically before runtime evaluation
    if let Some(ref cond_expr) = put.condition_expression
        && let Ok(parsed) = crate::expressions::condition::parse(cond_expr)
    {
        tracker.track_condition_expr(&parsed);
    }

    // Evaluate condition if present
    if let Some(ref cond_expr) = put.condition_expression {
        let existing_json = storage.get_item(meta.data_table(), &pk, &sk).await?;
        let existing_item: Item = existing_json
            .as_ref()
            .and_then(|j| serde_json::from_str(j).ok())
            .unwrap_or_default();

        let return_item = if put.return_values_on_condition_check_failure.as_deref()
            == Some("ALL_OLD")
            && !existing_item.is_empty()
        {
            Some(existing_item.clone())
        } else {
            None
        };
        check_condition_tracked(cond_expr, &existing_item, &tracker, return_item)?;
    }

    // With no ConditionExpression there is nothing to check the values
    // against, and the transaction goes ahead (see validate_expression_references).
    if put.condition_expression.is_some() {
        tracker.check_unused()?;
    }

    // The two size limits of `Outcome::HeldBack`, checked last, once nothing
    // else is wrong with this action, and before it writes anything.
    //
    // The item's entries in the table's local secondary indexes count towards
    // its 400KB. The limit is the table's, not an operation's, so a Put cannot
    // store what PutItem refuses. In the words of a Put over 400KB, and like
    // it a refusal of the whole request.
    if meta.lsi_definitions.is_some()
        && helpers::over_limit_with_local_index_entries(
            &item,
            types::item_size(&item),
            &meta,
            &key_schema,
        )?
    {
        return Ok(Outcome::HeldBack {
            refusal: DynoxideError::ValidationException(
                "Item size has exceeded the maximum allowed size".to_string(),
            ),
            cancels: false,
        });
    }
    // A secondary index key value is held to the size of a key, as this
    // action's cancellation reason, which a wrong-typed one is.
    if let Err(refusal) = helpers::refuse_oversized_index_keys(&item, &meta, &key_schema, None) {
        return Ok(Outcome::HeldBack {
            refusal,
            cancels: true,
        });
    }

    let item_json = serde_json::to_string(&item)
        .map_err(|e| DynoxideError::InternalServerError(e.to_string()))?;
    let old_json = storage
        .put_item(meta.data_table(), &pk, &sk, &item_json, size)
        .await?;

    let old_item: Option<Item> = old_json.and_then(|j| serde_json::from_str(&j).ok());

    let target = super::gsi::IndexWrite {
        meta: &meta,
        pk: &pk,
        sk: &sk,
        pk_attr: &key_schema.partition_key,
        sk_attr: key_schema.sort_key.as_deref(),
        old_item: old_item.as_ref(),
        capacity_mode,
    };

    let gsi_units = super::gsi::maintain_gsis_after_write(storage, &meta, &target, &item).await?;

    let lsi_units = super::lsi::maintain_lsis_after_write(storage, &meta, &target, &item).await?;

    let vector_bytes =
        super::vector_index::maintain_vector_indexes_after_write(storage, &meta, &target, &item)
            .await?;

    // Record stream event
    crate::streams::record_stream_event(storage, &meta, old_item.as_ref(), Some(&item)).await?;

    Ok(Outcome::Written(
        WriteCapacity::new(
            &put.table_name,
            old_item
                .as_ref()
                .map(|old| types::billed_item_size(old, &vector_defs)),
            Some(size),
            gsi_units,
            lsi_units,
        )
        .with_vector_bytes(vector_bytes),
    ))
}

async fn execute_update<S: StorageBackend>(
    storage: &S,
    update: &TransactUpdate,
    capacity_mode: Option<&str>,
) -> Result<Outcome> {
    crate::validation::validate_table_name(&update.table_name)?;
    let meta = helpers::require_table_for_item_op(storage, &update.table_name).await?;
    let key_schema = helpers::parse_key_schema(&meta)?;

    helpers::validate_key_only(&update.key, &key_schema)?;
    // TODO: validation must precede this call -- if reaching this line, caller has already validated keys.
    let (pk, sk) = helpers::extract_key_strings(&update.key, &key_schema)?;

    let existing_json = storage.get_item(meta.data_table(), &pk, &sk).await?;
    let existing_item: Item = existing_json
        .as_ref()
        .and_then(|j| serde_json::from_str(j).ok())
        .unwrap_or_default();

    let tracker = crate::expressions::TrackedExpressionAttributes::new(
        &update.expression_attribute_names,
        &update.expression_attribute_values,
    );

    // Pre-register references statically before runtime evaluation
    if let Some(ref cond_expr) = update.condition_expression
        && let Ok(parsed) = crate::expressions::condition::parse(cond_expr)
    {
        tracker.track_condition_expr(&parsed);
    }
    if let Ok(parsed) = crate::expressions::update::parse(&update.update_expression) {
        tracker.track_update_expr(&parsed);
    }

    // Evaluate condition against the original existing item BEFORE populating
    // key attributes for upsert. Otherwise attribute_exists(PK) would always
    // pass because the key was pre-populated.
    if let Some(ref cond_expr) = update.condition_expression {
        let return_item = if update.return_values_on_condition_check_failure.as_deref()
            == Some("ALL_OLD")
            && existing_json.is_some()
        {
            Some(existing_item.clone())
        } else {
            None
        };
        check_condition_tracked(cond_expr, &existing_item, &tracker, return_item)?;
    }

    // Build the mutable item for the update expression.
    // If new item (upsert), populate key attrs.
    let mut item = existing_item;
    if existing_json.is_none() {
        for (k, v) in &update.key {
            item.insert(k.clone(), v.clone());
        }
    }
    let before_item = item.clone();

    // Apply update expression
    let parsed = crate::expressions::update::parse(&update.update_expression)
        .map_err(DynoxideError::ValidationException)?;
    // A key attribute cannot be the target of any clause. The row is stored
    // under the request's key, so a SET of `pk` would leave another key value
    // inside it. Reported as this action's cancellation reason.
    helpers::refuse_key_attribute_targets(
        &parsed,
        &key_schema,
        &update.expression_attribute_names,
    )?;
    // With no item under the key, an Update made only of REMOVE and DELETE
    // clauses has nothing to store. The transaction commits and this action
    // stores nothing: no item, no index entry, no stream record. A nested
    // target such as `b.c` has no document to be checked against either.
    // Captured in eu-west-2 and us-west-2, 2026-11-30, as UpdateItem answers
    // the same update. The action is still charged one write, which the
    // transaction doubles, and no index (same capture).
    if existing_json.is_none() && parsed.only_takes_away() {
        // The references still have to be defined: an undefined name or value
        // cancels the action as it does when the item exists.
        crate::expressions::update::resolve_takeaway_references(&parsed, &tracker)
            .map_err(DynoxideError::ValidationException)?;
        return Ok(Outcome::Written(WriteCapacity::new(
            &update.table_name,
            None,
            None,
            HashMap::new(),
            HashMap::new(),
        )));
    }
    crate::expressions::update::apply(&mut item, &parsed, &tracker)
        .map_err(DynoxideError::ValidationException)?;

    tracker.check_unused()?;

    // A transaction cancels an Update whose finished item is nested too deep
    // with the short form of the nesting message, without the clause about the
    // item's attributes. Captured us-east-1, 2026-10-09.
    crate::validation::validate_updated_item_nesting(&item)?;

    // Validate attribute values after update expression applied
    crate::validation::validate_item_attribute_values(&item)?;
    crate::validation::normalize_item_sets(&mut item);

    // Reject an index key this update set to an invalid value (see helpers).
    let written = helpers::attributes_named_by_update(&parsed, &update.expression_attribute_names);
    helpers::validate_updated_index_keys(&before_item, &item, &written, &meta)?;

    // The finished item is measured flat, key included: what eu-west-2
    // applied on 2026-11-21, storing a finished item of exactly 409,600. The
    // statement limit UpdateItem also applies is checked last, below.
    let flat_size = types::item_size(&item);
    if flat_size > types::MAX_ITEM_SIZE {
        return Err(DynoxideError::ValidationException(
            "Item size to update has exceeded the maximum allowed size".to_string(),
        ));
    }

    // The two size limits of `Outcome::HeldBack`, checked last, once nothing
    // else is wrong with this action, and before it writes anything. Both are
    // this action's cancellation reason, as an Update over 400KB is.
    //
    // The item's entries in the table's local secondary indexes count towards
    // its 400KB, in the words of an Update over 400KB.
    if helpers::over_limit_with_local_index_entries(&item, flat_size, &meta, &key_schema)? {
        return Ok(Outcome::HeldBack {
            refusal: DynoxideError::ValidationException(
                "Item size to update has exceeded the maximum allowed size".to_string(),
            ),
            cancels: true,
        });
    }
    // A secondary index key value is held to the size of a key, when this
    // update names it.
    let names_it = |attribute: &str| {
        helpers::update_writes_attribute(&parsed, &update.expression_attribute_names, attribute)
    };
    if let Err(refusal) =
        helpers::refuse_oversized_index_keys(&item, &meta, &key_schema, Some(&names_it))
    {
        return Ok(Outcome::HeldBack {
            refusal,
            cancels: true,
        });
    }
    // The statement limit, which needs nothing from the stored item but is
    // reported only once nothing else is wrong (see `Outcome`).
    let statement_size = parsed
        .statement_size(&tracker)
        .map_err(DynoxideError::ValidationException)?;
    if statement_size > types::MAX_ITEM_SIZE {
        return Ok(Outcome::OverStatementLimit);
    }

    let vector_defs = super::vector_index::parse_vector_defs(&meta)?;
    let size = types::billed_item_size(&item, &vector_defs);

    // Save old item reference for streams
    let old_for_stream = existing_json.clone();

    let item_json = serde_json::to_string(&item)
        .map_err(|e| DynoxideError::InternalServerError(e.to_string()))?;
    storage
        .put_item(meta.data_table(), &pk, &sk, &item_json, size)
        .await?;

    let old_item: Option<Item> = old_for_stream.and_then(|j| serde_json::from_str(&j).ok());

    let target = super::gsi::IndexWrite {
        meta: &meta,
        pk: &pk,
        sk: &sk,
        pk_attr: &key_schema.partition_key,
        sk_attr: key_schema.sort_key.as_deref(),
        old_item: old_item.as_ref(),
        capacity_mode,
    };

    let gsi_units = super::gsi::maintain_gsis_after_write(storage, &meta, &target, &item).await?;

    let lsi_units = super::lsi::maintain_lsis_after_write(storage, &meta, &target, &item).await?;

    let vector_bytes =
        super::vector_index::maintain_vector_indexes_after_write(storage, &meta, &target, &item)
            .await?;

    // Record stream event
    crate::streams::record_stream_event(storage, &meta, old_item.as_ref(), Some(&item)).await?;

    // `old_item` comes from the stored JSON rather than from the assembled item,
    // which matters on an upsert: the assembled item carries the key attributes
    // this function injected, and charging against that would read as a key move
    // rather than an insert.
    Ok(Outcome::Written(
        WriteCapacity::new(
            &update.table_name,
            old_item
                .as_ref()
                .map(|old| types::billed_item_size(old, &vector_defs)),
            Some(size),
            gsi_units,
            lsi_units,
        )
        .with_vector_bytes(vector_bytes),
    ))
}

async fn execute_delete<S: StorageBackend>(
    storage: &S,
    delete: &TransactDelete,
    capacity_mode: Option<&str>,
) -> Result<WriteCapacity> {
    crate::validation::validate_table_name(&delete.table_name)?;
    let meta = helpers::require_table_for_item_op(storage, &delete.table_name).await?;
    let key_schema = helpers::parse_key_schema(&meta)?;

    helpers::validate_key_only(&delete.key, &key_schema)?;
    // TODO: validation must precede this call -- if reaching this line, caller has already validated keys.
    let (pk, sk) = helpers::extract_key_strings(&delete.key, &key_schema)?;

    let tracker = crate::expressions::TrackedExpressionAttributes::new(
        &delete.expression_attribute_names,
        &delete.expression_attribute_values,
    );

    // Pre-register references statically before runtime evaluation
    if let Some(ref cond_expr) = delete.condition_expression
        && let Ok(parsed) = crate::expressions::condition::parse(cond_expr)
    {
        tracker.track_condition_expr(&parsed);
    }

    // Evaluate condition if present
    if let Some(ref cond_expr) = delete.condition_expression {
        let existing_json = storage.get_item(meta.data_table(), &pk, &sk).await?;
        let existing_item: Item = existing_json
            .as_ref()
            .and_then(|j| serde_json::from_str(j).ok())
            .unwrap_or_default();

        let return_item = if delete.return_values_on_condition_check_failure.as_deref()
            == Some("ALL_OLD")
            && !existing_item.is_empty()
        {
            Some(existing_item.clone())
        } else {
            None
        };
        check_condition_tracked(cond_expr, &existing_item, &tracker, return_item)?;
    }

    // With no ConditionExpression there is nothing to check the values
    // against, and the transaction goes ahead (see validate_expression_references).
    if delete.condition_expression.is_some() {
        tracker.check_unused()?;
    }

    let old_json = storage.delete_item(meta.data_table(), &pk, &sk).await?;
    let old_item: Option<Item> = old_json.and_then(|j| serde_json::from_str(&j).ok());

    let target = super::gsi::IndexWrite {
        meta: &meta,
        pk: &pk,
        sk: &sk,
        pk_attr: &key_schema.partition_key,
        sk_attr: key_schema.sort_key.as_deref(),
        old_item: old_item.as_ref(),
        capacity_mode,
    };

    let gsi_units = super::gsi::maintain_gsis_after_delete(storage, &meta, &target).await?;
    let lsi_units = super::lsi::maintain_lsis_after_delete(storage, &meta, &target).await?;
    let vector_bytes =
        super::vector_index::maintain_vector_indexes_after_delete(storage, &meta, &target).await?;

    // Record stream event
    if old_item.is_some() {
        crate::streams::record_stream_event(storage, &meta, old_item.as_ref(), None).await?;
    }

    let vector_defs = super::vector_index::parse_vector_defs(&meta)?;
    Ok(WriteCapacity::new(
        &delete.table_name,
        old_item
            .as_ref()
            .map(|old| types::billed_item_size(old, &vector_defs)),
        None,
        gsi_units,
        lsi_units,
    )
    .with_vector_bytes(vector_bytes))
}

async fn execute_condition_check<S: StorageBackend>(
    storage: &S,
    check: &TransactConditionCheck,
) -> Result<WriteCapacity> {
    crate::validation::validate_table_name(&check.table_name)?;
    let meta = helpers::require_table_for_item_op(storage, &check.table_name).await?;
    let key_schema = helpers::parse_key_schema(&meta)?;

    helpers::validate_key_only(&check.key, &key_schema)?;
    // TODO: validation must precede this call -- if reaching this line, caller has already validated keys.
    let (pk, sk) = helpers::extract_key_strings(&check.key, &key_schema)?;

    let existing_json = storage.get_item(meta.data_table(), &pk, &sk).await?;
    let existing_item: Item = existing_json
        .as_ref()
        .and_then(|j| serde_json::from_str(j).ok())
        .unwrap_or_default();

    let tracker = crate::expressions::TrackedExpressionAttributes::new(
        &check.expression_attribute_names,
        &check.expression_attribute_values,
    );

    // Pre-register references statically before runtime evaluation
    if let Ok(parsed) = crate::expressions::condition::parse(&check.condition_expression) {
        tracker.track_condition_expr(&parsed);
    }

    let return_item = if check.return_values_on_condition_check_failure.as_deref()
        == Some("ALL_OLD")
        && !existing_item.is_empty()
    {
        Some(existing_item.clone())
    } else {
        None
    };
    check_condition_tracked(
        &check.condition_expression,
        &existing_item,
        &tracker,
        return_item,
    )?;

    tracker.check_unused()?;
    // A check writes nothing and touches no index, and is still charged against
    // the image it read.
    Ok(WriteCapacity::condition_check(
        &check.table_name,
        existing_json.is_some().then_some(&existing_item),
        &super::vector_index::parse_vector_defs(&meta)?,
    ))
}

fn check_condition_tracked(
    expression: &str,
    item: &Item,
    tracker: &crate::expressions::TrackedExpressionAttributes,
    return_item_on_failure: Option<Item>,
) -> Result<()> {
    let parsed = crate::expressions::condition::parse(expression)
        .map_err(DynoxideError::ValidationException)?;
    let result = crate::expressions::condition::evaluate(&parsed, item, tracker)
        .map_err(DynoxideError::ValidationException)?;
    if !result {
        return Err(DynoxideError::ConditionalCheckFailedException(
            "The conditional request failed".to_string(),
            return_item_on_failure,
        ));
    }
    Ok(())
}

/// Get table name and estimated item size for an action.
///
/// For Put, uses the full item size. For Update, includes both the key size
/// and the expression attribute values size (a better approximation of the
/// request payload contribution). For Delete and ConditionCheck, uses key size.
fn get_action_table_and_size(item: &TransactWriteItem) -> (String, usize) {
    if let Some(ref put) = item.put {
        (put.table_name.clone(), types::item_size(&put.item))
    } else if let Some(ref update) = item.update {
        let key_size = types::item_size(&update.key);
        let eav_size = update
            .expression_attribute_values
            .as_ref()
            .map(|vals| vals.values().map(|v| v.size()).sum::<usize>())
            .unwrap_or(0);
        (update.table_name.clone(), key_size + eav_size)
    } else if let Some(ref delete) = item.delete {
        (delete.table_name.clone(), types::item_size(&delete.key))
    } else if let Some(ref check) = item.condition_check {
        (check.table_name.clone(), types::item_size(&check.key))
    } else {
        (String::new(), 0)
    }
}

/// Compute the dedup target (table + pk + sk) for one action's key source, or `None`
/// when the key can't be stringified (non-scalar or missing). Table name and existence
/// are still validated, so a bad name or missing table surfaces up front.
async fn target_for<S: StorageBackend>(
    storage: &S,
    table_name: &str,
    key_source: &HashMap<String, AttributeValue>,
) -> Result<Option<String>> {
    crate::validation::validate_table_name(table_name)?;
    let meta = helpers::require_table_for_item_op(storage, table_name).await?;
    let key_schema = helpers::parse_key_schema(&meta)?;
    match helpers::extract_key_strings(key_source, &key_schema) {
        Ok((pk, sk)) => Ok(Some(format!("{table_name}#{pk}#{sk}"))),
        Err(_) => Ok(None),
    }
}

/// Get a unique target key (table + pk + sk) for duplicate detection, or `None` when
/// the action's key can't form one (see [`target_for`]).
async fn get_item_target<S: StorageBackend>(
    storage: &S,
    item: &TransactWriteItem,
) -> Result<Option<String>> {
    if let Some(ref put) = item.put {
        target_for(storage, &put.table_name, &put.item).await
    } else if let Some(ref update) = item.update {
        target_for(storage, &update.table_name, &update.key).await
    } else if let Some(ref delete) = item.delete {
        target_for(storage, &delete.table_name, &delete.key).await
    } else if let Some(ref check) = item.condition_check {
        target_for(storage, &check.table_name, &check.key).await
    } else {
        Err(DynoxideError::ValidationException(
            "TransactItem must contain exactly one action".to_string(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The public action types' own reader stops at the first expression value
    /// refused for its number and refuses it bare, as the request reader does
    /// on the current layer (captured eu-west-2, us-east-1, eu-west-1 and
    /// us-west-2, 2026-11-11).
    #[test]
    fn the_derived_read_stops_at_the_first_refused_expression_value() {
        let values = serde_json::json!({":a": {"N": "xyz"}, ":b": {"N": "abc"}});
        let expected = format!(
            "{}The parameter cannot be converted to a numeric value: xyz",
            crate::serde_errors::REQUEST_VALIDATION_MARKER
        );
        let put = serde_json::json!({
            "TableName": "t",
            "Item": {"pk": {"S": "a"}},
            "ConditionExpression": "a = :a AND b = :b",
            "ExpressionAttributeValues": values
        });
        let check = serde_json::json!({
            "TableName": "t",
            "Key": {"pk": {"S": "a"}},
            "ConditionExpression": "a = :a AND b = :b",
            "ExpressionAttributeValues": values
        });
        let mut update = check.clone();
        update["UpdateExpression"] = "SET a = :a, b = :b".into();
        let errors = [
            serde_json::from_value::<TransactPut>(put).err(),
            serde_json::from_value::<TransactUpdate>(update).err(),
            serde_json::from_value::<TransactDelete>(check.clone()).err(),
            serde_json::from_value::<TransactConditionCheck>(check).err(),
        ];
        for error in errors {
            assert_eq!(error.expect("the value is refused").to_string(), expected);
        }
    }
}
