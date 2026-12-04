use crate::actions::helpers;
use crate::errors::{CancellationReason, DynoxideError, Result};
use crate::expressions;
use crate::storage_backend::StorageBackend;
use crate::types::{AttributeValue, Item};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

/// The most the items a TransactGetItems returns may come to between them.
///
/// AWS's API reference gives the limit: "The aggregate size of the items in
/// the transaction cannot exceed 4 MB" (read 30 November 2026). A run on
/// DynamoDB bounds it only loosely: ten items of 3,993,720 bytes in all came
/// back and eleven of 4,393,092 were refused (eu-west-2, 2026-11-29). That
/// the limit is 4,194,304 bytes exactly, and that it is counted on item sizes
/// and not on the bytes of the response, are both inferred.
const MAX_RESPONSE_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug, Default)]
pub struct TransactGetItemsRequest {
    pub transact_items: Vec<TransactGetItem>,
    pub return_consumed_capacity: Option<String>,
}

/// The request as it arrives, before an item's `Get` is known to be there.
#[derive(Deserialize)]
struct TransactGetItemsRequestRaw {
    #[serde(rename = "TransactItems")]
    transact_items: Vec<TransactGetItemRaw>,
    #[serde(rename = "ReturnConsumedCapacity", default)]
    return_consumed_capacity: Option<String>,
}

#[derive(Deserialize)]
struct TransactGetItemRaw {
    #[serde(rename = "Get", default)]
    get: Option<TransactGetRaw>,
}

/// A `Get` as it arrives, its names as written (see
/// [`crate::empty_names::action_names`]). Every reader of a `Get`, the MCP
/// tool's included, goes through it.
#[derive(Deserialize)]
struct TransactGetRaw {
    #[serde(rename = "TableName")]
    table_name: String,
    #[serde(
        rename = "Key",
        deserialize_with = "crate::types::deserialize_required_attribute_map"
    )]
    key: HashMap<String, AttributeValue>,
    #[serde(rename = "ProjectionExpression", default)]
    projection_expression: Option<String>,
    #[serde(rename = "ExpressionAttributeNames", default)]
    expression_attribute_names: Option<crate::empty_names::WrittenNames>,
}

impl TransactGetRaw {
    fn holds_null_name(&self) -> bool {
        self.expression_attribute_names
            .as_ref()
            .is_some_and(|names| names.values().any(Option::is_none))
    }
}

impl From<TransactGetRaw> for TransactGet {
    /// A null name is read as an empty one. Without a `ProjectionExpression`
    /// the names are not checked at all, so a null needs no case of its own.
    fn from(raw: TransactGetRaw) -> Self {
        TransactGet {
            expression_attribute_names: crate::empty_names::action_names(
                raw.expression_attribute_names,
                true,
            ),
            table_name: raw.table_name,
            key: raw.key,
            projection_expression: raw.projection_expression,
        }
    }
}

impl<'de> Deserialize<'de> for TransactGetItemsRequest {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let raw = TransactGetItemsRequestRaw::deserialize(deserializer)?;

        // An item without its `Get` (absent or null) is a member constraint,
        // reported together with a `ReturnConsumedCapacity` outside the enum
        // and ahead of every other check (captured in five regions,
        // 2026-10-09). Only a request body can leave it out: the public type
        // requires it.
        let mut errors: Vec<String> = raw
            .transact_items
            .iter()
            .enumerate()
            .filter(|(_, item)| item.get.is_none())
            .map(|(position, _)| {
                format!(
                    "Value null at 'transactItems.{}.member.get' failed to satisfy \
                     constraint: Member must not be null",
                    position + 1
                )
            })
            .collect();
        if !errors.is_empty() {
            if let Some(msg) = crate::validation::return_consumed_capacity_rejection(
                raw.return_consumed_capacity.as_deref(),
            ) {
                errors.push(msg);
            }
            if let Some(msg) = crate::validation::format_validation_errors(&errors) {
                return Err(serde::de::Error::custom(format!("VALIDATION:{msg}")));
            }
        }

        let gets: Vec<TransactGetRaw> = raw
            .transact_items
            .into_iter()
            .filter_map(|item| item.get)
            .collect();

        // More than 100 Gets with a null name among them are refused in the
        // older form, every Get echoed as sent and the null name printed
        // `null`. Without a null the short form is given, from `execute`
        // (captured eu-west-2 and us-east-1, 2026-11-12).
        if gets.len() > 100 && gets.iter().any(TransactGetRaw::holds_null_name) {
            return Err(serde::de::Error::custom(format!(
                "VALIDATION:1 validation error detected: Value '{}' at 'transactItems' failed to satisfy constraint: Member must have length less than or equal to 100",
                gets_echo(&gets)
            )));
        }

        Ok(TransactGetItemsRequest {
            transact_items: gets
                .into_iter()
                .map(|get| TransactGetItem { get: get.into() })
                .collect(),
            return_consumed_capacity: raw.return_consumed_capacity,
        })
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct TransactGetItem {
    #[serde(rename = "Get")]
    pub get: TransactGet,
}

#[derive(Debug, Default, Deserialize)]
#[serde(from = "TransactGetRaw")]
pub struct TransactGet {
    pub table_name: String,
    pub key: HashMap<String, AttributeValue>,
    pub projection_expression: Option<String>,
    pub expression_attribute_names: Option<HashMap<String, String>>,
}

#[derive(Debug, Default, Serialize)]
pub struct TransactGetItemsResponse {
    #[serde(rename = "Responses")]
    pub responses: Vec<TransactGetResponse>,
    #[serde(rename = "ConsumedCapacity", skip_serializing_if = "Option::is_none")]
    pub consumed_capacity: Option<Vec<crate::types::ConsumedCapacity>>,
}

#[derive(Debug, Default, Serialize)]
pub struct TransactGetResponse {
    #[serde(
        rename = "Item",
        skip_serializing_if = "Option::is_none",
        serialize_with = "crate::set_order::item_in_hash_order"
    )]
    // Number sets in Java hash-set order here, as DynamoDB returns them;
    // pinned by set_order's every_response_item_field test.
    pub item: Option<Item>,
}

/// The Gets as DynamoDB echoes them in a constraint message: each Get's Java
/// `toString`, every field named, its names as written, in the form
/// us-east-1, eu-west-1 and us-west-2 gave on 2026-10-10. Bounded by
/// [`crate::actions::batch_write_item::ECHO_LIMIT`].
fn gets_echo(gets: &[TransactGetRaw]) -> String {
    let mut out = crate::actions::batch_write_item::BoundedEcho::new();
    let _ = write_gets(&mut out, gets);
    out.finish()
}

fn write_gets(out: &mut dyn std::fmt::Write, gets: &[TransactGetRaw]) -> std::fmt::Result {
    use crate::actions::batch_write_item::{
        write_java_item, write_java_text, write_java_written_names,
    };
    out.write_str("[")?;
    for (i, get) in gets.iter().enumerate() {
        if i > 0 {
            out.write_str(", ")?;
        }
        out.write_str("TransactGetItem(get=Get(key=")?;
        write_java_item(out, &get.key)?;
        write!(out, ", tableName={}, projectionExpression=", get.table_name)?;
        write_java_text(out, get.projection_expression.as_deref())?;
        out.write_str(", expressionAttributeNames=")?;
        write_java_written_names(out, get.expression_attribute_names.as_ref())?;
        out.write_str(", workloadProfileName=null))")?;
    }
    out.write_str("]")
}

pub async fn execute<S: StorageBackend>(
    storage: &S,
    mut request: TransactGetItemsRequest,
) -> Result<TransactGetItemsResponse> {
    // A table named by its ARN is worked on by its bare name from here, and
    // named in the answer's ConsumedCapacity the way the request named it.
    let spellings =
        crate::table_arn::Spellings::resolve_each(&mut request.transact_items, |item| {
            Some(&mut item.get.table_name)
        })?;
    let mut response = execute_by_name(storage, request).await?;
    spellings.echo(&mut response.consumed_capacity);
    Ok(response)
}

async fn execute_by_name<S: StorageBackend>(
    storage: &S,
    request: TransactGetItemsRequest,
) -> Result<TransactGetItemsResponse> {
    // Validate: at least 1 action
    if request.transact_items.is_empty() {
        return Err(DynoxideError::ValidationException(
            "1 validation error detected: Value '[]' at 'transactItems' failed to satisfy constraint: Member must have length greater than or equal to 1".to_string(),
        ));
    }

    // Up to 100 Gets. A request with no null name is refused in the short
    // form, with nothing echoed (captured eu-west-2 and us-east-1,
    // 2026-11-12); one with a null name never reaches here (see the request's
    // `Deserialize`).
    if request.transact_items.len() > 100 {
        return Err(DynoxideError::ValidationException(
            "1 validation error detected: Value at 'TransactItems' failed to satisfy constraint: Member must have length less than or equal to 100".to_string(),
        ));
    }

    // ReturnConsumedCapacity outside the enum: refused with the message the
    // single-item operations give, after the TransactItems constraints and before
    // anything is read or written (captured eu-west-2, 2026-10-08).
    if let Some(msg) = crate::validation::return_consumed_capacity_rejection(
        request.return_consumed_capacity.as_deref(),
    ) {
        return Err(DynoxideError::ValidationException(
            crate::validation::envelope_message(&msg),
        ));
    }

    // Every Get's table name, reported together as a top-level error under its
    // position, such as `transactItems.2.member.get.tableName`, never as a
    // cancellation reason. Checked after the capacity mode, as us-east-1 and
    // nine more regions do (captured 2026-10-09); eu-west-2 and eu-north-1
    // report the two together.
    let mut name_errors = Vec::new();
    for (position, transact_item) in request.transact_items.iter().enumerate() {
        name_errors.extend(crate::validation::member_table_name_errors(
            &transact_item.get.table_name,
            &format!("transactItems.{}.member.get.tableName", position + 1),
        ));
    }
    if let Some(msg) = crate::validation::format_validation_errors(&name_errors) {
        return Err(DynoxideError::ValidationException(msg));
    }

    // An empty attribute name in a key or the expression names is a top-level
    // rejection, not a cancellation reason, ahead of the table lookups
    // (captured in ten regions). A `Get` with no `ProjectionExpression` has
    // its names ignored, empty or unused alike, and goes on to the table
    // lookup (captured eu-west-2 and us-east-1, 2026-11-12).
    for transact_item in &request.transact_items {
        let get = &transact_item.get;
        if crate::empty_names::map_has_empty_name(&get.key) {
            return Err(crate::empty_names::bare());
        }
        if get.projection_expression.is_some() {
            crate::empty_names::check_names(get.expression_attribute_names.as_ref())?;
        }
    }

    // A key nested too deep fails the whole request at the top level, before
    // any table is looked up.
    for transact_item in &request.transact_items {
        crate::value_nesting::check_key(&transact_item.get.key)?;
    }

    // So does a key number DynamoDB can't store, and a key set that is empty
    // or repeats a member, in the current layer's words and bare, as GetItem
    // gives them (31 of 33 regions on 2026-11-13, and eu-west-2 on
    // 2026-11-29; us-east-1, eu-west-1 and us-west-2 were on the older layer
    // on 2026-10-09).
    let layer = crate::validation::ValueLayer::Current;
    for transact_item in &request.transact_items {
        let key = &transact_item.get.key;
        let mut names: Vec<&String> = key.keys().collect();
        names.sort();
        for name in names {
            let numbers: &[String] = match &key[name] {
                AttributeValue::N(n) => std::slice::from_ref(n),
                AttributeValue::NS(set) => set,
                _ => &[],
            };
            for number in numbers {
                layer.check_number(number)?;
            }
            if let Some(message) = crate::validation::find_set_error(&key[name], layer) {
                return Err(DynoxideError::ValidationException(message));
            }
        }
    }

    // ProjectionExpressions are checked before any table is looked up: an
    // empty or whitespace-only one on a Get against a missing table is refused
    // as a ValidationException, not reported as the missing table (captured
    // eu-west-2, 2026-10-10). Each Get's names are checked in the same pass,
    // undefined and unused alike, so between two Gets the earlier one's name
    // error still wins (uncaptured; TransactWriteItems checks its names
    // together per action the same way).
    for transact_item in &request.transact_items {
        let get = &transact_item.get;
        let tracker = crate::expressions::TrackedExpressionAttributes::new(
            &get.expression_attribute_names,
            &None,
        );
        if let Some(proj_expr) = &get.projection_expression {
            if proj_expr.is_empty() {
                return Err(DynoxideError::ValidationException(
                    "Invalid ProjectionExpression: The expression can not be empty;".to_string(),
                ));
            }
            let projection = expressions::projection::parse(proj_expr)
                .map_err(DynoxideError::ValidationException)?;
            tracker.track_projection_expr(&projection);
            expressions::projection::validate(&projection, &tracker)
                .map_err(DynoxideError::ValidationException)?;
            tracker.check_unused()?;
        }
    }

    // Per-action validation pass.
    //
    // AWS surfaces per-action validation failures (empty Key, schema mismatch,
    // etc.) through the cancellation channel rather than as a request-level
    // ValidationException, so we collect a CancellationReason for each action
    // up-front. Validation here must run BEFORE any call to
    // helpers::extract_key_strings: that helper returns InternalServerError
    // for a missing partition or sort key, which would leak as HTTP 500
    // instead of a per-action ValidationError. validate_key_only is the
    // ValidationException-returning equivalent.
    let mut reasons: Vec<CancellationReason> = Vec::with_capacity(request.transact_items.len());
    let mut validated_schemas: Vec<Option<helpers::KeySchema>> =
        Vec::with_capacity(request.transact_items.len());
    let mut vector_defs: Vec<Vec<crate::types::VectorIndex>> =
        Vec::with_capacity(request.transact_items.len());
    let mut metas: Vec<crate::storage::TableMetadata> =
        Vec::with_capacity(request.transact_items.len());
    let mut has_failure = false;

    for transact_item in &request.transact_items {
        let get = &transact_item.get;
        match validate_action(storage, get).await {
            Ok((schema, defs, meta)) => {
                reasons.push(CancellationReason {
                    code: "None".to_string(),
                    message: None,
                    item: None,
                });
                validated_schemas.push(Some(schema));
                vector_defs.push(defs);
                metas.push(meta);
            }
            // Group KeyEmptyValueValidation with ValidationException so an
            // empty-value key stays a per-action ValidationError cancellation
            // reason here. Unlike TransactWriteItems, a transact read surfaces
            // per-action key validation through the cancellation channel rather
            // than as a top-level error (captured AWS behaviour).
            Err(DynoxideError::ValidationException(msg))
            | Err(DynoxideError::KeyEmptyValueValidation(msg)) => {
                has_failure = true;
                reasons.push(CancellationReason {
                    code: "ValidationError".to_string(),
                    message: Some(msg),
                    item: None,
                });
                validated_schemas.push(None);
            }
            Err(DynoxideError::ResourceNotFoundException(msg)) => {
                // Resource-not-found at the request level is the existing AWS
                // behaviour (mirrors transact-get's pre-fix path); preserve it.
                return Err(DynoxideError::ResourceNotFoundException(msg));
            }
            Err(other) => return Err(other),
        }
    }

    if has_failure {
        let codes: Vec<&str> = reasons.iter().map(|r| r.code.as_str()).collect();
        let message = format!(
            "Transaction cancelled, please refer cancellation reasons for specific reasons [{}]",
            codes.join(", ")
        );
        return Err(DynoxideError::TransactionCanceledException(
            message, reasons,
        ));
    }

    // Validate: no duplicate item targets.
    // Safe to call extract_key_strings here because validate_key_only has
    // already passed for every action.
    let mut seen_targets = HashSet::new();
    for (transact_item, schema) in request.transact_items.iter().zip(validated_schemas.iter()) {
        let get = &transact_item.get;
        let key_schema = schema.as_ref().expect("validated above");
        // TODO: validation must precede this call -- if reaching this line, caller has already validated keys.
        let (pk, sk) = helpers::extract_key_strings(&get.key, key_schema)?;
        let target = format!("{}#{}#{}", get.table_name, pk, sk);
        if !seen_targets.insert(target) {
            return Err(DynoxideError::ValidationException(
                "Transaction request cannot include multiple operations on one item".to_string(),
            ));
        }
    }

    let mut responses = Vec::with_capacity(request.transact_items.len());
    let mut read_sizes = Vec::with_capacity(request.transact_items.len());

    for (((transact_item, schema), defs), meta) in request
        .transact_items
        .iter()
        .zip(validated_schemas.iter())
        .zip(vector_defs.iter())
        .zip(metas.iter())
    {
        let get = &transact_item.get;
        let key_schema = schema.as_ref().expect("validated above");

        // TODO: validation must precede this call -- if reaching this line, caller has already validated keys.
        let (pk, sk) = helpers::extract_key_strings(&get.key, key_schema)?;

        let item_json = storage.get_item(meta.data_table(), &pk, &sk).await?;

        let item: Option<Item> = item_json.and_then(|j| serde_json::from_str(&j).ok());

        // Charged on the whole item's billed size, whatever the projection
        // returns (captured eu-west-2 and us-east-1, 2026-10-23).
        read_sizes.push(
            item.as_ref()
                .map(|item| crate::types::billed_item_size(item, defs))
                .unwrap_or(0),
        );

        // Apply projection if present
        let tracker = crate::expressions::TrackedExpressionAttributes::new(
            &get.expression_attribute_names,
            &None, // TransactGet has no ExpressionAttributeValues
        );

        let item = if let Some(proj_expr) = &get.projection_expression {
            // Already checked before the tables were looked up.
            let projection = expressions::projection::parse(proj_expr)
                .map_err(DynoxideError::ValidationException)?;
            tracker.track_projection_expr(&projection);
            // Reject undefined names and overlapping paths before the read.
            expressions::projection::validate(&projection, &tracker)
                .map_err(DynoxideError::ValidationException)?;

            // Only what the projection names comes back, and the key is not
            // added to it: `a.b, x` returns those two and no key attribute
            // (run on DynamoDB in eu-west-2, 2026-11-29). A projection that
            // names nothing the item holds leaves `Item` out altogether.
            item.map(|item| expressions::projection::apply(&item, &projection, &tracker, &[]))
                .transpose()
                .map_err(DynoxideError::ValidationException)?
                .filter(|projected| !projected.is_empty())
        } else {
            item
        };

        responses.push(TransactGetResponse { item });
    }

    // The items returned may come to 4 MB between them and no more; see
    // `MAX_RESPONSE_BYTES` for what of that is captured. Measured on what is
    // returned, as the message says; whether a projection that brings a
    // large read under the limit is let through is not captured.
    let returned_bytes: usize = responses
        .iter()
        .filter_map(|response| response.item.as_ref())
        .map(crate::types::item_size)
        .sum();
    if returned_bytes > MAX_RESPONSE_BYTES {
        return Err(DynoxideError::ValidationException(
            "Payload in response is too large.".to_string(),
        ));
    }

    // Build consumed capacity per table
    let consumed_capacity = if matches!(
        request.return_consumed_capacity.as_deref(),
        Some("TOTAL") | Some("INDEXES")
    ) {
        // AWS charges 2 RCU per requested item for a transactional read,
        // including items that turned out to be missing (a missing item has
        // size 0, which still rounds up to 1 RCU before the 2x factor). Round
        // each item up to whole read units first, then double, then sum per
        // table, so a boundary-straddling item is not undercharged.
        let mut table_units: std::collections::HashMap<String, f64> =
            std::collections::HashMap::new();
        for (&size, req_item) in read_sizes.iter().zip(request.transact_items.iter()) {
            *table_units
                .entry(req_item.get.table_name.clone())
                .or_default() += crate::types::TRANSACTIONAL_CAPACITY_FACTOR
                * crate::types::read_capacity_units_with_consistency(size, true);
        }
        let caps: Vec<_> = table_units
            .iter()
            .filter_map(|(table, &units)| {
                crate::types::transactional_read_capacity(
                    table,
                    units,
                    &request.return_consumed_capacity,
                )
            })
            .collect();
        Some(caps)
    } else {
        None
    };

    Ok(TransactGetItemsResponse {
        responses,
        consumed_capacity,
    })
}

/// Run the validation that AWS treats as per-action (and therefore reportable
/// through the cancellation channel as ValidationError) for a single
/// TransactGet action: table-name shape, table existence, parsed key schema,
/// and key shape against that schema. Returns the resolved KeySchema so the
/// caller can avoid re-parsing it before extract_key_strings, the table's
/// vector indexes, which the read is billed by, and the table's metadata.
async fn validate_action<S: StorageBackend>(
    storage: &S,
    get: &TransactGet,
) -> Result<(
    helpers::KeySchema,
    Vec<crate::types::VectorIndex>,
    crate::storage::TableMetadata,
)> {
    crate::validation::validate_table_name(&get.table_name)?;
    let meta = helpers::require_table_for_item_op(storage, &get.table_name).await?;
    let key_schema = helpers::parse_key_schema(&meta)?;
    helpers::validate_key_only(&get.key, &key_schema)?;
    let vector_defs = crate::actions::vector_index::parse_vector_defs(&meta)?;
    Ok((key_schema, vector_defs, meta))
}
