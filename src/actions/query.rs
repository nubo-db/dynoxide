use crate::actions::helpers;
use crate::errors::{DynoxideError, Result};
use crate::expressions;
use crate::storage_backend::{IndexKind, StorageBackend};
use crate::types::{AttributeValue, Item};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// 1MB response size limit for Query/Scan.
const MAX_RESPONSE_SIZE: usize = 1_048_576;

/// Internal deserialization struct for detecting missing fields.
#[derive(Debug, Default, Deserialize)]
struct QueryRequestRaw {
    #[serde(rename = "TableName", default)]
    table_name: Option<String>,
    #[serde(rename = "KeyConditionExpression", default)]
    key_condition_expression: Option<String>,
    #[serde(rename = "FilterExpression", default)]
    filter_expression: Option<String>,
    #[serde(rename = "ProjectionExpression", default)]
    projection_expression: Option<String>,
    #[serde(
        rename = "ExpressionAttributeNames",
        default,
        deserialize_with = "crate::empty_names::deserialize_names"
    )]
    expression_attribute_names: Option<HashMap<String, String>>,
    #[serde(rename = "ExpressionAttributeValues", default)]
    expression_attribute_values: Option<crate::types::HeldValues>,
    #[serde(
        rename = "ScanIndexForward",
        default,
        deserialize_with = "crate::types::deserialize_lenient_flag"
    )]
    scan_index_forward: Option<bool>,
    #[serde(
        rename = "Limit",
        default,
        deserialize_with = "helpers::deserialize_int32"
    )]
    limit: Option<helpers::Int32>,
    #[serde(rename = "ExclusiveStartKey", default)]
    exclusive_start_key: Option<serde_json::Value>,
    #[serde(rename = "Select", default)]
    select: Option<String>,
    #[serde(
        rename = "ConsistentRead",
        default,
        deserialize_with = "crate::types::deserialize_lenient_flag"
    )]
    consistent_read: Option<bool>,
    #[serde(rename = "IndexName", default)]
    index_name: Option<String>,
    #[serde(rename = "ReturnConsumedCapacity", default)]
    return_consumed_capacity: Option<String>,
    #[serde(rename = "KeyConditions", default)]
    key_conditions: Option<serde_json::Value>,
    #[serde(rename = "AttributesToGet", default)]
    attributes_to_get: Option<Vec<String>>,
    #[serde(rename = "QueryFilter", default)]
    query_filter: Option<serde_json::Value>,
    #[serde(rename = "ConditionalOperator", default)]
    conditional_operator: Option<String>,
}

#[derive(Debug, Default)]
pub struct QueryRequest {
    pub table_name: String,
    pub key_condition_expression: Option<String>,
    pub filter_expression: Option<String>,
    pub projection_expression: Option<String>,
    pub expression_attribute_names: Option<HashMap<String, String>>,
    pub expression_attribute_values: Option<HashMap<String, AttributeValue>>,
    pub scan_index_forward: bool,
    pub limit: Option<usize>,
    pub exclusive_start_key: Option<HashMap<String, AttributeValue>>,
    pub select: Option<String>,
    pub consistent_read: Option<bool>,
    pub index_name: Option<String>,
    pub return_consumed_capacity: Option<String>,
    pub key_conditions: Option<serde_json::Value>,
    pub attributes_to_get: Option<Vec<String>>,
    pub query_filter: Option<serde_json::Value>,
    pub conditional_operator: Option<String>,
    /// Raw JSON for ExclusiveStartKey when deserialized from HTTP request.
    /// Parsed lazily in `execute()` after other validations run.
    /// When constructed directly (e.g. from MCP), this is `None` and
    /// `exclusive_start_key` is used instead.
    pub exclusive_start_key_raw: Option<serde_json::Value>,
}

/// The rejection for a `Select` outside the enum, or `None` when it is one
/// DynamoDB accepts. The one copy of the set and the wording.
pub(crate) fn select_rejection(select: &str) -> Option<String> {
    if [
        "ALL_ATTRIBUTES",
        "ALL_PROJECTED_ATTRIBUTES",
        "COUNT",
        "SPECIFIC_ATTRIBUTES",
    ]
    .contains(&select)
    {
        return None;
    }
    Some(format!(
        "Value '{select}' at 'select' failed to satisfy constraint: Member must satisfy \
         enum value set: [SPECIFIC_ATTRIBUTES, COUNT, ALL_ATTRIBUTES, ALL_PROJECTED_ATTRIBUTES]"
    ))
}

/// An `AttributesToGet` list with nothing in it. Dynoxide accepted it and
/// returned each item with no attributes. Captured on a Query of a global
/// secondary index through `KeyConditions` on DynamoDB in eu-west-2,
/// 2026-11-29, in a request with nothing else wrong; a Query of the table is
/// answered the same by inference.
///
/// Where it sits among a request's other faults was not captured, so every
/// fault a Query refused before this check existed is still the one it
/// reports: the list is checked once the request has passed all of them,
/// just ahead of the read.
const EMPTY_ATTRIBUTES_TO_GET: &str = "Value at 'AttributesToGet' failed to satisfy constraint: \
     Member must have length greater than or equal to 1";

impl<'de> serde::Deserialize<'de> for QueryRequest {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let raw = QueryRequestRaw::deserialize(deserializer)?;
        use crate::validation::format_validation_errors;
        let expression_attribute_values = helpers::read_values_after_start_key(
            raw.expression_attribute_values,
            crate::types::read_query_values,
            raw.exclusive_start_key.as_ref(),
            |key| {
                helpers::parse_exclusive_start_key(key, crate::validation::ValueLayer::Current)
                    .map_err(start_key_value_error)
            },
        )
        .map_err(serde::de::Error::custom)?;

        // A legacy condition value that can't be read (a boolean that doesn't
        // read as one, or a member of the wrong JSON type) makes the whole
        // request malformed, ahead of everything else.
        if let Some(message) = crate::types::malformed_condition_value(raw.key_conditions.as_ref())
            .or_else(|| crate::types::malformed_condition_value(raw.query_filter.as_ref()))
        {
            return Err(serde::de::Error::custom(message));
        }

        // A Limit below 1 and an empty name are the newer validation layer's
        // own checks, reported together, Limit first, ahead of everything
        // else. A name error and ReturnConsumedCapacity follow, together;
        // Select waits until after the expression-mixing check in `execute`
        // (captured 2026-10-09, six of seven regions). Scan words them the same
        // way where the newer layer runs it (see `ScanMembers`).
        //
        // With no TableName at all, the request goes to the older layer, which
        // reports every member error together: Select, ReturnConsumedCapacity,
        // the missing name, a ConditionalOperator outside its enum whatever
        // the number of filter conditions, then a Limit below 1 with its value
        // echoed and the member spelled 'limit', as Scan does (captured
        // eu-west-2 and us-east-1, 2026-10-09, 2026-10-20 and 2026-11-11).
        //
        // A Limit that saturated or lost a fraction as it was read (see
        // `helpers::Int32`) is checked by the older layer the same way: the
        // value as read, and an empty name in the older wording (captured
        // eu-west-2, eu-central-1 and us-east-1, 2026-10-20).
        let limit = raw.limit.map(|n| n.value);
        //
        // A null in the ExclusiveStartKey hands the request to the older layer
        // too: beside a Limit of 0 it answers `Value '0' at 'limit'` (captured
        // eu-west-2 and us-east-1, 2026-11-11).
        let coerced = raw.limit.is_some_and(|n| n.coerced)
            || helpers::start_key_holds_null(raw.exclusive_start_key.as_ref());
        let limit_too_small = limit.filter(|l| *l < 1);
        if raw.table_name.is_none() || coerced {
            let mut errors = Vec::new();
            errors.extend(raw.select.as_deref().and_then(select_rejection));
            errors.extend(crate::validation::return_consumed_capacity_rejection(
                raw.return_consumed_capacity.as_deref(),
            ));
            if matches!(raw.table_name.as_deref(), None | Some("")) {
                errors.extend(crate::validation::table_name_constraint_errors(
                    raw.table_name.as_deref(),
                    crate::validation::TableNameContext::ReadWrite,
                ));
            }
            errors.extend(crate::validation::conditional_operator_rejection(
                raw.conditional_operator.as_deref(),
            ));
            // The missing operators' place is inferred from Scan's.
            errors.extend(helpers::missing_comparison_operators(
                raw.key_conditions.as_ref(),
                "keyConditions",
            ));
            errors.extend(helpers::missing_comparison_operators(
                raw.query_filter.as_ref(),
                "queryFilter",
            ));
            if let Some(limit) = limit_too_small {
                errors.push(format!(
                    "Value '{limit}' at 'limit' failed to satisfy constraint: \
                     Member must have value greater than or equal to 1"
                ));
            }
            if let Some(msg) = format_validation_errors(&errors) {
                return Err(serde::de::Error::custom(format!("VALIDATION:{}", msg)));
            }
        }
        let mut first_pass = Vec::new();
        if limit_too_small.is_some() {
            first_pass.push(
                "Value at 'Limit' failed to satisfy constraint: \
                 Member must have value greater than or equal to 1"
                    .to_string(),
            );
        }
        if raw.table_name.as_deref() == Some("") {
            first_pass.push(crate::validation::EMPTY_TABLE_NAME_REJECTION.to_string());
        }
        if let Some(msg) = format_validation_errors(&first_pass) {
            return Err(serde::de::Error::custom(format!("VALIDATION:{}", msg)));
        }

        let mut errors = crate::validation::item_table_name_errors(raw.table_name.as_deref());
        // The first fault in IndexName joins the table name's, ahead of the
        // table lookup.
        errors.extend(
            raw.index_name
                .as_deref()
                .and_then(crate::validation::first_index_name_error),
        );
        let table_name = raw.table_name.unwrap_or_default();

        // ReturnConsumedCapacity enum
        if let Some(msg) = crate::validation::return_consumed_capacity_rejection(
            raw.return_consumed_capacity.as_deref(),
        ) {
            errors.push(msg);
        }

        // A KeyConditions or QueryFilter condition with no ComparisonOperator,
        // as a ScanFilter's is refused (inferred, as is the order).
        errors.extend(helpers::missing_comparison_operators(
            raw.key_conditions.as_ref(),
            "keyConditions",
        ));
        errors.extend(helpers::missing_comparison_operators(
            raw.query_filter.as_ref(),
            "queryFilter",
        ));

        if let Some(msg) = format_validation_errors(&errors) {
            return Err(serde::de::Error::custom(format!("VALIDATION:{}", msg)));
        }

        Ok(QueryRequest {
            table_name,
            key_condition_expression: raw.key_condition_expression,
            filter_expression: raw.filter_expression,
            projection_expression: raw.projection_expression,
            expression_attribute_names: raw.expression_attribute_names,
            expression_attribute_values,
            // Left out or null, a Query reads forward (captured eu-west-2 and
            // us-east-1, 2026-10-10).
            scan_index_forward: raw.scan_index_forward.unwrap_or(true),
            limit: limit.map(|l| l as usize),
            exclusive_start_key: None,
            select: raw.select,
            consistent_read: raw.consistent_read,
            index_name: raw.index_name,
            return_consumed_capacity: raw.return_consumed_capacity,
            key_conditions: raw.key_conditions,
            attributes_to_get: raw.attributes_to_get,
            query_filter: raw.query_filter,
            conditional_operator: raw.conditional_operator,
            exclusive_start_key_raw: raw.exclusive_start_key,
        })
    }
}

#[derive(Debug, Default, Serialize)]
pub struct QueryResponse {
    #[serde(rename = "Items", skip_serializing_if = "Option::is_none")]
    // Number sets in numeric order here, as DynamoDB returns them;
    // pinned by set_order's every_response_item_field test.
    pub items: Option<Vec<Item>>,
    #[serde(rename = "Count")]
    pub count: usize,
    #[serde(rename = "ScannedCount")]
    pub scanned_count: usize,
    #[serde(rename = "LastEvaluatedKey", skip_serializing_if = "Option::is_none")]
    pub last_evaluated_key: Option<HashMap<String, AttributeValue>>,
    #[serde(rename = "ConsumedCapacity", skip_serializing_if = "Option::is_none")]
    pub consumed_capacity: Option<crate::types::ConsumedCapacity>,
}

pub async fn execute<S: StorageBackend>(
    storage: &S,
    mut request: QueryRequest,
) -> Result<QueryResponse> {
    // A table named by its ARN is worked on by its bare name from here, and
    // named in the answer's ConsumedCapacity the way the request named it.
    let spelling =
        crate::table_arn::resolve(&mut request.table_name, crate::table_arn::Plane::Data)?;
    let mut response = execute_by_name(storage, request).await?;
    spelling.echo(&mut response.consumed_capacity);
    Ok(response)
}

async fn execute_by_name<S: StorageBackend>(
    storage: &S,
    mut request: QueryRequest,
) -> Result<QueryResponse> {
    // A Limit of 0 and an empty table name come first and together, Limit
    // first, then any other table-name error, as the wire path reports them
    // when it reads the body; a request built in code gets the same answer.
    let mut first_pass = Vec::new();
    if request.limit == Some(0) {
        first_pass.push(
            "Value at 'Limit' failed to satisfy constraint: \
             Member must have value greater than or equal to 1"
                .to_string(),
        );
    }
    if request.table_name.is_empty() {
        first_pass.push(crate::validation::EMPTY_TABLE_NAME_REJECTION.to_string());
    }
    if let Some(msg) = crate::validation::format_validation_errors(&first_pass) {
        return Err(DynoxideError::ValidationException(msg));
    }
    let mut name_errors = crate::validation::item_table_name_errors(Some(&request.table_name));
    name_errors.extend(
        request
            .index_name
            .as_deref()
            .and_then(crate::validation::first_index_name_error),
    );
    // An unrecognised ReturnConsumedCapacity joins them, as the wire path
    // lists it when it reads the body.
    name_errors.extend(crate::validation::return_consumed_capacity_rejection(
        request.return_consumed_capacity.as_deref(),
    ));
    if let Some(msg) = crate::validation::format_validation_errors(&name_errors) {
        return Err(DynoxideError::ValidationException(msg));
    }

    // A Limit past what a 32-bit integer holds is read as the largest one.
    request.limit = request.limit.map(|l| l.min(i32::MAX as usize));

    // An empty attribute name is refused bare, ahead of the table lookup and the
    // expressions, wherever the request carries one: AttributesToGet, a
    // QueryFilter value, the ExclusiveStartKey, the expression names and values
    // (captured in ten regions). An empty name in QueryFilter itself is accepted.
    if crate::empty_names::names_include_empty(request.attributes_to_get.as_ref())
        || crate::empty_names::filter_values_have_empty_name(request.query_filter.as_ref())
        || request
            .exclusive_start_key
            .as_ref()
            .is_some_and(crate::empty_names::map_has_empty_name)
        || request
            .exclusive_start_key_raw
            .as_ref()
            .is_some_and(crate::empty_names::json_map_has_empty_name)
    {
        return Err(crate::empty_names::bare());
    }
    crate::empty_names::check_names_early(request.expression_attribute_names.as_ref())?;
    if crate::empty_names::value_placeholder(request.expression_attribute_values.as_ref(), None)
        .is_some()
    {
        return Err(crate::empty_names::bare());
    }

    // ---- Expression vs non-expression mixing validation ----
    // DynamoDB checks this before anything else (except table name format and ESK values).
    {
        let mut non_expr = Vec::new();
        let mut expr = Vec::new();
        if request.attributes_to_get.is_some() {
            non_expr.push("AttributesToGet");
        }
        if request.query_filter.is_some()
            && request.query_filter.as_ref().is_some_and(|v| !v.is_null())
        {
            non_expr.push("QueryFilter");
        }
        if request.conditional_operator.is_some() {
            non_expr.push("ConditionalOperator");
        }
        // KeyConditions conflicts only with KeyConditionExpression: beside a
        // FilterExpression or a ProjectionExpression alone DynamoDB runs the
        // query, and the mixing message leaves it out (captured eu-west-2 and
        // us-east-1, 2026-11-11).
        if request.key_condition_expression.is_some()
            && request
                .key_conditions
                .as_ref()
                .is_some_and(|v| !v.is_null())
        {
            non_expr.push("KeyConditions");
        }
        if request.projection_expression.is_some() {
            expr.push("ProjectionExpression");
        }
        if request.filter_expression.is_some() {
            expr.push("FilterExpression");
        }
        if request.key_condition_expression.is_some() {
            expr.push("KeyConditionExpression");
        }
        let no_raw_eav: Option<serde_json::Value> = None;
        let ctx = helpers::ExpressionParamContext {
            non_expression_params: non_expr,
            expression_params: expr,
            value_expression_params: &["FilterExpression", "KeyConditionExpression"],
            expression_attribute_names: &request.expression_attribute_names,
            expression_attribute_values: &request.expression_attribute_values,
            expression_attribute_values_raw: &no_raw_eav,
            layer: crate::validation::ValueLayer::Current,
            oversized_expression: helpers::any_oversized([
                request.key_condition_expression.as_deref(),
                request.filter_expression.as_deref(),
                request.projection_expression.as_deref(),
            ]),
        };
        helpers::validate_expression_params(&ctx)?;
    }

    // ---- ConditionalOperator only joins legacy QueryFilter conditions, so it
    // is refused without two of them, whatever its value. Query reports it
    // without the envelope (captured 2026-10-09, all seven regions). ----
    if let Some(msg) = crate::validation::conditional_operator_misuse(
        request.conditional_operator.as_deref(),
        crate::validation::legacy_condition_count(request.query_filter.as_ref()),
    ) {
        return Err(DynoxideError::ValidationException(msg));
    }

    // ---- Select, after the mixing check (captured 2026-10-09) ----
    if let Some(msg) = request.select.as_deref().and_then(select_rejection) {
        return Err(DynoxideError::ValidationException(
            crate::validation::envelope_message(&msg),
        ));
    }

    // ---- Validate filter attribute values (before argument counts, matching DynamoDB) ----
    // A QueryFilter or KeyConditions value nested too deep is refused first.
    crate::value_nesting::check_query_conditions(request.query_filter.as_ref())?;
    crate::value_nesting::check_query_conditions(request.key_conditions.as_ref())?;
    helpers::validate_filter_conditions_raw(
        request.query_filter.as_ref(),
        "QueryFilter",
        crate::validation::ValueLayer::Current,
    )?;
    helpers::validate_filter_conditions_raw(
        request.key_conditions.as_ref(),
        "KeyConditions",
        crate::validation::ValueLayer::Current,
    )?;

    // ---- Validate filter argument counts and type compatibility ----
    helpers::validate_filter_condition_args(request.query_filter.as_ref(), "queryFilter")?;
    helpers::validate_filter_condition_args(request.key_conditions.as_ref(), "keyConditions")?;

    // ---- Validate duplicate AttributesToGet ----
    if let Some(ref attrs) = request.attributes_to_get {
        helpers::validate_attributes_to_get_no_duplicates(attrs)?;
    }

    // ---- Parse ExclusiveStartKey from JSON value ----
    let exclusive_start_key = if let Some(ref esk_val) = request.exclusive_start_key_raw {
        Some(
            helpers::parse_exclusive_start_key(esk_val, crate::validation::ValueLayer::Current)
                .map_err(start_key_value_error)?,
        )
    } else {
        request.exclusive_start_key.clone()
    };
    crate::value_nesting::check_query_start_key(exclusive_start_key.as_ref())?;

    // ---- Validate expression syntax BEFORE table existence ----
    // DynamoDB validates KeyConditionExpression, FilterExpression, and
    // ProjectionExpression syntax before checking if the table exists.
    if let Some(ref kce) = request.key_condition_expression
        && kce.is_empty()
    {
        return Err(DynoxideError::ValidationException(
            "Invalid KeyConditionExpression: The expression can not be empty;".to_string(),
        ));
    }
    if let Some(ref fe) = request.filter_expression {
        if fe.is_empty() {
            if request.query_filter.is_none() || request.filter_expression.as_deref() == Some("") {
                return Err(DynoxideError::ValidationException(
                    "Invalid FilterExpression: The expression can not be empty;".to_string(),
                ));
            }
        } else {
            let parsed_fe = expressions::condition::parse(fe).map_err(|e| {
                DynoxideError::ValidationException(format!("Invalid FilterExpression: {e}"))
            })?;
            // Validate that all #name references are defined in ExpressionAttributeNames
            // (before table existence check, matching DynamoDB's validation ordering)
            if let Err(e) = expressions::condition::validate_name_refs(
                &parsed_fe,
                &request.expression_attribute_names,
            ) {
                return Err(DynoxideError::ValidationException(format!(
                    "Invalid FilterExpression: {e}"
                )));
            }
            expressions::condition::validate_operand_semantics(
                &parsed_fe,
                &request.expression_attribute_names,
                &request.expression_attribute_values,
            )
            .map_err(|e| {
                DynoxideError::ValidationException(format!("Invalid FilterExpression: {e}"))
            })?;
        }
    }
    if let Some(ref pe) = request.projection_expression
        && pe.is_empty()
    {
        return Err(DynoxideError::ValidationException(
            "Invalid ProjectionExpression: The expression can not be empty;".to_string(),
        ));
    }

    // Select against the projection members and the index, in the envelope.
    if let Some(msg) = helpers::select_projection_rejection(
        request.select.as_deref(),
        request.attributes_to_get.is_some(),
        request.projection_expression.is_some(),
        request.index_name.is_some(),
    ) {
        return Err(DynoxideError::ValidationException(msg));
    }

    // For KeyConditionExpression, validate syntax early too
    if let Some(ref kce) = request.key_condition_expression
        && !kce.is_empty()
    {
        // Create a temporary tracker for early syntax validation
        let temp_tracker = crate::expressions::TrackedExpressionAttributes::new(
            &request.expression_attribute_names,
            &request.expression_attribute_values,
        );
        if let Err(e) = expressions::key_condition::parse(kce, &temp_tracker) {
            return Err(DynoxideError::ValidationException(key_condition_error(
                kce, e,
            )));
        }
    }

    // Every expression is checked through, its attributes with it, before the
    // table is looked up (captured eu-west-2 and us-east-1, 2026-11-11). Only
    // what needs the table's key schema waits for it.
    let projection_expr = helpers::validate_read_expressions(
        &request.expression_attribute_names,
        &request.expression_attribute_values,
        helpers::ReadExpressions {
            filter: request.filter_expression.as_deref(),
            key_condition: request.key_condition_expression.as_deref(),
            projection: request.projection_expression.as_deref(),
            ..Default::default()
        },
    )?;

    // A request with neither a KeyConditionExpression nor KeyConditions is
    // refused for that ahead of another account's table ARN (captured
    // eu-west-2 and us-west-2, 2026-11-30). Where it falls against a table of
    // the caller's own that doesn't exist wasn't captured, so that still
    // answers ResourceNotFoundException from the lookup, and the check below
    // refuses it for a table that does. A KeyConditions map is read against
    // the table's keys below, and one that comes to nothing is refused there.
    if request.key_condition_expression.is_none()
        && request
            .key_conditions
            .as_ref()
            .is_none_or(serde_json::Value::is_null)
        && crate::table_arn::refuse_another_account(&request.table_name).is_err()
    {
        return Err(missing_key_condition());
    }

    let meta = helpers::require_table_for_item_op(storage, &request.table_name).await?;
    let table_key_schema = helpers::parse_key_schema(&meta)?;

    // Determine effective partition key name early so we can pass it to
    // the legacy KeyConditions converter (ensures correct ordering when
    // both hash and range keys use EQ).
    let effective_pk_for_kc = if let Some(ref index_name) = request.index_name {
        if let Some((pk, _)) = request
            .index_name
            .as_ref()
            .and_then(|idx| super::lsi::parse_lsi_key_schema(&meta, idx).ok())
        {
            pk
        } else if let Ok((pk, _)) = super::gsi::parse_gsi_key_schema(&meta, index_name) {
            pk
        } else {
            table_key_schema.partition_key.clone()
        }
    } else {
        table_key_schema.partition_key.clone()
    };

    // Convert legacy KeyConditions to KeyConditionExpression if no expression is set
    let key_conditions: Option<HashMap<String, helpers::KeyCondition>> = match request
        .key_conditions
        .as_ref()
    {
        Some(kc_val) if request.key_condition_expression.is_none() && !kc_val.is_null() => Some(
            helpers::read_legacy_conditions(kc_val, crate::validation::ValueLayer::Current)?,
        ),
        _ => None,
    };
    if let Some(kc) = key_conditions
        && !kc.is_empty()
    {
        check_legacy_key_condition_types(&kc, &meta)?;
        let converted = helpers::convert_key_conditions(
            &kc,
            Some(&effective_pk_for_kc),
            helpers::CallerPlaceholders {
                names: request.expression_attribute_names.as_ref(),
                values: request.expression_attribute_values.as_ref(),
            },
        )?;
        request.key_condition_expression = Some(converted.expression);
        let expr_values = request
            .expression_attribute_values
            .get_or_insert_with(HashMap::new);
        expr_values.extend(converted.attribute_values);
        let expr_names = request
            .expression_attribute_names
            .get_or_insert_with(HashMap::new);
        expr_names.extend(converted.attribute_names);
    }

    // A filter present from here on with none in the request was written
    // from `QueryFilter`, and is read without an expression's limits.
    let generated_filter = request.filter_expression.is_none();
    // Convert legacy QueryFilter to FilterExpression if no expression is set
    let query_filter: Option<HashMap<String, helpers::FilterCondition>> =
        match request.query_filter.as_ref() {
            Some(qf_val) if request.filter_expression.is_none() && !qf_val.is_null() => Some(
                helpers::read_legacy_conditions(qf_val, crate::validation::ValueLayer::Current)?,
            ),
            _ => None,
        };
    if let Some(qf) = query_filter
        && !qf.is_empty()
    {
        let converted = helpers::convert_filter_conditions(
            &qf,
            request.conditional_operator.as_deref(),
            helpers::CallerPlaceholders {
                names: request.expression_attribute_names.as_ref(),
                values: request.expression_attribute_values.as_ref(),
            },
        )?;
        if !converted.expression.is_empty() {
            request.filter_expression = Some(converted.expression);
            let expr_values = request
                .expression_attribute_values
                .get_or_insert_with(HashMap::new);
            expr_values.extend(converted.attribute_values);
            let expr_names = request
                .expression_attribute_names
                .get_or_insert_with(HashMap::new);
            expr_names.extend(converted.attribute_names);
        }
    }

    // Convert legacy AttributesToGet to projection
    let legacy_projection = if request.projection_expression.is_none() {
        request
            .attributes_to_get
            .as_ref()
            .map(|attrs| helpers::attributes_to_get_to_projection(attrs))
    } else {
        None
    };

    // Ensure KeyConditionExpression is present (required)
    let key_condition_expression = request
        .key_condition_expression
        .as_deref()
        .ok_or_else(missing_key_condition)?;
    let key_condition_expression = key_condition_expression.to_string();

    // Determine effective key schema (GSI, LSI, or base table)
    let lsi_keys = request
        .index_name
        .as_ref()
        .and_then(|idx| super::lsi::parse_lsi_key_schema(&meta, idx).ok());
    let is_lsi = lsi_keys.is_some();

    // ConsistentRead is not supported on GSIs (LSIs are fine)
    if request.consistent_read.unwrap_or(false) && request.index_name.is_some() && !is_lsi {
        return Err(DynoxideError::ValidationException(
            "Consistent reads are not supported on global secondary indexes".to_string(),
        ));
    }

    // Parse the full index definition, for what the index projects
    let index_def = if let Some(ref index_name) = request.index_name {
        if is_lsi {
            super::lsi::parse_lsi_defs(&meta)?
                .into_iter()
                .find(|l| l.index_name == *index_name)
        } else {
            super::gsi::parse_gsi_defs(&meta)?
                .into_iter()
                .find(|g| g.index_name == *index_name)
        }
    } else {
        None
    };

    let (effective_pk, effective_sk) = if let Some(ref index_name) = request.index_name {
        if let Some(keys) = lsi_keys.clone() {
            keys
        } else {
            // A vector index is listed by DescribeTable but no Query can read
            // it, and DynamoDB refuses it by type rather than reporting the
            // index missing (captured eu-west-2, 2026-08-19). Checked before
            // the GSI lookup, which would otherwise answer "does not have the
            // specified index" for an index the table does have.
            reject_vector_index(&meta, index_name)?;
            super::gsi::parse_gsi_key_schema(&meta, index_name)?
        }
    } else {
        (
            table_key_schema.partition_key.clone(),
            table_key_schema.sort_key.clone(),
        )
    };

    // Every partition key and sort key attribute, in key-schema order. Only a
    // GSI can have more than one of each.
    let (key_hash, key_range): (Vec<String>, Vec<String>) = match request.index_name {
        Some(ref index_name) if !is_lsi => super::gsi::parse_gsi_key_attrs(&meta, index_name)?,
        _ => (
            vec![effective_pk.clone()],
            effective_sk.iter().cloned().collect(),
        ),
    };

    // ---- Validate ExclusiveStartKey structure against key schema ----
    if let Some(ref esk) = exclusive_start_key {
        // Stage 1+2: count check + index key type check
        helpers::validate_esk_count_and_index_keys(
            esk,
            &meta,
            request.index_name.as_deref(),
            "The provided starting key is invalid",
            false,
        )
        .map_err(bare_start_key_mismatch)?;
        // Stage 3: table key type check
        helpers::validate_esk_table_keys(esk, &meta).map_err(bare_start_key_mismatch)?;
        // Stage 4: an empty string or binary key value has its own message. The
        // table's keys are checked as well as the index's, so a GSI or LSI start
        // key is still refused when its table key is empty.
        let table_keys = std::iter::once(table_key_schema.partition_key.as_str())
            .chain(table_key_schema.sort_key.as_deref());
        check_start_key_not_empty(
            esk,
            table_keys.chain(key_hash.iter().chain(&key_range).map(String::as_str)),
        )?;
    }

    // Create tracker for unused expression attribute names/values
    let tracker = crate::expressions::TrackedExpressionAttributes::new(
        &request.expression_attribute_names,
        &request.expression_attribute_values,
    );

    // Parse KeyConditionExpression and bind it to the key being read
    let key_cond =
        expressions::key_condition::parse(&key_condition_expression, &tracker).map_err(|e| {
            DynoxideError::ValidationException(key_condition_error(&key_condition_expression, e))
        })?;
    let bound = expressions::key_condition::bind(
        &key_cond,
        expressions::key_condition::KeyAttributes {
            hash: &key_hash,
            range: &key_range,
        },
        &tracker,
    )
    .map_err(|e| {
        partition_key_type_mismatch(
            &key_cond,
            &key_hash,
            &request.expression_attribute_values,
            &meta,
        )
        .filter(|_| e == "Query key condition not supported")
        .unwrap_or(DynoxideError::ValidationException(e))
    })?;
    check_key_condition_types(&bound, &meta)?;
    if request.index_name.is_none() {
        check_key_condition_values_not_empty(&bound)?;
    }

    // Get pk string
    let pk_str = bound.partition_key_string().ok_or_else(|| {
        DynoxideError::ValidationException(
            "Cannot convert partition key value to string".to_string(),
        )
    })?;

    // Build sk SQL conditions
    let (sk_condition_sql, sk_param_values) = bound.sort_key_sql(key_range.len());

    // A starting key from another partition, or outside the sort key condition,
    // is refused, on a table and on an index. On a table with no sort key any
    // starting key is refused.
    let table_without_sort_key = request.index_name.is_none() && effective_sk.is_none();
    if let Some(ref esk) = exclusive_start_key {
        check_start_key_within_condition(esk, &bound, table_without_sort_key)?;
    }

    // ---- Validate QueryFilter/FilterExpression don't reference primary key attrs ----
    // Collect effective key attribute names
    let effective_key_attrs: Vec<String> = key_hash.iter().chain(&key_range).cloned().collect();

    // Check legacy QueryFilter
    if let Some(ref qf_val) = request.query_filter
        && let Some(obj) = qf_val.as_object()
    {
        for attr_name in obj.keys() {
            if effective_key_attrs.contains(attr_name) {
                return Err(DynoxideError::ValidationException(format!(
                    "QueryFilter can only contain non-primary key attributes: \
                         Primary key attribute: {attr_name}"
                )));
            }
        }
    }

    // Check FilterExpression for key attribute references (only for user-supplied expressions,
    // not those converted from QueryFilter - QueryFilter is checked separately above)
    let mut filter_attrs = Vec::new();
    if request.query_filter.is_none()
        && let Some(ref fe) = request.filter_expression
        && let Ok(parsed_fe) = expressions::condition::parse(fe)
    {
        let top_attrs = expressions::condition::extract_top_level_attributes(
            &parsed_fe,
            &request.expression_attribute_names,
        );
        for attr in &top_attrs {
            if effective_key_attrs.contains(attr) {
                return Err(DynoxideError::ValidationException(format!(
                    "Filter Expression can only contain non-primary key attributes: \
                             Primary key attribute: {attr}"
                )));
            }
        }
        // Check for non-scalar key access in FilterExpression
        // Build index key attribute lists
        let mut index_key_attrs = Vec::new();
        if request.index_name.is_some() {
            // Index keys that are not also table keys
            for k in &effective_key_attrs {
                if ![table_key_schema.partition_key.clone()]
                    .iter()
                    .chain(table_key_schema.sort_key.iter())
                    .any(|tk| tk == k)
                {
                    index_key_attrs.push(k.clone());
                }
            }
        }
        let base_key_attrs: Vec<String> = {
            let mut v = vec![table_key_schema.partition_key.clone()];
            if let Some(ref sk) = table_key_schema.sort_key {
                v.push(sk.clone());
            }
            v
        };
        if let Some((attr, is_index)) = expressions::condition::check_non_scalar_key_access(
            &parsed_fe,
            &request.expression_attribute_names,
            &base_key_attrs,
            &index_key_attrs,
        ) {
            let prefix = if is_index { "IndexKey" } else { "Key" };
            return Err(DynoxideError::ValidationException(format!(
                "Key attributes must be scalars; \
                         list random access '[]' and map lookup '.' are not allowed: {prefix}: {attr}"
            )));
        }
        filter_attrs = top_attrs;
    }

    let is_index_query = request.index_name.is_some();

    // Build ExclusiveStartKey sk value.
    // For hash-only GSIs (no sort key), use empty string so the composite
    // cursor (gsi_sk, table_pk, table_sk) can drive pagination.
    let start_sk = if let Some(ref esk) = exclusive_start_key {
        if !key_range.is_empty() {
            let values: Option<Vec<&AttributeValue>> =
                key_range.iter().map(|a| esk.get(a)).collect();
            values.and_then(|v| super::gsi::composite_key_string(&v))
        } else if is_index_query {
            // Hash-only index: gsi_sk / lsi_sk is always ''
            Some(String::new())
        } else {
            None
        }
    } else {
        None
    };

    // For LSI and GSI queries, extract the base table keys from ExclusiveStartKey
    // to enable composite cursor pagination.
    let (start_base_pk, start_base_sk) = if is_index_query {
        if let Some(ref esk) = exclusive_start_key {
            let base_pk = esk
                .get(&table_key_schema.partition_key)
                .and_then(|v| v.to_key_string());
            // When the base table is hash-only there is no base sort key, but the
            // GSI/LSI row stores the empty-string default in its table_sk column.
            // Default base_sk to "" (mirroring start_sk) so the composite cursor
            // keeps its full width and disambiguates tied index keys by table_pk.
            // Leaving it None collapses query_gsi_items to the 1-column gsi_sk
            // cursor, which cannot advance past rows sharing the same index key
            // and silently drops them, as leaving out the tie digest below
            // does. See scan.rs for the Scan-path counterpart.
            let base_sk = if let Some(sk_name) = table_key_schema.sort_key.as_ref() {
                esk.get(sk_name).and_then(|v| v.to_key_string())
            } else {
                Some(String::new())
            };
            (base_pk, base_sk)
        } else {
            (None, None)
        }
    } else {
        (None, None)
    };

    // An index returns rows sharing an index key in the order of a digest of
    // the base key, so the cursor carries the starting key's digest too. It is
    // worked out from the key itself, so it holds after the item the key
    // names is deleted.
    let start_tie_hash = match (&start_base_pk, &start_base_sk) {
        (Some(base_pk), Some(base_sk)) => Some(super::gsi::tie_hash_for_index_keys(
            |attr| key_hash.iter().chain(&key_range).any(|k| k == attr),
            &table_key_schema.partition_key,
            table_key_schema.sort_key.as_deref(),
            base_pk,
            base_sk,
        )),
        _ => None,
    };

    // Validate Select=ALL_ATTRIBUTES against index projection type.
    // For GSI with non-ALL projection, DynamoDB rejects ALL_ATTRIBUTES.
    let is_select_all_attributes = request
        .select
        .as_deref()
        .map(|s| s.eq_ignore_ascii_case("ALL_ATTRIBUTES"))
        .unwrap_or(false);
    let mut fetch_from_base_table = if is_select_all_attributes {
        if let Some(proj_type) = index_def.as_ref().map(|index| &index.projection_type) {
            if *proj_type != crate::types::ProjectionType::ALL {
                if !is_lsi {
                    return Err(DynoxideError::ValidationException(format!(
                        "One or more parameter values were invalid: \
                         Select type ALL_ATTRIBUTES is not supported for global secondary index {} \
                         because its projection type is not ALL",
                        request.index_name.as_deref().unwrap_or("")
                    )));
                }
                // LSI with non-ALL projection: fetch full items from base table
                true
            } else {
                false
            }
        } else {
            false
        }
    } else {
        false
    };

    // What an index does not hold, a Query may not always name (captured
    // eu-west-2, 2026-11-29):
    //
    //   - A ProjectionExpression or AttributesToGet naming such an attribute
    //     is refused on a global secondary index. A local one reads each item
    //     from the table instead.
    //   - A FilterExpression naming one is refused on either kind, even when
    //     a local index Query fetches that attribute from the table, because
    //     a ProjectionExpression names it or Select is ALL_ATTRIBUTES: the
    //     filter runs on what the index holds (captured eu-west-2 and
    //     us-west-2, 30 November 2026). A Scan accepts the same filter.
    //
    // Not captured, and answered as follows until it is:
    //
    //   - A legacy QueryFilter naming such an attribute. It is never refused
    //     and reads what the Query read: the entry, matching nothing, when
    //     the index answers alone, and the fetched item when an
    //     AttributesToGet or Select ALL_ATTRIBUTES makes a local index fetch.
    //     The AttributesToGet case used to match nothing.
    //   - Where the two refusals fall among the other checks. They come
    //     after the starting key's checks, the key condition's, the refusal
    //     of a filter on a key and of ConsistentRead on a global index, and
    //     before any entry is read, so an empty partition gets them too. A
    //     request owed both gets the projection's.
    //   - The order of a list of two or more. A projection's keeps the order
    //     asked for. A filter's is alphabetical, where a PartiQL statement's
    //     follows the statement. DynamoDB's refusal of a PartiQL projection
    //     naming two followed neither the statement nor the alphabet
    //     (captured eu-west-2 and us-east-1, 2026-11-14), so neither order
    //     here is likely to be DynamoDB's for every pair.
    if let Some(ref index) = index_def {
        let table_pk = table_key_schema.partition_key.as_str();
        let table_sk = table_key_schema.sort_key.as_deref();
        let named = helpers::named_attributes(
            projection_expr.as_ref(),
            request.attributes_to_get.as_ref(),
            &request.expression_attribute_names,
        );
        let missing = index.unprojected(&named, table_pk, table_sk);
        if !missing.is_empty() {
            if !is_lsi {
                return Err(index.unprojected_refusal(&missing));
            }
            fetch_from_base_table = true;
        }
        let missing = index.unprojected(&filter_attrs, table_pk, table_sk);
        if !missing.is_empty() {
            // "Secondary index", with no Global or Local in front of it, on
            // both kinds.
            return Err(DynoxideError::ValidationException(format!(
                "One or more parameter values were invalid: Secondary index {} \
                 does not project one or more filter attributes: [{}]",
                index.index_name,
                missing.join(", ")
            )));
        }
    }

    // Two rules newer than everything above, checked once all of it has
    // passed: a function name not written in lower case in the key condition
    // (see `wrongly_cased_function`), then an empty `AttributesToGet`.
    if let Some(fault) = expressions::condition::wrongly_cased_function(&key_condition_expression) {
        return Err(DynoxideError::ValidationException(format!(
            "Invalid KeyConditionExpression: {fault}"
        )));
    }
    if request
        .attributes_to_get
        .as_ref()
        .is_some_and(Vec::is_empty)
    {
        return Err(DynoxideError::ValidationException(
            crate::validation::envelope_message(EMPTY_ATTRIBUTES_TO_GET),
        ));
    }

    let fetch_limit = request.limit;
    // A read that ends on its last matching row reads one row past its limit,
    // so it knows whether anything follows. That row is not part of the page.
    let peek = fetch_limit.is_some()
        && ends_on_last_row(
            &bound,
            key_hash.len(),
            key_range.len(),
            request.scan_index_forward,
            request.filter_expression.is_some(),
            is_index_query,
        );
    let sk_params_refs: Vec<&str> = sk_param_values.iter().map(|s| s.as_str()).collect();

    // Query either GSI table or base table
    let query_params = crate::storage::QueryParams {
        sk_condition: sk_condition_sql.as_deref(),
        sk_params: &sk_params_refs,
        forward: request.scan_index_forward,
        limit: fetch_limit.map(|limit| if peek { limit.saturating_add(1) } else { limit }),
        exclusive_start_sk: start_sk.as_deref(),
        exclusive_start_base_pk: start_base_pk.as_deref(),
        exclusive_start_base_sk: start_base_sk.as_deref(),
        exclusive_start_tie_hash: start_tie_hash.as_deref(),
    };
    let mut rows = if let Some(ref index_name) = request.index_name {
        if is_lsi {
            storage
                .query_lsi_items(
                    &meta.index_table(IndexKind::Lsi, index_name)?,
                    &pk_str,
                    &query_params,
                )
                .await?
        } else {
            storage
                .query_gsi_items(
                    &meta.index_table(IndexKind::Gsi, index_name)?,
                    &pk_str,
                    &query_params,
                )
                .await?
        }
    } else {
        storage
            .query_items(meta.data_table(), &pk_str, &query_params)
            .await?
    };
    // The row read ahead is taken off before the page is walked, so it counts
    // toward neither ScannedCount, the charge nor the 1MB budget.
    let more_rows = match fetch_limit {
        Some(limit) if peek && rows.len() > limit => {
            rows.truncate(limit);
            true
        }
        _ => false,
    };

    // Parse filter expression if present
    let filter_expr = request
        .filter_expression
        .as_ref()
        .map(|expr| expressions::condition::parse_text(expr, generated_filter))
        .transpose()
        .map_err(DynoxideError::ValidationException)?;
    // BETWEEN's bounds and the operand rules added with them are applied to
    // the caller's own filter here, where it is about to be run over the
    // items, however many there are (see `validate_filter_operands`).
    if let Some(ref filter) = filter_expr
        && !generated_filter
        && let Some(ref text) = request.filter_expression
    {
        helpers::validate_filter_operands(
            text,
            filter,
            &request.expression_attribute_names,
            &request.expression_attribute_values,
        )?;
    }

    // The ProjectionExpression checked before the lookup, or the legacy
    // AttributesToGet.
    let projection = projection_expr.or_else(|| legacy_projection.clone());

    // Untracked: the expressions' attributes were checked before the lookup
    let loop_tracker = crate::expressions::TrackedExpressionAttributes::without_tracking(
        &request.expression_attribute_names,
        &request.expression_attribute_values,
    );

    // Determine if SELECT COUNT
    let is_count = request
        .select
        .as_deref()
        .map(|s| s.eq_ignore_ascii_case("COUNT"))
        .unwrap_or(false);

    // Key attribute names for projection (use effective keys for GSI)
    let mut key_attrs = vec![effective_pk.clone()];
    if let Some(ref sk) = effective_sk {
        key_attrs.push(sk.clone());
    }
    // Also include base table keys when querying a GSI
    if request.index_name.is_some() {
        if !key_attrs.contains(&table_key_schema.partition_key) {
            key_attrs.push(table_key_schema.partition_key.clone());
        }
        if let Some(ref sk) = table_key_schema.sort_key
            && !key_attrs.contains(sk)
        {
            key_attrs.push(sk.clone());
        }
    }

    let mut items = Vec::new();
    let mut scanned_count = 0;
    let mut filtered_count = 0;
    let mut cumulative_size = 0;
    let mut last_evaluated_item: Option<Item> = None;
    let mut truncated_by_size = false;

    // Track the two reads separately for an LSI query that fetches from the
    // table, where both contribute to ConsumedCapacity. Each item fetched is
    // charged rounded up to 4KB on its own, at the request's consistency:
    // items of 1,024, 5,120 and 9,216 bytes cost the table 1 + 2 + 3 units,
    // not the 4 their summed bytes come to (captured eu-west-2, 2026-11-29).
    // The index entries are still added up and rounded once.
    //
    // A fetched item also counts at its own size toward the 1MB page, whether
    // the fetch is by Select ALL_ATTRIBUTES or by name, so a page of small
    // entries is cut by the items behind them. Where that cut falls was not
    // captured.
    let consistent = request.consistent_read.unwrap_or(false);
    let mut base_table_units = 0f64;
    let mut index_cumulative_size = 0usize;

    // A read of the table itself is charged on its items' billed size, a vector
    // at four bytes per dimension (captured eu-west-2 and us-east-1,
    // 2026-10-23). Index entries stay sized by their numbers, as their writes
    // are, and the 1MB page limit stays on the stored size.
    let vector_defs = super::vector_index::parse_vector_defs(&meta)?;
    let mut billed_cumulative_size = 0usize;

    for (_pk, _sk, item_json) in &rows {
        // The page ends on the item that took the data read to 1MB, as
        // DynamoDB's does: a run of exactly 1,048,576 bytes ended the page
        // there (captured eu-west-2 and us-west-2, 2026-11-29). The row
        // behind it stops the walk before it is read, so it counts toward
        // neither ScannedCount nor the charge, and a page whose last row is
        // the one that reached 1MB is not cut at all.
        if cumulative_size >= MAX_RESPONSE_SIZE {
            truncated_by_size = true;
            break;
        }

        let index_item: Item = serde_json::from_str(item_json).map_err(|e| {
            DynoxideError::InternalServerError(format!("Bad item JSON in storage: {e}"))
        })?;

        // If an LSI is asked for more than it projects, by Select=ALL_ATTRIBUTES
        // or by name, fetch the full item from the base table for the response
        // while using the index item for cursor tracking.
        index_cumulative_size += crate::types::item_size(&index_item);
        let item = if fetch_from_base_table {
            let base_pk = index_item
                .get(&table_key_schema.partition_key)
                .and_then(|v| v.to_key_string())
                .unwrap_or_default();
            let base_sk = table_key_schema
                .sort_key
                .as_ref()
                .and_then(|sk_name| index_item.get(sk_name))
                .and_then(|v| v.to_key_string())
                .unwrap_or_default();
            if let Some(full_json) = storage
                .get_item(meta.data_table(), &base_pk, &base_sk)
                .await?
            {
                let full_item: Item = serde_json::from_str(&full_json).map_err(|e| {
                    DynoxideError::InternalServerError(format!("Bad item JSON: {e}"))
                })?;
                base_table_units += crate::types::read_capacity_units_with_consistency(
                    crate::types::billed_item_size(&full_item, &vector_defs),
                    consistent,
                );
                full_item
            } else {
                index_item.clone()
            }
        } else {
            index_item.clone()
        };

        scanned_count += 1;

        // Sized BEFORE filtering - DynamoDB counts all evaluated data towards
        // the 1MB page limit, not just items that pass the filter.
        cumulative_size += crate::types::item_size(&item);
        if request.index_name.is_none() {
            billed_cumulative_size += crate::types::billed_item_size(&item, &vector_defs);
        }

        // Apply filter
        if let Some(ref filter) = filter_expr {
            let passes = expressions::condition::evaluate(filter, &item, &loop_tracker)
                .map_err(DynoxideError::ValidationException)?;
            if !passes {
                last_evaluated_item = Some(index_item);
                continue;
            }
        }

        filtered_count += 1;

        // Apply projection -- do NOT auto-include key attributes when the
        // user explicitly specified ProjectionExpression or AttributesToGet.
        let result_item = if let Some(ref proj) = projection {
            let no_keys: &[String] = &[];
            expressions::projection::apply(&item, proj, &loop_tracker, no_keys)
                .map_err(DynoxideError::ValidationException)?
        } else {
            item
        };

        last_evaluated_item = Some(index_item);
        if !is_count {
            items.push(result_item);
        }
    }

    let count = if is_count {
        filtered_count
    } else {
        items.len()
    };

    // Determine LastEvaluatedKey
    // We return LEK if: the page reached 1MB with a row still behind it, or we
    // hit the Limit and, for a read that looked one row ahead, that row
    // exists. When the item that reached 1MB was the read's last, DynamoDB
    // handed back a key for some partitions and none for others; eu-west-2
    // gave none for most, so there is none here (captured eu-west-2 and
    // us-west-2, 2026-11-29). A table with no sort
    // key never gets one: a partition of such a table holds at most one item,
    // so the read is already complete (captured on DynamoDB in eu-west-2 and
    // us-east-1 on 14 November 2026).
    let has_more = !table_without_sort_key
        && (truncated_by_size
            || (fetch_limit.is_some_and(|limit| scanned_count >= limit) && (!peek || more_rows)));

    // For index queries, include the base table primary key in LastEvaluatedKey
    // alongside the effective (index) keys so the cursor can uniquely identify
    // the position. For LSIs, include the table sort key. For GSIs, include
    // both the table partition key and sort key.
    let is_gsi_query = request.index_name.is_some() && !is_lsi;
    let last_evaluated_key = if has_more {
        last_evaluated_item.map(|item| {
            let mut key = build_last_evaluated_key(&item, &key_hash, &key_range);
            // For LSI queries, add the table sort key if different from the index sort key
            if is_lsi
                && let Some(tsk) = table_key_schema.sort_key.as_deref()
                && !key.contains_key(tsk)
                && let Some(v) = item.get(tsk)
            {
                key.insert(tsk.to_string(), v.clone());
            }
            // For GSI queries, add the base table primary key (pk and sk)
            if is_gsi_query {
                if !key.contains_key(&table_key_schema.partition_key)
                    && let Some(v) = item.get(&table_key_schema.partition_key)
                {
                    key.insert(table_key_schema.partition_key.clone(), v.clone());
                }
                if let Some(ref tsk) = table_key_schema.sort_key
                    && !key.contains_key(tsk)
                    && let Some(v) = item.get(tsk)
                {
                    key.insert(tsk.clone(), v.clone());
                }
            }
            key
        })
    } else {
        None
    };

    // Attribute read capacity to the index if querying one
    let is_gsi = is_gsi_query;
    let consumed_capacity = if is_gsi {
        let mut gsi_units = std::collections::HashMap::new();
        gsi_units.insert(
            request.index_name.as_ref().unwrap().clone(),
            crate::types::read_capacity_units_with_consistency(cumulative_size, consistent),
        );
        crate::types::consumed_capacity_with_indexes(
            &request.table_name,
            0.0,
            &gsi_units,
            &request.return_consumed_capacity,
        )
    } else if is_lsi {
        // When fetching from the base table, split capacity between the
        // index read and the table reads.
        let (table_cap, lsi_cap) = if fetch_from_base_table {
            let lsi_rcu = crate::types::read_capacity_units_with_consistency(
                index_cumulative_size,
                consistent,
            );
            (base_table_units, lsi_rcu)
        } else {
            (
                0.0,
                crate::types::read_capacity_units_with_consistency(cumulative_size, consistent),
            )
        };
        let mut lsi_units = std::collections::HashMap::new();
        lsi_units.insert(request.index_name.as_ref().unwrap().clone(), lsi_cap);
        crate::types::consumed_capacity_with_secondary_indexes(
            &request.table_name,
            table_cap,
            &std::collections::HashMap::new(),
            &lsi_units,
            &request.return_consumed_capacity,
        )
    } else {
        crate::types::consumed_capacity(
            &request.table_name,
            crate::types::read_capacity_units_with_consistency(billed_cumulative_size, consistent),
            &request.return_consumed_capacity,
        )
    };

    Ok(QueryResponse {
        items: if is_count { None } else { Some(items) },
        count,
        scanned_count,
        last_evaluated_key,
        consumed_capacity,
    })
}

/// Whether DynamoDB hands back no `LastEvaluatedKey` on the page holding the
/// read's last matching row (#291, captured eu-west-2 and us-east-1, 6 and
/// 13 November 2026). It does for an ascending read with no filter whose sort
/// key condition is absent or closed above, on the table and on either kind of
/// index, and on an index for `>=` too. Descending and filtered reads, and a
/// table's `>=` and `>`, ended there on some walks and one page later on
/// others; they, and an index's `>`, keep the trailing empty page every time.
/// `begins_with` varies on DynamoDB, and so does a read of a multi-attribute
/// index by its partition attributes alone (14 November 2026); both keep the
/// trailing page here too. So does an index with no sort key, which has not
/// been captured.
fn ends_on_last_row(
    bound: &expressions::key_condition::BoundKeyCondition,
    hash_len: usize,
    range_len: usize,
    forward: bool,
    filtered: bool,
    index: bool,
) -> bool {
    use expressions::key_condition::ResolvedSortKeyCondition as Sk;
    let multi_attribute = hash_len > 1 || range_len > 1;
    forward
        && !filtered
        && match bound.range_last {
            // An index with no sort key.
            None if index && range_len == 0 => false,
            // A multi-attribute index read by its partition attributes alone.
            None if multi_attribute && bound.range_eq.is_empty() => false,
            None => true,
            Some(Sk::Eq(..) | Sk::Lt(..) | Sk::Le(..) | Sk::Between(..)) => true,
            Some(Sk::Ge(..)) => index,
            Some(Sk::Gt(..) | Sk::BeginsWith(..)) => false,
        }
}

/// The read key's attributes as the item holds them: every partition key and
/// sort key attribute of the table or index being read.
fn build_last_evaluated_key(
    item: &Item,
    hash: &[String],
    range: &[String],
) -> HashMap<String, AttributeValue> {
    hash.iter()
        .chain(range)
        .filter_map(|name| item.get(name).map(|v| (name.clone(), v.clone())))
        .collect()
}

/// Refuse a key condition value whose type is not its key attribute's declared
/// type. DynamoDB checks this once the condition has bound to the key: a string
/// compared with a number sort key, or a boolean in an equality, fails here,
/// while an operand no key type could take (a number in begins_with) fails
/// earlier as an operand error. Captured eu-west-2, 2026-10-08 and October 2026.
fn check_key_condition_types(
    bound: &expressions::key_condition::BoundKeyCondition,
    meta: &crate::storage::TableMetadata,
) -> Result<()> {
    let defs: Vec<crate::types::AttributeDefinition> =
        serde_json::from_str(&meta.attribute_definitions).map_err(|e| {
            DynoxideError::InternalServerError(format!("Bad attribute definitions JSON: {e}"))
        })?;
    for (attr, value) in bound.compared_values() {
        if let Some(def) = defs.iter().find(|d| d.attribute_name == attr)
            && !helpers::attr_value_matches_scalar_type(value, &def.attribute_type)
        {
            return Err(DynoxideError::ValidationException(
                "One or more parameter values were invalid: Condition parameter type does not \
                 match schema type"
                    .to_string(),
            ));
        }
    }
    Ok(())
}

/// Refuse a read against a vector index by type.
///
/// The message ends with a full stop, as Scan's does (captured eu-west-2,
/// 2026-11-29). When Query's was first captured, in eu-west-2 on 2026-08-19,
/// Scan's had none.
fn reject_vector_index(
    meta: &crate::storage::TableMetadata,
    index_name: &str,
) -> crate::errors::Result<()> {
    if super::vector_index::parse_vector_defs(meta)?
        .iter()
        .any(|v| v.index_name == index_name)
    {
        return Err(DynoxideError::ValidationException(
            "Query operation not supported on this index type.".to_string(),
        ));
    }
    Ok(())
}

/// The refusal for a Query with no key condition.
fn missing_key_condition() -> DynoxideError {
    DynoxideError::ValidationException(
        "Either the KeyConditions or KeyConditionExpression parameter must be specified in the \
         request."
            .to_string(),
    )
}

/// A KeyConditionExpression parse failure as DynamoDB reports it. DynamoDB
/// reads the expression with the general expression grammar before applying
/// the key condition's own rules, so when the text breaks that grammar the
/// error is its `Syntax error; token: ..., near: ...` (or an unknown function
/// name, or a reserved word), and when the grammar reads something a key
/// condition may not hold the error names that: a nested operation for
/// `size()`, an invalid operator for OR, `<>` and the other functions. Size
/// and redundant-parenthesis errors come first and keep their wording, as does
/// every other failure of the key condition's own rules.
///
/// A `#name` the request doesn't define, met before anything a key condition
/// may not hold, is still the fault reported (`pk = :p AND #u <> :s` names
/// `#u`). Each of those messages was captured as the only fault in its
/// expression, so nothing says which DynamoDB reports of the two. A `:value`
/// nobody defined is looked for only once the text has been read through, so
/// `pk = :u AND sk <> :s` names the operator.
fn key_condition_error(expr: &str, err: String) -> String {
    if err.contains("Expression size has exceeded") || err.contains("redundant parentheses") {
        return err;
    }
    let grammar = |fault: &str| {
        fault.starts_with("Syntax error; ") || fault.starts_with("Invalid function name;")
    };
    match expressions::condition::key_condition_fault(expr) {
        Some(fault) if grammar(&fault) || !err.contains(" is not defined; attribute ") => {
            format!("Invalid KeyConditionExpression: {fault}")
        }
        _ => err,
    }
}

/// A partition key takes an equality and nothing else, but a range comparison
/// whose value is not the key's type is reported for the type first: `pk <= :v`
/// with a number against a string key is a schema type mismatch, and with a
/// string it is a key condition DynamoDB doesn't support (captured on a table
/// with no sort key on DynamoDB in eu-west-2, 2026-11-29; a table with a sort
/// key and an index's partition key are answered the same by inference).
fn partition_key_type_mismatch(
    condition: &expressions::key_condition::KeyCondition,
    partition_keys: &[String],
    values: &Option<HashMap<String, AttributeValue>>,
    meta: &crate::storage::TableMetadata,
) -> Option<DynoxideError> {
    use expressions::key_condition::SortKeyCondition as Clause;
    let defs: Vec<crate::types::AttributeDefinition> =
        serde_json::from_str(&meta.attribute_definitions).ok()?;
    let values = values.as_ref()?;
    condition
        .clauses
        .iter()
        .filter_map(|clause| match clause {
            Clause::Lt(name, value)
            | Clause::Le(name, value)
            | Clause::Gt(name, value)
            | Clause::Ge(name, value) => Some((name, value)),
            _ => None,
        })
        .filter(|(name, _)| partition_keys.contains(name))
        .find_map(|(name, value)| {
            let def = defs.iter().find(|d| &d.attribute_name == name)?;
            let value = values.get(value)?;
            (!helpers::attr_value_matches_scalar_type(value, &def.attribute_type)).then(|| {
                DynoxideError::ValidationException(
                    "One or more parameter values were invalid: Condition parameter type does \
                     not match schema type"
                        .to_string(),
                )
            })
        })
}

/// An equality on a table's own key with an empty string for its value is
/// refused, naming the key. Dynoxide ran the Query and found nothing, since
/// no item can have that key (captured for the partition key and the sort key
/// in a KeyConditionExpression on DynamoDB in eu-west-2, 2026-11-29; the same
/// key given through legacy `KeyConditions` is refused by inference).
fn check_key_condition_values_not_empty(
    bound: &expressions::key_condition::BoundKeyCondition,
) -> Result<()> {
    for (name, value) in bound.hash.iter().chain(&bound.range_eq) {
        if matches!(value, AttributeValue::S(s) if s.is_empty()) {
            return Err(DynoxideError::KeyEmptyValueValidation(format!(
                "One or more parameter values are not valid. The AttributeValue for a key \
                 attribute cannot contain an empty string value. Key: {name}"
            )));
        }
    }
    Ok(())
}

/// A Query answers a starting key that doesn't fit the key schema with this
/// message alone, whatever the shape: a missing or extra attribute, a wrong
/// type, a map or set, NULL, or an index query missing the table's or the
/// index's keys. Captured in eu-west-2, us-east-1, us-west-2 and eu-central-1,
/// 2026-10-09. A Scan answers the same way where the newer validation layer
/// runs it, which is most regions since October 2026.
const START_KEY_INVALID: &str = "The provided starting key is invalid";

/// The schema mismatch the shared starting-key checks report, with or without
/// the starting-key prefix, answered as [`START_KEY_INVALID`] alone. An index
/// key of the wrong type answers so too (captured eu-west-2, eu-central-1 and
/// us-east-1, 2026-10-20).
pub(crate) fn bare_start_key_mismatch(err: DynoxideError) -> DynoxideError {
    match err {
        DynoxideError::ValidationException(msg)
            if msg
                == "The provided starting key is invalid: \
                    The provided key element does not match the schema"
                || msg == "The provided key element does not match the schema" =>
        {
            DynoxideError::ValidationException(START_KEY_INVALID.to_string())
        }
        other => other,
    }
}

/// A Query reports an invalid attribute value in its starting key (`NULL:
/// false`, an empty set) without the starting-key prefix a Scan can add. An
/// empty or multi-typed value keeps the prefix on both. Captured in eu-west-2
/// and us-east-1, 2026-10-09.
fn start_key_value_error(err: DynoxideError) -> DynoxideError {
    match err {
        DynoxideError::ValidationException(msg) => {
            match msg.strip_prefix("The provided starting key is invalid: ") {
                Some(rest) if rest.starts_with("One or more parameter values were invalid:") => {
                    DynoxideError::ValidationException(rest.to_string())
                }
                _ => DynoxideError::ValidationException(msg),
            }
        }
        other => other,
    }
}

/// Refuse a starting key that the key condition could never have produced.
///
/// DynamoDB walks the key condition in order. A partition key attribute other
/// than the last that differs from the start key ends the check: "The query can
/// return at most one row and cannot be restarted". Then a sort key condition
/// the start key breaks: "does not match the range key predicate". Then a
/// different last partition key attribute: "at most one row" again when a sort
/// key condition follows it, and "outside query boundaries based on provided
/// conditions" otherwise. The same on a table, an LSI, a GSI and a GSI with a
/// multi-attribute key. Captured in eu-west-2 and us-east-1, 2026-10-09, and
/// on tables in us-west-2 and eu-central-1 too.
///
/// On a table with no sort key, where a Query never returns a starting key,
/// every well-formed starting key is refused as "The provided exclusive start
/// key is invalid": the item's own key, a key naming a partition with no item,
/// and a key naming another partition alike (captured on DynamoDB in eu-west-2
/// and us-east-1 on 14 November 2026). A malformed key is refused earlier, in
/// its own words.
fn check_start_key_within_condition(
    esk: &Item,
    bound: &expressions::key_condition::BoundKeyCondition,
    table_without_sort_key: bool,
) -> Result<()> {
    use crate::expressions::condition::{CompOp, compare_values};

    const AT_MOST_ONE_ROW: &str = "The query can return at most one row and cannot be restarted";
    let refuse = |message: &str| Err(DynoxideError::ValidationException(message.to_string()));
    if table_without_sort_key {
        return refuse("The provided exclusive start key is invalid");
    }
    let holds = |name: &str, value: &AttributeValue| {
        esk.get(name)
            .is_some_and(|v| compare_values(v, &CompOp::Eq, value))
    };

    let Some(((last_name, last_value), leading)) = bound.hash.split_last() else {
        return Ok(());
    };
    if leading.iter().any(|(name, value)| !holds(name, value)) {
        return refuse(AT_MOST_ONE_ROW);
    }
    let outside_equalities = bound
        .range_eq
        .iter()
        .any(|(name, value)| esk.contains_key(name) && !holds(name, value));
    let outside_last = bound.range_last.as_ref().is_some_and(|condition| {
        esk.get(condition.sk_name())
            .is_some_and(|value| !sort_key_satisfies(value, condition))
    });
    if outside_equalities || outside_last {
        return refuse("The provided starting key does not match the range key predicate");
    }
    if !holds(last_name, last_value) {
        if !bound.range_eq.is_empty() || bound.range_last.is_some() {
            return refuse(AT_MOST_ONE_ROW);
        }
        return refuse(
            "The provided starting key is outside query boundaries based on provided conditions",
        );
    }
    Ok(())
}

fn sort_key_satisfies(
    value: &AttributeValue,
    condition: &expressions::key_condition::ResolvedSortKeyCondition,
) -> bool {
    use crate::expressions::condition::{CompOp, compare_values};
    use expressions::key_condition::ResolvedSortKeyCondition as Sk;

    match condition {
        Sk::Eq(_, v) => compare_values(value, &CompOp::Eq, v),
        Sk::Lt(_, v) => compare_values(value, &CompOp::Lt, v),
        Sk::Le(_, v) => compare_values(value, &CompOp::Le, v),
        Sk::Gt(_, v) => compare_values(value, &CompOp::Gt, v),
        Sk::Ge(_, v) => compare_values(value, &CompOp::Ge, v),
        Sk::Between(_, low, high) => {
            compare_values(value, &CompOp::Ge, low) && compare_values(value, &CompOp::Le, high)
        }
        Sk::BeginsWith(_, prefix) => match (value, prefix) {
            (AttributeValue::S(s), AttributeValue::S(p)) => s.starts_with(p.as_str()),
            (AttributeValue::B(b), AttributeValue::B(p)) => b.starts_with(p),
            _ => false,
        },
    }
}

/// A legacy KeyConditions value must be the key's schema type. Any other type
/// (a map, a list, a set, BOOL, NULL, or the wrong scalar) is refused with one
/// message, after the check that a BETWEEN's two values share a type. Captured
/// in eu-west-2, us-east-1, us-west-2 and eu-central-1, 2026-10-09.
///
/// Each check runs over every condition before the next starts, so the answer
/// doesn't depend on the order the conditions arrive in.
fn check_legacy_key_condition_types(
    conditions: &HashMap<String, helpers::KeyCondition>,
    meta: &crate::storage::TableMetadata,
) -> Result<()> {
    use crate::types::{AttributeDefinition, ScalarAttributeType};

    let definitions: Vec<AttributeDefinition> = serde_json::from_str(&meta.attribute_definitions)
        .map_err(|e| {
        DynoxideError::InternalServerError(format!("Bad attribute definitions JSON: {e}"))
    })?;
    let lists = || {
        conditions
            .iter()
            .filter_map(|(name, condition)| Some((name, condition.attribute_value_list.as_ref()?)))
    };
    if lists().any(|(_, values)| {
        values
            .windows(2)
            .any(|pair| std::mem::discriminant(&pair[0]) != std::mem::discriminant(&pair[1]))
    }) {
        return Err(DynoxideError::ValidationException(
            "One or more parameter values were invalid: \
             AttributeValues inside AttributeValueList must be of same type"
                .to_string(),
        ));
    }
    for (name, values) in lists() {
        let Some(definition) = definitions.iter().find(|d| &d.attribute_name == name) else {
            continue;
        };
        let matches = |value: &AttributeValue| {
            matches!(
                (value, &definition.attribute_type),
                (AttributeValue::S(_), ScalarAttributeType::S)
                    | (AttributeValue::N(_), ScalarAttributeType::N)
                    | (AttributeValue::B(_), ScalarAttributeType::B)
            )
        };
        if !values.iter().all(matches) {
            return Err(DynoxideError::ValidationException(
                "One or more parameter values were invalid: \
                 Condition parameter type does not match schema type"
                    .to_string(),
            ));
        }
    }
    Ok(())
}

/// A starting key whose table or index key value is an empty string or empty binary is
/// refused with the empty key-value message, ahead of the check against the key
/// condition. The table's keys are checked before the index's, so the first empty
/// one in that order is the one named.
///
/// Captured for an empty partition key in eu-west-2, us-east-1, us-west-2 and
/// eu-central-1, 2026-10-09; the binary wording is the one item keys already use.
/// Captured for an empty string in a GSI key attribute in eu-west-2 and us-east-1,
/// 9 and 10 October 2026.
///
/// Inferred, not captured: the binary case, the LSI case, and which key is named
/// when two are empty.
fn check_start_key_not_empty<'a>(
    esk: &Item,
    key_names: impl IntoIterator<Item = &'a str>,
) -> Result<()> {
    for name in key_names {
        let kind = match esk.get(name) {
            Some(AttributeValue::S(s)) if s.is_empty() => "string",
            Some(AttributeValue::B(b)) if b.is_empty() => "binary",
            _ => continue,
        };
        return Err(DynoxideError::KeyEmptyValueValidation(format!(
            "One or more parameter values are not valid. The AttributeValue for a key \
             attribute cannot contain an empty {kind} value. Key: {name}"
        )));
    }
    Ok(())
}
