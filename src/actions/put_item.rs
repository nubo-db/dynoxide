use crate::actions::helpers;
use crate::errors::{DynoxideError, Result};
use crate::storage_backend::StorageBackend;
use crate::types::{self, AttributeValue, Item};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// Internal deserialization struct that uses Options to detect missing fields.
#[derive(Debug, Default, Deserialize)]
struct PutItemRequestRaw {
    #[serde(rename = "TableName", default)]
    table_name: Option<String>,
    #[serde(rename = "Item", default)]
    item: Option<types::HeldAttributeMap>,
    #[serde(rename = "ReturnValues", default)]
    return_values: Option<String>,
    #[serde(rename = "ConditionExpression", default)]
    condition_expression: Option<String>,
    #[serde(
        rename = "ExpressionAttributeNames",
        default,
        deserialize_with = "crate::empty_names::deserialize_names"
    )]
    expression_attribute_names: Option<HashMap<String, String>>,
    #[serde(rename = "ExpressionAttributeValues", default)]
    expression_attribute_values: Option<types::HeldValues>,
    #[serde(rename = "ReturnConsumedCapacity", default)]
    return_consumed_capacity: Option<String>,
    #[serde(rename = "ReturnValuesOnConditionCheckFailure", default)]
    return_values_on_condition_check_failure: Option<String>,
    #[serde(rename = "ReturnItemCollectionMetrics", default)]
    return_item_collection_metrics: Option<String>,
    #[serde(rename = "Expected", default)]
    expected: Option<serde_json::Value>,
    #[serde(rename = "ConditionalOperator", default)]
    conditional_operator: Option<String>,
}

#[derive(Debug, Default)]
pub struct PutItemRequest {
    pub table_name: String,
    pub item: HashMap<String, AttributeValue>,
    pub return_values: Option<String>,
    pub condition_expression: Option<String>,
    pub expression_attribute_names: Option<HashMap<String, String>>,
    pub expression_attribute_values: Option<HashMap<String, AttributeValue>>,
    pub return_consumed_capacity: Option<String>,
    pub return_values_on_condition_check_failure: Option<String>,
    pub return_item_collection_metrics: Option<String>,
    pub expected: Option<serde_json::Value>,
    pub conditional_operator: Option<String>,
}

impl<'de> serde::Deserialize<'de> for PutItemRequest {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let raw = PutItemRequestRaw::deserialize(deserializer)?;

        // The item's values are checked ahead of the expression values,
        // whichever is written first (captured eu-west-2 and us-east-1,
        // 2026-11-11).
        let item = raw.item.map(|item| item.0).transpose();
        let item = item.map_err(serde::de::Error::custom)?;
        let expression_attribute_values = raw
            .expression_attribute_values
            .map(|values| values.read(types::read_put_item_values))
            .transpose()
            .map_err(serde::de::Error::custom)?;

        // A legacy condition value that can't be read (a boolean that doesn't
        // read as one, or a member of the wrong JSON type) makes the whole
        // request malformed, ahead of everything else.
        if let Some(message) = crate::types::malformed_condition_value(raw.expected.as_ref()) {
            return Err(serde::de::Error::custom(message));
        }

        use crate::validation::format_validation_errors;

        // An empty name is the newer validation layer's own check and is
        // reported on its own. Any other name error joins the member errors
        // below, one per name (captured 2026-10-09, five of seven regions).
        if raw.table_name.as_deref() == Some("") {
            return Err(serde::de::Error::custom(format!(
                "VALIDATION:{}",
                crate::validation::envelope_message(crate::validation::EMPTY_TABLE_NAME_REJECTION)
            )));
        }
        let errors = member_errors(
            raw.table_name.as_deref(),
            item.is_none(),
            raw.conditional_operator.as_deref(),
            &crate::validation::ReturnMembers {
                consumed_capacity: raw.return_consumed_capacity.as_deref(),
                values: raw.return_values.as_deref(),
                item_collection_metrics: raw.return_item_collection_metrics.as_deref(),
                values_on_condition_check_failure: raw
                    .return_values_on_condition_check_failure
                    .as_deref(),
            },
        );
        let table_name = raw.table_name.unwrap_or_default();

        if let Some(msg) = format_validation_errors(&errors) {
            return Err(serde::de::Error::custom(format!("VALIDATION:{}", msg)));
        }

        Ok(PutItemRequest {
            table_name,
            item: item.unwrap_or_default(),
            return_values: raw.return_values,
            condition_expression: raw.condition_expression,
            expression_attribute_names: raw.expression_attribute_names,
            expression_attribute_values,
            return_consumed_capacity: raw.return_consumed_capacity,
            return_values_on_condition_check_failure: raw.return_values_on_condition_check_failure,
            return_item_collection_metrics: raw.return_item_collection_metrics,
            expected: raw.expected,
            conditional_operator: raw.conditional_operator,
        })
    }
}

/// PutItem's member errors once an empty table name is ruled out, in the
/// order the request decoder lists them. The decoder and [`execute_inner`]
/// both ask here, so a request built in Rust is refused in the same words and
/// order as the same request read from a body.
pub(crate) fn member_errors(
    table_name: Option<&str>,
    item_missing: bool,
    conditional_operator: Option<&str>,
    members: &crate::validation::ReturnMembers<'_>,
) -> Vec<String> {
    // A missing name hands the request to the older layer, which lists a
    // ConditionalOperator outside its enum ahead of the name (captured
    // eu-west-2 and us-east-1, 2026-11-11).
    let mut errors = Vec::new();
    if table_name.is_none() {
        errors.extend(crate::validation::conditional_operator_rejection(
            conditional_operator,
        ));
    }
    errors.extend(crate::validation::item_table_name_errors(table_name));
    if item_missing {
        errors.push(
            "Value null at 'item' failed to satisfy constraint: Member must not be null"
                .to_string(),
        );
    }
    // The enums, ReturnValuesOnConditionCheckFailure after the others
    // (captured 2026-10-09).
    errors.extend(crate::validation::return_consumed_capacity_rejection(
        members.consumed_capacity,
    ));
    if let Some(rv) = members.values
        && !crate::validation::RETURN_VALUES.contains(&rv)
    {
        errors.push(crate::validation::RETURN_VALUES_REJECTION.to_string());
    }
    errors.extend(crate::validation::return_item_collection_metrics_rejection(
        members.item_collection_metrics,
    ));
    errors.extend(
        crate::validation::return_values_on_condition_check_failure_rejection(
            members.values_on_condition_check_failure,
            "returnValuesOnConditionCheckFailure",
        ),
    );
    errors
}

#[derive(Debug, Default, Serialize)]
pub struct PutItemResponse {
    #[serde(rename = "Attributes", skip_serializing_if = "Option::is_none")]
    // Number sets in numeric order here, as DynamoDB returns them;
    // pinned by set_order's every_response_item_field test.
    pub attributes: Option<HashMap<String, AttributeValue>>,
    #[serde(rename = "ConsumedCapacity", skip_serializing_if = "Option::is_none")]
    pub consumed_capacity: Option<types::ConsumedCapacity>,
    #[serde(
        rename = "ItemCollectionMetrics",
        skip_serializing_if = "Option::is_none"
    )]
    pub item_collection_metrics: Option<crate::types::ItemCollectionMetrics>,
}

pub async fn execute<S: StorageBackend>(
    storage: &S,
    mut request: PutItemRequest,
) -> Result<PutItemResponse> {
    // A table named by its ARN is worked on by its bare name from here, and
    // named in the answer's ConsumedCapacity the way the request named it.
    let spelling =
        crate::table_arn::resolve(&mut request.table_name, crate::table_arn::Plane::Data)?;
    // Apply the request-validation envelope exactly once at the operation
    // boundary, so every early return inside is covered and the tagged
    // variant never escapes. A request read on the older layer never gets it.
    let layer = crate::validation::single_write_layer(request.expected.as_ref());
    let mut response = execute_inner(storage, request, layer, None)
        .await
        .map_err(|e| crate::validation::resolve_for_layer(layer, e))?;
    spelling.echo(&mut response.consumed_capacity);
    Ok(response)
}

/// PutItem for a bulk put's worker, writing only to the table `pinned`
/// describes, as the worker last checked it.
///
/// Inside PutItem's own write transaction, before anything is read, the
/// table is read again from the file. A table that has gone, or that is now
/// another table of the same name, is `ResourceNotFoundException`, so a table
/// deleted and made again by another process mid-run receives nothing. The
/// same table with other keys or indexes than `pinned`, or than PutItem
/// looked up, is `ResourceInUseException`, which the worker answers by
/// checking the table again: an index added fails the operation, and any
/// other change has the record tried again.
#[cfg(feature = "bulk-put")]
pub(crate) async fn execute_for_bulk<S: StorageBackend>(
    storage: &S,
    request: PutItemRequest,
    pinned: &crate::storage::TableMetadata,
) -> Result<PutItemResponse> {
    let layer = crate::validation::single_write_layer(request.expected.as_ref());
    execute_inner(storage, request, layer, Some(pinned))
        .await
        .map_err(|e| crate::validation::resolve_for_layer(layer, e))
}

/// The check [`execute_for_bulk`] makes first inside the write transaction.
async fn check_pinned_table<S: StorageBackend>(
    storage: &S,
    looked_up: &crate::storage::TableMetadata,
    pinned: &crate::storage::TableMetadata,
) -> Result<()> {
    let gone =
        || DynoxideError::ResourceNotFoundException("Requested resource not found".to_string());
    let current = storage
        .fresh_table_metadata(&looked_up.table_name)
        .await?
        .ok_or_else(gone)?;
    if super::table_id_of(&current) != super::table_id_of(pinned) {
        return Err(gone());
    }
    if !helpers::same_table_and_indexes(looked_up, &current)
        || !helpers::same_table_and_indexes(pinned, &current)
    {
        return Err(DynoxideError::ResourceInUseException(format!(
            "Attempt to change a resource which is still in use: Table {} was changed by \
             another request while this one was being processed",
            looked_up.table_name
        )));
    }
    Ok(())
}

async fn execute_inner<S: StorageBackend>(
    storage: &S,
    mut request: PutItemRequest,
    layer: crate::validation::ValueLayer,
    pinned: Option<&crate::storage::TableMetadata>,
) -> Result<PutItemResponse> {
    // The table name and the Return members, before the table is looked up
    // (DynamoDB validates input first), as the request decoder checks them.
    crate::validation::refuse_empty_table_name(&request.table_name)?;
    let errors = member_errors(
        Some(&request.table_name),
        false,
        None,
        &crate::validation::ReturnMembers::of(
            &request.return_consumed_capacity,
            &request.return_values,
            &request.return_item_collection_metrics,
            &request.return_values_on_condition_check_failure,
        ),
    );
    if let Some(msg) = crate::validation::format_validation_errors(&errors) {
        return Err(DynoxideError::ValidationException(msg));
    }

    // An empty attribute name is refused as the request is read, ahead of every
    // other value check and the table lookup (captured in ten regions).
    crate::empty_names::check_single_item_write(
        &request.item,
        false,
        request.expected.as_ref(),
        request.expression_attribute_names.as_ref(),
        request.expression_attribute_values.as_ref(),
        None,
    )?;

    // Reject {NULL: false} up front. The HTTP path rejects it during request
    // deserialisation; this keeps the in-process API in agreement (eu-west-2).
    helpers::validate_no_null_false(&request.item)?;
    if let Some(ref values) = request.expression_attribute_values {
        helpers::validate_no_null_false(values)?;
    }

    // Validate attribute values (empty strings, empty sets, number precision)
    // DynamoDB validates item values before expression parameter checks for PutItem.
    // The set families are tagged for the request-validation envelope.
    crate::validation::validate_item_attribute_values_classified(&request.item, layer)
        .map_err(crate::validation::ClassifiedValidationError::into_tagged)?;

    // Validate expression/non-expression parameter conflicts
    {
        let mut non_expr = Vec::new();
        let mut expr_params = Vec::new();
        if request.expected.is_some() {
            non_expr.push("Expected");
        }
        if request.conditional_operator.is_some() {
            non_expr.push("ConditionalOperator");
        }
        if request.condition_expression.is_some() {
            expr_params.push("ConditionExpression");
        }
        let ctx = helpers::ExpressionParamContext {
            non_expression_params: non_expr,
            expression_params: expr_params,
            // DynamoDB names no expression after its "can only be specified
            // when using expressions" message on the single-item writes
            // (eu-west-2 and us-east-1, 2026-10-09).
            value_expression_params: &[],
            expression_attribute_names: &request.expression_attribute_names,
            expression_attribute_values: &request.expression_attribute_values,
            expression_attribute_values_raw: &None,
            layer,
            oversized_expression: helpers::any_oversized([request.condition_expression.as_deref()]),
        };
        // Raw EAV not used for PutItem HTTP path. Enveloped families are
        // tagged for the request-validation envelope.
        helpers::validate_write_expression_params(&ctx)
            .map_err(crate::validation::ClassifiedValidationError::into_tagged)?;
    }

    // ConditionalOperator only joins legacy Expected conditions, so it is
    // refused without two of them, whatever its value.
    if let Some(msg) = crate::validation::conditional_operator_misuse(
        request.conditional_operator.as_deref(),
        crate::validation::legacy_condition_count(request.expected.as_ref()),
    ) {
        return Err(DynoxideError::EnvelopedValidation(msg));
    }
    // An Expected value nested too deep is refused, inside the envelope.
    crate::value_nesting::check_expected(request.expected.as_ref())?;

    // Validate empty ConditionExpression, inside the envelope (eu-west-2 and
    // us-east-1, 2026-10-09).
    if let Some(ref ce) = request.condition_expression
        && ce.is_empty()
    {
        return Err(DynoxideError::EnvelopedValidation(
            "Invalid ConditionExpression: The expression can not be empty;".to_string(),
        ));
    }

    // Statically validate ConditionExpression (syntax + BETWEEN bounds, etc.) before table lookup.
    // Every parse-time error here is a family DynamoDB wraps in the
    // request-validation envelope, so the whole block is tagged.
    if let Some(ref ce) = request.condition_expression {
        let parsed = crate::expressions::condition::parse(ce).map_err(|e| {
            DynoxideError::EnvelopedValidation(format!("Invalid ConditionExpression: {e}"))
        })?;
        crate::expressions::condition::validate_static(
            &parsed,
            &request.expression_attribute_values,
        )
        .map_err(|e| {
            DynoxideError::EnvelopedValidation(format!("Invalid ConditionExpression: {e}"))
        })?;
        crate::expressions::condition::validate_operand_semantics(
            &parsed,
            &request.expression_attribute_names,
            &request.expression_attribute_values,
        )
        .map_err(|e| {
            DynoxideError::EnvelopedValidation(format!("Invalid ConditionExpression: {e}"))
        })?;
    }

    // Validate ReturnValues parameter (PutItem only supports NONE and ALL_OLD).
    // Wrapped in the request-validation envelope (eu-west-2).
    if let Some(ref rv) = request.return_values {
        let rv_upper = rv.to_uppercase();
        if rv_upper != "NONE" && rv_upper != "ALL_OLD" {
            return Err(DynoxideError::EnvelopedValidation(
                crate::validation::RETURN_VALUES_NOT_HONOURED.to_string(),
            ));
        }
    }

    // Read once and use on both sides of the table lookup: the validation just
    // below, which has to run before the table is checked, and the conversion
    // after it. Nothing between the two touches `expected` or
    // `condition_expression`.
    let expected: Option<HashMap<String, helpers::ExpectedCondition>> =
        match request.expected.as_ref() {
            Some(v) if request.condition_expression.is_none() => helpers::read_expected(v)?,
            _ => None,
        };

    // Validate legacy Expected parameter BEFORE checking table existence
    // (DynamoDB validates request parameters before checking table)
    if let Some(ref expected) = expected {
        // Validate Expected conditions (ComparisonOperator, Value, Exists
        // conflicts). Every family comes back in the envelope (eu-west-2 and
        // us-east-1, 2026-10-09).
        helpers::validate_expected_conditions(expected)
            .map_err(crate::validation::tag_for_envelope)?;
    }

    // The condition's names and values, from the request alone: one it names
    // but the request doesn't define, then any the condition doesn't use. Both
    // come back in the envelope, ahead of the table lookup (us-east-1 and
    // eu-west-2, 2026-10-09).
    if let Some(ref ce) = request.condition_expression {
        let parsed = crate::expressions::condition::parse(ce).map_err(|e| {
            DynoxideError::EnvelopedValidation(format!("Invalid ConditionExpression: {e}"))
        })?;
        let tracker = crate::expressions::TrackedExpressionAttributes::new(
            &request.expression_attribute_names,
            &request.expression_attribute_values,
        );
        crate::expressions::condition::track_references(&parsed, &tracker).map_err(|e| {
            DynoxideError::EnvelopedValidation(format!("Invalid ConditionExpression: {e}"))
        })?;
        tracker
            .check_unused()
            .map_err(crate::validation::tag_for_envelope)?;
    }

    let mut meta = helpers::require_table_for_item_op(storage, &request.table_name).await?;
    let key_schema = helpers::parse_key_schema(&meta)?;

    // A condition present from here on with none in the request was written
    // from `Expected`, and is read without an expression's limits.
    let generated_condition = request.condition_expression.is_none();

    // The item's size is checked once the table is known to exist: PutItem of
    // an oversized item to a missing table is ResourceNotFoundException, where
    // BatchWriteItem reports the size (captured on DynamoDB in eu-west-2,
    // 2026-11-29). It still comes ahead of the key checks below, as it did.
    // So it now comes after the checks on the condition's names and values
    // above, which that capture and theirs (ahead of the table lookup) put on
    // the other side of the lookup.
    let item_size = types::item_size(&request.item);
    if item_size > types::MAX_ITEM_SIZE {
        return Err(DynoxideError::ValidationException(
            "Item size has exceeded the maximum allowed size".to_string(),
        ));
    }

    // Convert legacy Expected parameter to ConditionExpression if no expression is set
    if let Some(ref expected) = expected
        && !expected.is_empty()
    {
        let converted = helpers::convert_expected_to_condition(
            expected,
            request.conditional_operator.as_deref(),
        )?;
        if !converted.expression.is_empty() {
            request.condition_expression = Some(converted.expression);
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

    // Validate key attributes present and correct types
    helpers::validate_item_keys(&request.item, &key_schema, &meta)?;

    // Normalize sets (deduplication)
    crate::validation::normalize_item_sets(&mut request.item);

    // Size again, now over what is actually written: the figure recorded
    // alongside the row and the capacity charged for the write. This is the
    // billed size, which counts a vector attribute at 4 bytes per dimension;
    // the limit check above keeps the number rule, as DynamoDB's does. On a
    // table without vector indexes the two are the same figure, because a
    // number is sized by its significant digits and normalising does not change
    // those.
    let mut vector_defs = super::vector_index::parse_vector_defs(&meta)?;
    let mut size = types::billed_item_size(&request.item, &vector_defs);

    // Extract key values
    // TODO: validation must precede this call -- if reaching this line, caller has already validated keys.
    let (pk, sk) = helpers::extract_key_strings(&request.item, &key_schema)?;

    // Check for unused expression attribute names/values
    let tracker = crate::expressions::TrackedExpressionAttributes::new(
        &request.expression_attribute_names,
        &request.expression_attribute_values,
    );

    // Pre-register all expression references statically so check_unused sees
    // every :value and #name, even those in short-circuited AND/OR branches.
    if let Some(ref cond_expr) = request.condition_expression
        && let Ok(parsed) =
            crate::expressions::condition::parse_text(cond_expr, generated_condition)
    {
        tracker.track_condition_expr(&parsed);
        // The operand rules added later are applied to the caller's own
        // condition here, where it is about to be evaluated, whatever the
        // table holds (see `validate_operand_rules`).
        if !generated_condition {
            crate::expressions::condition::validate_operand_rules(
                cond_expr,
                &parsed,
                &request.expression_attribute_names,
                &request.expression_attribute_values,
            )
            .map_err(|e| {
                DynoxideError::EnvelopedValidation(format!("Invalid ConditionExpression: {e}"))
            })?;
        }
    }

    // Wrap the condition check, base write and the GSI/LSI index fan-out in a
    // single transaction so a mid-fan-out failure rolls the whole write back,
    // leaving no torn index. The transaction is unconditional (not just for
    // ConditionExpression) because the atomicity guarantee applies to every
    // single-item write.
    let (old_item, gsi_units, lsi_units, vector_bytes) =
        helpers::with_write_transaction(storage, async {
            let changed = match pinned {
                Some(pinned) => {
                    check_pinned_table(storage, &meta, pinned).await?;
                    None
                }
                None => helpers::changed_table_in_write(storage, &meta).await?,
            };
            if let Some(current) = changed {
                helpers::validate_item_keys(&request.item, &key_schema, &current)?;
                vector_defs = super::vector_index::parse_vector_defs(&current)?;
                size = types::billed_item_size(&request.item, &vector_defs);
                meta = current;
            }
            // Evaluate ConditionExpression against existing item (if any)
            let old_json = if request.condition_expression.is_some() {
                let existing_json = storage.get_item(meta.data_table(), &pk, &sk).await?;
                let existing_item: HashMap<String, AttributeValue> = existing_json
                    .as_ref()
                    .and_then(|j| serde_json::from_str(j).ok())
                    .unwrap_or_default();

                if let Some(ref cond_expr) = request.condition_expression {
                    let parsed =
                        crate::expressions::condition::parse_text(cond_expr, generated_condition)
                            .map_err(DynoxideError::ValidationException)?;
                    let result =
                        crate::expressions::condition::evaluate(&parsed, &existing_item, &tracker)
                            .map_err(DynoxideError::ValidationException)?;
                    if !result {
                        let return_item =
                            if request.return_values_on_condition_check_failure.as_deref()
                                == Some("ALL_OLD")
                                && !existing_item.is_empty()
                            {
                                Some(existing_item.clone())
                            } else {
                                None
                            };
                        return Err(DynoxideError::ConditionalCheckFailedException(
                            "The conditional request failed".to_string(),
                            return_item,
                        ));
                    }
                }
                existing_json
            } else {
                None
            };

            // Check for unused expression attribute names/values
            tracker.check_unused()?;

            // Three limits DynamoDB was captured holding a PutItem to in
            // eu-west-2 on 2026-11-29, each on a request with nothing else
            // wrong. Where they sit among a request's other faults was not
            // captured, so they are checked here, last: a request with
            // another fault as well, a failing condition included, gets the
            // answer it always got. Nothing has been written yet.
            //
            // An attribute name of 65,536 bytes or more is refused inside the
            // envelope, where one of 65,535 is stored (a top-level attribute
            // of the item). A length is to hand for every name, so this costs
            // a comparison each.
            if request
                .item
                .keys()
                .any(|name| name.len() > crate::validation::MAX_ATTRIBUTE_NAME_BYTES)
            {
                return Err(DynoxideError::EnvelopedValidation(
                    crate::validation::ATTRIBUTE_NAME_TOO_LARGE.to_string(),
                ));
            }
            // The item's entries in the table's local secondary indexes count
            // towards its 400KB (one ALL-projected index).
            if helpers::over_limit_with_local_index_entries(
                &request.item,
                item_size,
                &meta,
                &key_schema,
            )? {
                return Err(DynoxideError::ValidationException(
                    "Item size has exceeded the maximum allowed size".to_string(),
                ));
            }
            // A secondary index key value is held to the size of a key
            // (captured on BatchWriteItem and UpdateItem; PutItem follows).
            helpers::refuse_oversized_index_keys(&request.item, &meta, &key_schema, None)?;

            // Serialize item
            let item_json = serde_json::to_string(&request.item)
                .map_err(|e| DynoxideError::InternalServerError(e.to_string()))?;

            // Store item (returns old item if it existed)
            // If we already fetched old_json for condition check, use put_item but ignore its return
            let old_json = if old_json.is_some() {
                storage
                    .put_item(meta.data_table(), &pk, &sk, &item_json, size)
                    .await?;
                old_json
            } else {
                storage
                    .put_item(meta.data_table(), &pk, &sk, &item_json, size)
                    .await?
            };

            // The displaced item, parsed once here for the index capacity delta and
            // reused for the stream record below.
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

            // Maintain GSI tables (inside the transaction)
            let gsi_units =
                super::gsi::maintain_gsis_after_write(storage, &meta, &target, &request.item)
                    .await?;

            // Maintain LSI tables (inside the transaction)
            let lsi_units =
                super::lsi::maintain_lsis_after_write(storage, &meta, &target, &request.item)
                    .await?;

            // Maintain vector index shadow tables (inside the transaction)
            let vector_bytes = super::vector_index::maintain_vector_indexes_after_write(
                storage,
                &meta,
                &target,
                &request.item,
            )
            .await?;

            // Record stream event (inside the transaction)
            crate::streams::record_stream_event(
                storage,
                &meta,
                old_item.as_ref(),
                Some(&request.item),
            )
            .await?;

            Ok((old_item, gsi_units, lsi_units, vector_bytes))
        })
        .await?;

    // Handle ReturnValues
    let return_old = request
        .return_values
        .as_deref()
        .unwrap_or("NONE")
        .eq_ignore_ascii_case("ALL_OLD");

    let attributes = if return_old { old_item.clone() } else { None };

    // Build item collection metrics (only for tables with LSIs)
    let pk_value = request.item.get(&key_schema.partition_key).cloned();
    let item_collection_metrics = helpers::build_item_collection_metrics(
        storage,
        &meta,
        &pk,
        &key_schema.partition_key,
        pk_value
            .as_ref()
            .unwrap_or(&AttributeValue::S(String::new())),
        &request.return_item_collection_metrics,
    )
    .await?;

    let consumed_capacity = types::consumed_capacity_with_vector_indexes(
        &request.table_name,
        types::table_write_capacity_units(
            old_item
                .as_ref()
                .map(|old| types::billed_item_size(old, &vector_defs)),
            Some(size),
        ),
        &gsi_units,
        &lsi_units,
        &vector_bytes,
        &request.return_consumed_capacity,
    );

    Ok(PutItemResponse {
        attributes,
        consumed_capacity,
        item_collection_metrics,
    })
}

#[cfg(test)]
mod tests {
    use crate::actions::{create_table, put_item};
    use crate::storage::Storage;
    use crate::storage_backend::StorageBackend;

    #[test]
    fn empty_table_name_short_circuits_before_return_values() {
        // eu-west-2: an empty TableName is reported alone, before the invalid
        // ReturnValues enum.
        let err = serde_json::from_value::<super::PutItemRequest>(serde_json::json!({
            "TableName": "",
            "ReturnValues": "INVALID",
            "Item": {}
        }))
        .unwrap_err()
        .to_string();
        assert!(err.contains("1 validation error detected"), "got: {err}");
        assert!(err.to_lowercase().contains("tablename"), "got: {err}");
        assert!(!err.to_lowercase().contains("returnvalues"), "got: {err}");
    }

    #[test]
    fn valid_table_name_aggregates_all_invalid_enums() {
        // With a valid table name, PutItem aggregates every invalid Return* enum
        // (unlike UpdateItem, which stops at the first).
        let err = serde_json::from_value::<super::PutItemRequest>(serde_json::json!({
            "TableName": "_conformance_valid_table_name",
            "Item": {"pk": {"S": "test"}},
            "ReturnConsumedCapacity": "INVALID",
            "ReturnItemCollectionMetrics": "INVALID",
            "ReturnValues": "INVALID"
        }))
        .unwrap_err()
        .to_string();
        assert!(err.contains("3 validation errors detected"), "got: {err}");
        assert!(
            err.to_lowercase().contains("returnconsumedcapacity"),
            "got: {err}"
        );
        assert!(
            err.to_lowercase().contains("returnitemcollectionmetrics"),
            "got: {err}"
        );
        // ReturnValues in the generic form, which names neither the value nor
        // the member (captured 2026-10-08).
        assert!(
            err.contains("[ALL_OLD, UPDATED_OLD, ALL_NEW, UPDATE_NEW, NONE]"),
            "got: {err}"
        );
    }

    #[test]
    fn deserialiser_constraint_error_carries_exactly_one_envelope() {
        // Constraint errors raised during deserialisation envelope themselves;
        // they never reach the execute boundary, so no second envelope appears.
        let err = serde_json::from_value::<super::PutItemRequest>(serde_json::json!({
            "TableName": "Tbl",
            "Item": {"pk": {"S": "test"}},
            "ReturnValues": "INVALID"
        }))
        .unwrap_err()
        .to_string();
        assert_eq!(
            err.matches("validation error detected").count(),
            1,
            "expected exactly one envelope, got: {err}"
        );
    }

    /// A single-item write and its GSI fan-out succeed or fail as one unit:
    /// when a later GSI write fails mid-fan-out, the base write and the GSI
    /// entry already written earlier in the same transaction both roll back.
    #[test]
    fn put_item_rolls_back_base_write_when_gsi_fan_out_fails() {
        let storage = Storage::memory().unwrap();

        let create = serde_json::from_value(serde_json::json!({
            "TableName": "Orders",
            "BillingMode": "PAY_PER_REQUEST",
            "KeySchema": [
                {"AttributeName": "UserId", "KeyType": "HASH"},
                {"AttributeName": "Timestamp", "KeyType": "RANGE"}
            ],
            "AttributeDefinitions": [
                {"AttributeName": "UserId", "AttributeType": "S"},
                {"AttributeName": "Timestamp", "AttributeType": "S"},
                {"AttributeName": "Status", "AttributeType": "S"},
                {"AttributeName": "Priority", "AttributeType": "S"}
            ],
            "GlobalSecondaryIndexes": [
                {
                    "IndexName": "StatusIndex",
                    "KeySchema": [{"AttributeName": "Status", "KeyType": "HASH"}],
                    "Projection": {"ProjectionType": "ALL"}
                },
                {
                    "IndexName": "PriorityIndex",
                    "KeySchema": [{"AttributeName": "Priority", "KeyType": "HASH"}],
                    "Projection": {"ProjectionType": "ALL"}
                }
            ]
        }))
        .unwrap();
        pollster::block_on(create_table::execute(&storage, create)).unwrap();

        // Inject a fan-out failure: drop the second GSI's physical table while
        // its metadata stays. The fan-out maintains StatusIndex first (which
        // succeeds inside the transaction), then hits the now-missing
        // PriorityIndex table and errors.
        let meta = storage.get_table_metadata("Orders").unwrap().unwrap();
        storage
            .drop_gsi_table(
                &meta
                    .index_table(crate::storage_backend::IndexKind::Gsi, "PriorityIndex")
                    .unwrap(),
            )
            .unwrap();

        let put = serde_json::from_value(serde_json::json!({
            "TableName": "Orders",
            "Item": {
                "UserId": {"S": "user1"},
                "Timestamp": {"S": "2024-01-01"},
                "Status": {"S": "SHIPPED"},
                "Priority": {"S": "HIGH"}
            }
        }))
        .unwrap();
        let res = pollster::block_on(put_item::execute(&storage, put));
        assert!(
            res.is_err(),
            "a mid-fan-out failure must surface as an error"
        );

        // The base write must roll back entirely.
        let count = pollster::block_on(<Storage as StorageBackend>::count_items(
            &storage,
            meta.data_table(),
        ))
        .unwrap();
        assert_eq!(count, 0, "base write must roll back when fan-out fails");

        // The first GSI's entry, written before the failure, must roll back too
        // (no torn index).
        let g1 = pollster::block_on(<Storage as StorageBackend>::query_gsi_items(
            &storage,
            &meta
                .index_table(crate::storage_backend::IndexKind::Gsi, "StatusIndex")
                .unwrap(),
            "SHIPPED",
            &Default::default(),
        ))
        .unwrap();
        assert!(
            g1.is_empty(),
            "first GSI entry must roll back with the base write"
        );
    }
}
