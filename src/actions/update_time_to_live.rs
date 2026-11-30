use crate::errors::{DynoxideError, Result};
use crate::storage_backend::StorageBackend;
use serde::{Deserialize, Serialize};

#[derive(Debug, Default, Deserialize)]
pub struct UpdateTimeToLiveRequest {
    #[serde(rename = "TableName")]
    pub table_name: String,
    #[serde(rename = "TimeToLiveSpecification")]
    pub time_to_live_specification: TimeToLiveSpecification,
}

#[derive(Debug, Default, Deserialize, Serialize, Clone)]
pub struct TimeToLiveSpecification {
    #[serde(rename = "AttributeName")]
    pub attribute_name: String,
    #[serde(rename = "Enabled")]
    pub enabled: bool,
}

#[derive(Debug, Default, Serialize)]
pub struct UpdateTimeToLiveResponse {
    #[serde(rename = "TimeToLiveSpecification")]
    pub time_to_live_specification: TimeToLiveSpecification,
}

/// The longest attribute name time to live can be enabled on.
const MAX_ATTRIBUTE_NAME_LENGTH: usize = 255;

pub async fn execute<S: StorageBackend>(
    storage: &S,
    request: UpdateTimeToLiveRequest,
) -> Result<UpdateTimeToLiveResponse> {
    // A table named by its ARN is worked on by its bare name from here.
    let mut request = request;
    crate::table_arn::resolve(&mut request.table_name, crate::table_arn::Plane::Control)?;
    // Validate table name format before checking existence (DynamoDB validates
    // input first): the length in UTF-16 units, from 3, then the pattern.
    crate::validation::validate_control_table_name(&request.table_name)?;

    // Validate attribute name is not empty
    if request.time_to_live_specification.attribute_name.is_empty() {
        return Err(DynoxideError::ValidationException(
            "1 validation error detected: Value '' at 'timeToLiveSpecification.attributeName' failed to satisfy constraint: Member must have length greater than or equal to 1".to_string(),
        ));
    }

    // Nor can it be longer than 255, counted as a table name's length is, and
    // the refusal echoes it (eu-west-2, 29 November 2026).
    let attribute_name = &request.time_to_live_specification.attribute_name;
    if crate::validation::length_in_utf16_units(attribute_name) > MAX_ATTRIBUTE_NAME_LENGTH {
        return Err(DynoxideError::ValidationException(format!(
            "1 validation error detected: Value '{attribute_name}' at \
             'timeToLiveSpecification.attributeName' failed to satisfy constraint: Member must \
             have length less than or equal to {MAX_ATTRIBUTE_NAME_LENGTH}"
        )));
    }

    // Verify table exists. With strict timing on, the request is served as on
    // an active table, so a table still being created is not reported
    // CREATING again.
    crate::actions::pending_changes::served(&request.table_name);
    let meta = storage
        .get_table_metadata(&request.table_name)
        .await?
        .ok_or_else(|| {
            DynoxideError::ResourceNotFoundException(format!(
                "Requested resource not found: Table: {} not found",
                request.table_name
            ))
        })?;

    // Time to live can't be enabled on a second attribute while it is enabled
    // on another, and the refusal names the one it is on (eu-west-2,
    // 29 November 2026).
    if request.time_to_live_specification.enabled
        && meta.ttl_enabled
        && let Some(ref existing_attr) = meta.ttl_attribute
        && existing_attr != &request.time_to_live_specification.attribute_name
    {
        return Err(DynoxideError::ValidationException(format!(
            "TimeToLive is active on a different AttributeName: current AttributeName is \
             {existing_attr}"
        )));
    }

    let attr_name = if request.time_to_live_specification.enabled {
        Some(request.time_to_live_specification.attribute_name.as_str())
    } else {
        None
    };

    storage
        .update_ttl_config(
            &request.table_name,
            attr_name,
            request.time_to_live_specification.enabled,
        )
        .await?;

    Ok(UpdateTimeToLiveResponse {
        time_to_live_specification: request.time_to_live_specification,
    })
}
