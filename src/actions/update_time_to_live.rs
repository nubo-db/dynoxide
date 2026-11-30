use crate::actions::helpers;
use crate::actions::setting_changes::{self, SettingChanges};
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

    // Nor can the name be longer than 255, counted in UTF-16 units as a table
    // name's length is, and the refusal echoes it. DynamoDB refused a name of
    // 256 ASCII characters on a table whose time to live was off (eu-west-2,
    // 29 November 2026). Where a request has this fault and one of the two
    // checked above, a missing table or another attribute already in use,
    // DynamoDB's choice between them wasn't captured, and the earlier fault
    // is the one reported, as it was before the length was checked at all.
    let attribute_name = &request.time_to_live_specification.attribute_name;
    if crate::validation::length_in_utf16_units(attribute_name) > MAX_ATTRIBUTE_NAME_LENGTH {
        return Err(DynoxideError::ValidationException(format!(
            "1 validation error detected: Value '{attribute_name}' at \
             'timeToLiveSpecification.attributeName' failed to satisfy constraint: Member must \
             have length less than or equal to {MAX_ATTRIBUTE_NAME_LENGTH}"
        )));
    }

    let enabled = request.time_to_live_specification.enabled;
    let attr_name = enabled.then_some(request.time_to_live_specification.attribute_name.as_str());

    // A call that turns time to live on or off is a change, and starts the
    // wait. One that leaves it as it is, such as a disable where it is
    // already off, starts none.
    let changes_setting = meta.ttl_enabled != enabled;
    helpers::with_write_transaction(storage, async {
        // After a change is accepted, every call for the table is refused
        // until the wait is over, whether or not it would change anything.
        //
        // Captured: a disable sent after the enable had been described as
        // ENABLED was refused with this message (eu-west-2, 29 November
        // 2026), so describing the table doesn't end the wait.
        //
        // From DynamoDB's API reference for UpdateTimeToLive, not captured:
        // the wait is an hour, and "any additional UpdateTimeToLive calls for
        // the same table" inside it are refused, which is why a repeat of
        // the enable, a second disable and an enable after a disable are
        // refused too. The reference says a change takes "up to one hour", so
        // the fixed hour kept here is an upper bound.
        //
        // A call that changes nothing when no change was accepted in the last
        // hour is accepted, as it always was. Whether this refusal or the one
        // for the name's length comes first wasn't captured.
        //
        // The wait is one of the transient states strict timing stands for,
        // so it applies only with strict timing on. With it off every change
        // is taken at once, as it was before the wait, and still recorded.
        //
        // The record is read inside the write transaction, so that a second
        // process on the same file can't read it between this one's read and
        // its write and lose a change's time.
        let mut changes = SettingChanges::load(storage, &meta).await?;
        let now = setting_changes::now(storage);
        if crate::actions::pending_changes::strict_timing()
            && changes.time_to_live_change_in_progress(now)
        {
            return Err(DynoxideError::ValidationException(
                "Time to live has been modified multiple times within a fixed interval".to_string(),
            ));
        }
        storage
            .update_ttl_config(&request.table_name, attr_name, enabled)
            .await?;
        if changes_setting {
            changes.record_time_to_live_change(now);
            changes.store(storage, &request.table_name).await?;
        }
        Ok(())
    })
    .await?;

    Ok(UpdateTimeToLiveResponse {
        time_to_live_specification: request.time_to_live_specification,
    })
}
