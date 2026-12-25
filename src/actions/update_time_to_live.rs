use crate::actions::helpers;
use crate::actions::setting_changes::{self, SettingChanges};
use crate::errors::{DynoxideError, Result};
use crate::storage_backend::StorageBackend;
use serde::{Deserialize, Serialize};

#[derive(Debug, Default)]
pub struct UpdateTimeToLiveRequest {
    pub table_name: String,
    pub time_to_live_specification: TimeToLiveSpecification,
}

/// The request as it is read from a body, with the specification and its
/// members optional so that one left out can be named in the refusal.
#[derive(Deserialize)]
struct UpdateTimeToLiveRequestRaw {
    #[serde(rename = "TableName")]
    table_name: String,
    #[serde(rename = "TimeToLiveSpecification", default)]
    time_to_live_specification: Option<TimeToLiveSpecificationRaw>,
}

#[derive(Deserialize)]
struct TimeToLiveSpecificationRaw {
    #[serde(rename = "AttributeName", default)]
    attribute_name: Option<String>,
    #[serde(rename = "Enabled", default)]
    enabled: Option<bool>,
}

impl<'de> Deserialize<'de> for UpdateTimeToLiveRequest {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let raw = UpdateTimeToLiveRequestRaw::deserialize(deserializer)?;
        // A specification left out, or a member of it left out or null, is
        // refused ahead of the table lookup, each member named in one
        // message, `attributeName` first (eu-west-2 and us-west-2, 30 November
        // 2026).
        let missing = |member: &str| {
            format!(
                "Value null at '{member}' failed to satisfy constraint: Member must not be null"
            )
        };
        let faults = match &raw.time_to_live_specification {
            None => vec![missing("timeToLiveSpecification")],
            Some(spec) => [
                (spec.attribute_name.is_none())
                    .then(|| missing("timeToLiveSpecification.attributeName")),
                (spec.enabled.is_none()).then(|| missing("timeToLiveSpecification.enabled")),
            ]
            .into_iter()
            .flatten()
            .collect(),
        };
        let (Some(spec), true) = (raw.time_to_live_specification, faults.is_empty()) else {
            return Err(serde::de::Error::custom(format!(
                "VALIDATION:{} validation error{} detected: {}",
                faults.len(),
                if faults.len() == 1 { "" } else { "s" },
                faults.join("; ")
            )));
        };
        Ok(UpdateTimeToLiveRequest {
            table_name: raw.table_name,
            time_to_live_specification: TimeToLiveSpecification {
                attribute_name: spec.attribute_name.unwrap_or_default(),
                enabled: spec.enabled.unwrap_or_default(),
            },
        })
    }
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

    // Nor can it be longer than 255, counted in UTF-16 units as a table
    // name's length is, and the refusal echoes it. The length is checked
    // before the table is looked up and before what the table's time to live
    // is set to: DynamoDB refused a name of 256 ASCII characters in the same
    // words for a table that doesn't exist, one whose time to live is off and
    // one whose time to live is on another attribute, with `Enabled` true and
    // false (eu-west-2 and us-west-2, 30 November 2026).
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

    // A call has to change the setting. These refusals were answered in the
    // same words straight after the enable and once DescribeTimeToLive had
    // reported it ENABLED (eu-west-2 and us-west-2, 30 November 2026), so
    // they come ahead of the wait between changes, and a refused call starts
    // no wait:
    // - while time to live is on, any call naming another attribute, an
    //   enable or a disable, is refused with the attribute it is on named;
    // - an enable of the attribute it is on is refused as already enabled;
    // - a disable while it is off is refused as already disabled, whatever
    //   attribute it names.
    let enabled = request.time_to_live_specification.enabled;
    refuse_no_change(&meta, attribute_name, enabled)?;

    // What is left turns time to live on or off, so every accepted call is a
    // change, and starts the wait.
    let attr_name = enabled.then_some(attribute_name.as_str());
    helpers::with_write_transaction(storage, async {
        // After a change is accepted, a call that would turn time to live on
        // or off again is refused until the wait is over. A disable sent
        // straight after the enable was refused with this message
        // (eu-west-2 and us-west-2, 30 November 2026), and so was one sent
        // after the enable had been described as ENABLED (eu-west-2,
        // 29 November 2026), so describing the table doesn't end the wait.
        //
        // From DynamoDB's API reference for UpdateTimeToLive, not captured:
        // the wait is an hour, and "any additional UpdateTimeToLive calls for
        // the same table" inside it are refused, which is why an enable after
        // a disable is refused too. The reference says a change takes "up to
        // one hour", so the fixed hour kept here is an upper bound. What a
        // change after the wait answers wasn't captured.
        //
        // The wait is one of the transient states strict timing stands for,
        // so it applies only with strict timing on. With it off every change
        // is taken at once, as it was before the wait, and still recorded.
        //
        // The record is read inside the write transaction, so that a second
        // process on the same file can't read it between this one's read and
        // its write and lose a change's time. The row is read again there
        // too, and the call checked against it, for the same reason.
        let meta = helpers::require_current_table(storage, &request.table_name).await?;
        refuse_no_change(&meta, attribute_name, enabled)?;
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
        changes.record_time_to_live_change(now);
        changes.store(storage, &request.table_name).await?;
        Ok(())
    })
    .await?;

    Ok(UpdateTimeToLiveResponse {
        time_to_live_specification: request.time_to_live_specification,
    })
}

/// Refuse a call that would leave time to live as `meta` has it (see the
/// first call in [`execute`]).
fn refuse_no_change(
    meta: &crate::storage::TableMetadata,
    attribute_name: &str,
    enabled: bool,
) -> Result<()> {
    let enabled_on = meta
        .ttl_enabled
        .then(|| meta.ttl_attribute.as_deref().unwrap_or(attribute_name));
    match enabled_on {
        Some(current) if current != attribute_name => {
            Err(DynoxideError::ValidationException(format!(
                "TimeToLive is active on a different AttributeName: current AttributeName is \
                 {current}"
            )))
        }
        Some(_) if enabled => Err(DynoxideError::ValidationException(
            "TimeToLive is already enabled".to_string(),
        )),
        None if !enabled => Err(DynoxideError::ValidationException(
            "TimeToLive is already disabled".to_string(),
        )),
        _ => Ok(()),
    }
}
