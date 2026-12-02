use crate::actions::create_table::StreamSpecification;
use crate::actions::setting_changes::{
    self, SettingChanges, TABLE_CLASS_CHANGES_ALLOWED, TABLE_CLASS_WINDOW_DAYS,
};
use crate::actions::vector_lifecycle::{VectorIndexLifecycle, VectorIndexPhases};
use crate::actions::{TableDescription, build_table_description};
use crate::actions::{gsi, helpers, pending_changes};
use crate::errors::{DynoxideError, Result};
use crate::storage_backend::{DataTable, IndexKind, IndexTable, StorageBackend};
use crate::streams;
use crate::types::{
    AttributeDefinition, GlobalSecondaryIndex, Item, KeySchemaElement, Projection, VectorIndex,
};
use crate::validation;
use serde::{Deserialize, Serialize};

/// Internal raw deserialization struct.
#[derive(Debug, Default, Deserialize)]
struct UpdateTableRequestRaw {
    #[serde(rename = "TableName", default)]
    table_name: Option<String>,

    #[serde(rename = "AttributeDefinitions", default)]
    attribute_definitions: Option<Vec<AttributeDefinition>>,

    #[serde(rename = "GlobalSecondaryIndexUpdates", default)]
    global_secondary_index_updates: Option<Vec<GlobalSecondaryIndexUpdate>>,

    // Raw JSON so the create action's Dimensions can be normalised (fractional
    // values truncate, over-range values clamp) before the typed parse, the
    // same as the CreateTable path.
    #[serde(rename = "VectorIndexUpdates", default)]
    vector_index_updates: Option<serde_json::Value>,

    #[serde(rename = "StreamSpecification", default)]
    stream_specification: Option<StreamSpecification>,

    #[serde(rename = "DeletionProtectionEnabled", default)]
    deletion_protection_enabled: Option<bool>,

    #[serde(rename = "ProvisionedThroughput", default)]
    provisioned_throughput: Option<serde_json::Value>,

    #[serde(rename = "BillingMode", default)]
    billing_mode: Option<String>,

    #[serde(rename = "TableClass", default)]
    table_class: Option<String>,

    #[serde(rename = "OnDemandThroughput", default)]
    on_demand_throughput: Option<crate::types::OnDemandThroughput>,
}

#[derive(Debug, Default)]
pub struct UpdateTableRequest {
    pub table_name: String,
    pub attribute_definitions: Option<Vec<AttributeDefinition>>,
    pub global_secondary_index_updates: Option<Vec<GlobalSecondaryIndexUpdate>>,
    pub vector_index_updates: Option<Vec<VectorIndexUpdate>>,
    pub stream_specification: Option<StreamSpecification>,
    pub deletion_protection_enabled: Option<bool>,
    pub provisioned_throughput: Option<serde_json::Value>,
    pub billing_mode: Option<String>,
    pub table_class: Option<String>,
    pub on_demand_throughput: Option<crate::types::OnDemandThroughput>,
}

impl<'de> serde::Deserialize<'de> for UpdateTableRequest {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let mut raw = UpdateTableRequestRaw::deserialize(deserializer)?;
        if let Some(throughput) = raw.provisioned_throughput.as_mut() {
            crate::number_tokens::read_units_in(throughput)?;
        }

        // Phase 1: Check TableName missing
        let Some(table_name) = raw.table_name.take() else {
            return Err(serde::de::Error::custom(
                "VALIDATION:The parameter 'TableName' is required but was not present in the request",
            ));
        };

        // Phase 2: the table name's length in UTF-16 units, then its pattern,
        // both listed in the envelope; an empty name gets a bare sentence.
        if let Some(msg) = crate::validation::control_table_name_rejection(&table_name) {
            return Err(serde::de::Error::custom(format!("VALIDATION:{msg}")));
        }

        // Request-model constraint errors for the raw vector create actions,
        // enveloped like CreateTable's collectors rather than surfacing raw
        // serde errors. Real DynamoDB reports one envelope across index
        // families, GSI entries before vector entries (captured eu-west-2 and
        // us-east-1, 2026-08-12), so the GSI Update-action errors join in
        // front here. The top-level ProvisionedThroughput family stays in the
        // operation-layer envelope in validate_update_request, so a request
        // invalid there and here gets this envelope alone; whether real
        // DynamoDB folds that family in too is uncaptured.
        if let Some(ref vix_val) = raw.vector_index_updates {
            let mut vix_errors = Vec::new();
            collect_vix_update_errors(vix_val, &mut vix_errors);
            if !vix_errors.is_empty() {
                let mut errors = Vec::new();
                if let Some(ref gsi_updates) = raw.global_secondary_index_updates {
                    collect_gsi_update_errors(gsi_updates, &mut errors);
                }
                errors.append(&mut vix_errors);
                errors.truncate(10);
                let msg = format!(
                    "{} validation error{} detected: {}",
                    errors.len(),
                    if errors.len() == 1 { "" } else { "s" },
                    errors.join("; ")
                );
                return Err(serde::de::Error::custom(format!("VALIDATION:{}", msg)));
            }
        }

        let vector_index_updates = raw
            .vector_index_updates
            .as_ref()
            .map(parse_vector_index_updates)
            .transpose()
            .map_err(serde::de::Error::custom)?;

        Ok(UpdateTableRequest {
            table_name,
            attribute_definitions: raw.attribute_definitions,
            global_secondary_index_updates: raw.global_secondary_index_updates,
            vector_index_updates,
            stream_specification: raw.stream_specification,
            deletion_protection_enabled: raw.deletion_protection_enabled,
            provisioned_throughput: raw.provisioned_throughput,
            billing_mode: raw.billing_mode,
            table_class: raw.table_class,
            on_demand_throughput: raw.on_demand_throughput,
        })
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct GlobalSecondaryIndexUpdate {
    #[serde(rename = "Update", default)]
    pub update: Option<UpdateGsiAction>,

    #[serde(rename = "Create", default)]
    pub create: Option<CreateGsiAction>,

    #[serde(rename = "Delete", default)]
    pub delete: Option<DeleteGsiAction>,
}

#[derive(Debug, Default, Deserialize)]
pub struct UpdateGsiAction {
    #[serde(rename = "IndexName")]
    pub index_name: String,

    #[serde(rename = "ProvisionedThroughput", default)]
    pub provisioned_throughput: Option<crate::types::ProvisionedThroughput>,
}

#[derive(Debug, Default, Deserialize)]
pub struct CreateGsiAction {
    #[serde(rename = "IndexName")]
    pub index_name: String,

    #[serde(rename = "KeySchema")]
    pub key_schema: Vec<KeySchemaElement>,

    #[serde(rename = "Projection")]
    pub projection: Projection,

    /// The new index's own throughput. Required when the table is
    /// provisioned and refused when it is on demand.
    #[serde(rename = "ProvisionedThroughput", default)]
    pub provisioned_throughput: Option<crate::types::ProvisionedThroughput>,
}

impl CreateGsiAction {
    /// The index definition this action stores.
    ///
    /// The throughput is stored only when it names both units. Every table
    /// that has throughput of its own refuses a create that names one unit or
    /// neither before this is asked. A table an earlier release created with
    /// neither a billing mode nor throughput, as DynamoDB never did, takes
    /// such a create, and the index is then stored without throughput, as it
    /// was before indexes kept theirs, where a half-filled pair would be
    /// described as one unit beside a zero.
    fn definition(&self) -> GlobalSecondaryIndex {
        GlobalSecondaryIndex {
            index_name: self.index_name.clone(),
            key_schema: self.key_schema.clone(),
            projection: self.projection.clone(),
            provisioned_throughput: self
                .provisioned_throughput
                .clone()
                .filter(|pt| pt.read_capacity_units.is_some() && pt.write_capacity_units.is_some()),
        }
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct DeleteGsiAction {
    #[serde(rename = "IndexName")]
    pub index_name: String,
}

/// One `VectorIndexUpdates` entry, modelled on [`GlobalSecondaryIndexUpdate`].
/// Only Create and Delete actions exist: a vector index's configuration is
/// immutable, so there is no Update action (captured from real DynamoDB,
/// eu-west-2, 2026-08-11).
#[derive(Debug, Default)]
pub struct VectorIndexUpdate {
    /// The create action carries a full vector index definition, the same
    /// shape as a CreateTable `VectorIndexes` entry.
    pub create: Option<VectorIndex>,
    pub delete: Option<DeleteVectorIndexAction>,
}

#[derive(Debug, Default, Deserialize)]
pub struct DeleteVectorIndexAction {
    #[serde(rename = "IndexName")]
    pub index_name: String,
}

/// Request-model constraint errors for `VectorIndexUpdates` create actions,
/// mirroring CreateTable's `collect_vix_errors` with this operation's field
/// paths: `vectorIndexUpdates.N.member.create.<field>` (captured from real
/// DynamoDB, eu-west-2 and us-east-1, 2026-08-12).
fn collect_vix_update_errors(val: &serde_json::Value, errors: &mut Vec<String>) {
    let Some(arr) = val.as_array() else {
        return;
    };
    for (i, elem) in arr.iter().enumerate().take(10) {
        let Some(obj) = elem.as_object() else {
            continue;
        };
        if let Some(create) = obj.get("Create").and_then(|v| v.as_object()) {
            crate::actions::create_table::collect_vix_obj_errors(
                create,
                &format!("vectorIndexUpdates.{}.member.create", i + 1),
                errors,
            );
        }
    }
}

/// Run the `VectorIndexUpdates` request-model constraints and format the
/// envelope, for a caller that does not arrive through the raw request's
/// `Deserialize`. Feed it the canonical wire spelling; see the CreateTable
/// sibling for why.
#[cfg(feature = "mcp-server")]
pub(crate) fn vector_index_updates_request_model_error(val: &serde_json::Value) -> Option<String> {
    let mut errors = Vec::new();
    collect_vix_update_errors(val, &mut errors);
    errors.truncate(10);
    if errors.is_empty() {
        return None;
    }
    Some(format!(
        "{} validation error{} detected: {}",
        errors.len(),
        if errors.len() == 1 { "" } else { "s" },
        errors.join("; ")
    ))
}

/// Parse the raw `VectorIndexUpdates` JSON into typed updates, normalising
/// each create action's `Dimensions` the way the CreateTable path does so a
/// fractional or over-range value cannot fail the typed `u32` parse.
///
/// Shared with the MCP surface, so an agent's update is parsed by the same code
/// as a wire client's and the two cannot disagree about what a create action
/// accepts.
pub(crate) fn parse_vector_index_updates(
    val: &serde_json::Value,
) -> std::result::Result<Vec<VectorIndexUpdate>, String> {
    let arr = val
        .as_array()
        .ok_or_else(|| "Unexpected field type".to_string())?;
    let mut out = Vec::with_capacity(arr.len());
    for elem in arr {
        let obj = elem
            .as_object()
            .ok_or_else(|| "Unexpected value type in payload".to_string())?;
        let mut update = VectorIndexUpdate::default();
        // Wire member names are case sensitive, and every guard around this
        // parser keys on the wire spelling: the request-model collector and the
        // pre-deserialisation type checks both read `Create` and `Delete`. A
        // second spelling accepted here would reach neither, so a lowercase
        // action would apply with nothing validating it. A caller that speaks
        // another casing canonicalises before calling in.
        if let Some(create) = obj.get("Create").filter(|v| !v.is_null()) {
            let mut create = create.clone();
            if let Some(create_obj) = create.as_object_mut() {
                crate::actions::create_table::normalise_vix_dimensions_obj(create_obj);
            }
            update.create = Some(serde_json::from_value(create).map_err(|e| e.to_string())?);
        }
        if let Some(delete) = obj.get("Delete").filter(|v| !v.is_null()) {
            update.delete =
                Some(serde_json::from_value(delete.clone()).map_err(|e| e.to_string())?);
        }
        out.push(update);
    }
    Ok(out)
}

#[derive(Debug, Default, Serialize)]
pub struct UpdateTableResponse {
    #[serde(rename = "TableDescription")]
    pub table_description: TableDescription,
}

/// The online-index limit's message, shared by the per-call and per-table arms
/// because DynamoDB answers both with the same bytes.
const ONE_ONLINE_INDEX: &str = "Subscriber limit exceeded: Only 1 online index can be created or deleted \
     simultaneously per table";

/// DynamoDB's refusal to delete an index whose creation has not got as far as
/// backfilling. Captured for a vector index (eu-west-2, 23 August 2026), and
/// given for a global secondary index too, where the refusal was seen and its
/// words were not.
fn index_creation_is_allocating(table_name: &str, index_name: &str) -> String {
    format!(
        "Attempt to change a resource which is still in use: Index creation is in resource \
         allocation phase. Retry deletion during backfilling phase or when the index is active. \
         Table: {table_name} Index: {index_name}"
    )
}

/// The largest read or write capacity DynamoDB reads as a value at all.
const MAX_THROUGHPUT: i64 = 1_000_000_000_000;

/// How many global secondary indexes one table can hold.
const MAX_GSIS_PER_TABLE: usize = 20;

pub async fn execute<S: StorageBackend>(
    storage: &S,
    mut request: UpdateTableRequest,
    lifecycle: &VectorIndexLifecycle,
) -> Result<UpdateTableResponse> {
    // A table named by its ARN is worked on by its bare name from here, and
    // described by that name in the answer.
    crate::table_arn::resolve(&mut request.table_name, crate::table_arn::Plane::Control)?;
    // A table name read from a request body is checked as it is read; one in
    // a request built in code is checked below, before anything else.

    // An OnDemandThroughput object with no members carries no change, so
    // treat it as absent: it neither satisfies the at-least-one-change
    // guard nor produces an echo. Real DynamoDB returns InternalFailure for
    // this input (captured eu-west-2, 2026-07-24); a deterministic
    // validation error is a deliberate divergence from emulating a 500.
    if request.on_demand_throughput.as_ref().is_some_and(|odt| {
        odt.max_read_request_units.is_none() && odt.max_write_request_units.is_none()
    }) {
        request.on_demand_throughput = None;
    }

    // The table name, as the body is checked when it is read, for a request
    // built in code.
    crate::validation::validate_control_table_name(&request.table_name)?;

    // Phase 1: Validate request parameters BEFORE table existence check
    // (DynamoDB validates these first and returns ValidationException,
    // not ResourceNotFoundException)
    validate_update_request(&request)?;

    // Phase 2: Table existence check. With strict timing on, the request is
    // counted against anything pending on the table, found or not, so a
    // client that sends it again after a refusal gets through in the end. A
    // table that has been deleted and is still held as DELETING is let go
    // here and not found, as with strict timing off: what DynamoDB answers to
    // an UpdateTable of such a table was not captured.
    let found = storage.get_table_metadata(&request.table_name).await?;
    pending_changes::request_about(&request.table_name, found.as_ref());
    let meta = found.ok_or_else(|| {
        DynoxideError::ResourceNotFoundException(format!(
            "Requested resource not found: Table: {} not found",
            request.table_name
        ))
    })?;

    // A table that is still being created takes no changes (eu-west-2, 29
    // November 2026). Only with strict timing on is a table ever in that
    // state.
    if pending_changes::table_is_creating(&meta) {
        return Err(DynoxideError::ResourceInUseException(
            crate::actions::delete_table::table_is_being_created(&request.table_name),
        ));
    }

    let current_billing_mode = meta.billing_mode.as_deref().unwrap_or("PROVISIONED");

    // Parse existing vector index definitions early: the billing-mode gate
    // below and the update validation both need them.
    let mut current_vixs: Vec<VectorIndex> = meta
        .vector_index_definitions
        .as_ref()
        .map(|json| serde_json::from_str(json))
        .transpose()
        .map_err(|e| DynoxideError::InternalServerError(format!("Bad vector index JSON: {e}")))?
        .unwrap_or_default();

    // Phase 3: Post-table-existence validations

    // PAY_PER_REQUEST table + ProvisionedThroughput update is not allowed
    if current_billing_mode == "PAY_PER_REQUEST"
        && request.billing_mode.is_none()
        && request.provisioned_throughput.is_some()
    {
        return Err(DynoxideError::ValidationException(
            "One or more parameter values were invalid: \
             Neither ReadCapacityUnits nor WriteCapacityUnits can be \
             specified when BillingMode is PAY_PER_REQUEST"
                .to_string(),
        ));
    }

    // BillingMode PROVISIONED without ProvisionedThroughput
    if request.billing_mode.as_deref() == Some("PROVISIONED")
        && request.provisioned_throughput.is_none()
    {
        return Err(DynoxideError::ValidationException(
            "One or more parameter values were invalid: \
             ProvisionedThroughput must be specified when BillingMode is PROVISIONED"
                .to_string(),
        ));
    }

    // A vector-indexed table cannot leave PAY_PER_REQUEST. The check reads
    // the stored definitions, so deleting the last index and flipping in the
    // same call is still rejected. The message is the create-time gate's, as
    // eu-west-2 answered on 29 November 2026; the capture of 12 August 2026
    // recorded a string of its own for the switch ("Tables with vector
    // indexes must be in PAY_PER_REQUEST mode").
    if request.billing_mode.as_deref() == Some("PROVISIONED") && !current_vixs.is_empty() {
        return Err(DynoxideError::ValidationException(
            "One or more parameter values were invalid: Vector indexes are only \
             supported for PAY_PER_REQUEST tables"
                .to_string(),
        ));
    }

    // OnDemandThroughput is only valid when the table ends up PAY_PER_REQUEST:
    // either the request switches to it, or the table already is and the
    // request does not switch away. The gate reads the committed billing mode
    // and names the first present member, read checked first; the update
    // wording carries "the" and no full stop, unlike CreateTable's. The gate
    // fires before the bounds check when both are violated. All captured from
    // real DynamoDB (eu-west-2, 2026-07-24).
    if let Some(ref odt) = request.on_demand_throughput {
        let target_is_provisioned = match request.billing_mode.as_deref() {
            Some("PAY_PER_REQUEST") => false,
            Some(_) => true,
            None => current_billing_mode == "PROVISIONED",
        };
        let members = [
            ("MaxReadRequestUnits", odt.max_read_request_units),
            ("MaxWriteRequestUnits", odt.max_write_request_units),
        ];
        if target_is_provisioned
            && let Some((member, _)) = members.iter().find(|(_, v)| v.is_some())
        {
            return Err(DynoxideError::ValidationException(format!(
                "One or more parameter values were invalid: {member} for \
                     OnDemandThroughput cannot be specified when the table BillingMode \
                     is PROVISIONED"
            )));
        }
        // Bounds: members must be at least 1, or exactly -1, which removes
        // the ceiling. Message identical to CreateTable's.
        for (member, value) in members {
            if value.is_some_and(|v| v == 0 || v < -1) {
                return Err(DynoxideError::ValidationException(format!(
                    "One or more parameter values were invalid: Requested {member} for \
                     OnDemandThroughput for table is outside of valid range"
                )));
            }
        }
    }

    // Same read/write values check
    if let Some(ref pt) = request.provisioned_throughput
        && let Some(obj) = pt.as_object()
    {
        let new_rcu = obj
            .get("ReadCapacityUnits")
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        let new_wcu = obj
            .get("WriteCapacityUnits")
            .and_then(|v| v.as_i64())
            .unwrap_or(0);

        // Parse current provisioned throughput from metadata
        let (cur_rcu, cur_wcu) = parse_current_throughput(&meta);

        let billing_mode_unchanged = request.billing_mode.is_none()
            || (request.billing_mode.as_deref() == Some("PROVISIONED")
                && current_billing_mode == "PROVISIONED");

        if new_rcu == cur_rcu && new_wcu == cur_wcu && billing_mode_unchanged {
            return Err(DynoxideError::ValidationException(format!(
                "The provisioned throughput for the table will not change. \
                     The requested value equals the current value. \
                     Current ReadCapacityUnits provisioned for the table: {}. \
                     Requested ReadCapacityUnits: {}. \
                     Current WriteCapacityUnits provisioned for the table: {}. \
                     Requested WriteCapacityUnits: {}. \
                     Refer to the Amazon DynamoDB Developer Guide for current limits \
                     and how to request higher limits.",
                cur_rcu, new_rcu, cur_wcu, new_wcu
            )));
        }
    }

    // Refuse a stream-specification change on a backend without streams before
    // any mutation below (GSI creates, metadata writes) can land. Ordered after
    // the AWS-pinned validations above so requests real DynamoDB would reject
    // keep their pinned errors; only a request AWS would accept reaches this.
    if request.stream_specification.is_some() && !storage.supports_streams() {
        return Err(crate::storage_backend::BackendError::Unsupported {
            capability: "streams",
        }
        .into());
    }

    // Whether the table has a stream enabled, read from the store rather
    // than from the table's cached description, which doesn't see a stream
    // another process enabled or disabled.
    let stream_enabled = match request.stream_specification {
        Some(_) => storage
            .table_streams(&request.table_name)
            .await?
            .iter()
            .any(|stream| stream.is_enabled()),
        None => meta.stream_enabled,
    };

    // Enabling a stream that is already enabled is refused whatever the view
    // type, and the stream is left as it was (eu-west-2, 26 November 2026).
    // Without this the table got a new label, and with it a new stream ARN and
    // ShardId, under any consumer reading it.
    if request
        .stream_specification
        .as_ref()
        .is_some_and(|spec| spec.stream_enabled)
        && stream_enabled
    {
        return Err(stream_already_enabled(&request.table_name));
    }

    // Disabling a stream on a table that has none enabled is refused too,
    // rather than accepted as nothing to do (eu-west-2, 29 November 2026,
    // on a table that never had a stream). A table whose stream is already
    // disabled was not captured and gets the same answer, since it has no
    // stream to disable either.
    if request
        .stream_specification
        .as_ref()
        .is_some_and(|spec| !spec.stream_enabled)
        && !stream_enabled
    {
        return Err(no_stream_to_disable(&request.table_name));
    }

    // Parse existing GSI definitions
    let mut current_gsis: Vec<GlobalSecondaryIndex> = meta
        .gsi_definitions
        .as_ref()
        .map(|json| serde_json::from_str(json))
        .transpose()
        .map_err(|e| DynoxideError::InternalServerError(format!("Bad GSI JSON: {e}")))?
        .unwrap_or_default();
    let mut added_by_update_table = indexes_added_by_update_table(meta.gsi_definitions.as_deref());

    // Parse existing LSI definitions: the cross-family duplicate checks below
    // and the AttributeDefinitions reconciliation both need them.
    let lsi_defs = crate::actions::lsi::parse_lsi_defs(&meta)?;

    // One index can be created or deleted per call. The actions are counted
    // before any index is looked up, so two Deletes of indexes the table never
    // had are refused here rather than as not found (eu-west-2, 29 November
    // 2026).
    if let Some(ref updates) = request.global_secondary_index_updates {
        let online_actions: usize = updates
            .iter()
            .map(|u| usize::from(u.create.is_some()) + usize::from(u.delete.is_some()))
            .sum();
        if online_actions > 1 {
            return Err(DynoxideError::LimitExceededException(
                ONE_ONLINE_INDEX.to_string(),
            ));
        }
    }

    // The limit is per table as well as per call. While an index added by an
    // earlier UpdateTable is still being created, which here is until the
    // second DescribeTable of the table after it or the eighth other request
    // about it, no index of the table can be created or deleted. What DynamoDB was seen to answer, and what is
    // carried over from the vector family, whose answers during a create were
    // captured in eu-west-2 on 23 August 2026:
    //
    // - A second create of the index being created is a resource in use
    //   (captured for this family, eu-west-2, 29 November 2026).
    // - A create of another index gets the one-at-a-time limit. The check that
    //   asserts this got past it on DynamoDB on 29 November 2026 and failed at
    //   a later step, so the answer was seen in a run that did not pass.
    // - A delete of another index, and a delete naming an index the table
    //   does not have, get the same limit. Neither was sent to DynamoDB for
    //   this family: the vector family's answers are the model.
    // - A delete of the index being created is refused. DynamoDB was seen to
    //   refuse it while the index is in its resource allocation phase (29
    //   November 2026); its words were not recorded, so the vector family's
    //   are used. DynamoDB lets the delete through later in a build, to cancel
    //   it. The window here has no later phase, so it never does.
    //
    // Only an index the table still defines counts, so an entry for one that
    // has gone cannot refuse every later update.
    let pending = pending_changes::on_table(&meta);
    let being_created = current_gsis
        .iter()
        .map(|g| g.index_name.as_str())
        .find(|name| pending.index(name));
    if let Some(being_created) = being_created {
        for update in request.global_secondary_index_updates.iter().flatten() {
            if let Some(ref create) = update.create {
                if create.index_name == being_created {
                    // Two spaces after the full stop, as DynamoDB writes it.
                    return Err(DynoxideError::ResourceInUseException(format!(
                        "Attempt to change a resource which is still in use: Index is being \
                         created.  Table: {} Index: {}",
                        request.table_name, create.index_name
                    )));
                }
                return Err(DynoxideError::LimitExceededException(
                    ONE_ONLINE_INDEX.to_string(),
                ));
            }
            if let Some(ref delete) = update.delete {
                if delete.index_name == being_created {
                    return Err(DynoxideError::ResourceInUseException(
                        index_creation_is_allocating(&request.table_name, &delete.index_name),
                    ));
                }
                return Err(DynoxideError::LimitExceededException(
                    ONE_ONLINE_INDEX.to_string(),
                ));
            }
        }
    }

    // An Update of an index the table does not have is not found, on either
    // billing mode (eu-west-2, 29 November 2026). With a capacity above
    // 10^12 the answer is the blocked-action message every such Update got
    // before that capture. DynamoDB was not asked about the two together, so
    // the older answer is kept for that case without a capture behind it.
    if let Some(ref updates) = request.global_secondary_index_updates {
        for update in updates {
            if let Some(ref upd) = update.update
                && !current_gsis.iter().any(|g| g.index_name == upd.index_name)
            {
                let out_of_bounds = upd.provisioned_throughput.as_ref().is_some_and(|pt| {
                    [pt.read_capacity_units, pt.write_capacity_units]
                        .iter()
                        .any(|units| units.is_some_and(|u| u > MAX_THROUGHPUT))
                });
                if out_of_bounds {
                    return Err(DynoxideError::ValidationException(
                        "This operation cannot be performed with given input values. \
                         Please contact DynamoDB service team for more info: \
                         Action Blocked: IndexUpdate"
                            .to_string(),
                    ));
                }
                return Err(DynoxideError::ResourceNotFoundException(format!(
                    "Requested resource not found: Index {} for table {}",
                    upd.index_name, request.table_name
                )));
            }
        }
    }

    // Check GSI update count limit (DynamoDB allows at most 5 per request)
    if let Some(ref updates) = request.global_secondary_index_updates
        && updates.len() > 5
    {
        return Err(DynoxideError::LimitExceededException(
            "Subscriber limit exceeded: Only 1 online index can be created or \
                 deleted simultaneously per table"
                .to_string(),
        ));
    }

    // Merge provided attribute definitions into the existing set. DynamoDB
    // treats UpdateTable's AttributeDefinitions as a delta: adding a GSI only
    // requires the new index's key attributes, and the existing definitions
    // (table keys, prior GSI keys) are preserved. Replacing them outright would
    // drop attributes still referenced by the key schema and other indexes.
    let mut attr_defs: Vec<AttributeDefinition> = serde_json::from_str(&meta.attribute_definitions)
        .map_err(|e| DynoxideError::InternalServerError(format!("Bad attr defs JSON: {e}")))?;

    if let Some(ref provided) = request.attribute_definitions {
        // A name given twice in the request's own list is refused, whatever
        // the two types are. DynamoDB was sent such a list beside an index
        // Create (eu-west-2, 29 November 2026); the same answer is given to
        // any UpdateTable carrying one, which was not sent. A clash with a
        // definition the table already stores is not a duplicate: see below.
        let mut seen = std::collections::HashSet::new();
        for def in provided {
            if !seen.insert(def.attribute_name.as_str()) {
                return Err(DynoxideError::ValidationException(format!(
                    "Attribute Name is duplicated: {}",
                    def.attribute_name
                )));
            }
        }
        for def in provided {
            // An already-declared attribute keeps its existing type. Real
            // DynamoDB ignores a redeclaration (even one carrying a different
            // type) rather than overwriting or rejecting it, so only genuinely
            // new attributes are appended. Verified against AWS in eu-west-2.
            if !attr_defs
                .iter()
                .any(|d| d.attribute_name == def.attribute_name)
            {
                attr_defs.push(def.clone());
            }
        }
    }

    // Parse table key schema for backfill
    let key_schema = helpers::parse_key_schema(&meta)?;

    // Validate all GSI updates before making any changes
    if let Some(ref updates) = request.global_secondary_index_updates {
        for update in updates {
            if let Some(ref create) = update.create {
                // A name a global secondary index or a vector index of the
                // table already has. Captured from real DynamoDB: eu-west-2
                // and us-east-1, 2026-08-12, for the vector index, and
                // eu-west-2, 29 November 2026, for the global secondary
                // index.
                if current_gsis
                    .iter()
                    .any(|g| g.index_name == create.index_name)
                    || current_vixs
                        .iter()
                        .any(|v| v.index_name == create.index_name)
                {
                    return Err(DynoxideError::ValidationException(
                        "Attempting to create an index which already exists".to_string(),
                    ));
                }
                // A GSI cannot key on a live vector attribute: the vector
                // index already defines it as a list of the index's
                // dimensions, so the proposed scalar key definition is a
                // redefinition. The message interpolates the attribute name,
                // the live index's dimensions, the request-declared scalar
                // type, and the proposed key type. Captured from real
                // DynamoDB (eu-west-2 and us-east-1, 2026-08-12). An element
                // whose attribute the request does not declare falls through
                // to validate_gsi's missing-declaration error below.
                for elem in &create.key_schema {
                    let Some(vix) = current_vixs
                        .iter()
                        .find(|v| v.vector_attribute.attribute_name == elem.attribute_name)
                    else {
                        continue;
                    };
                    let Some(def) = request
                        .attribute_definitions
                        .as_deref()
                        .unwrap_or(&[])
                        .iter()
                        .find(|d| d.attribute_name == elem.attribute_name)
                    else {
                        continue;
                    };
                    let type_letter = match def.attribute_type {
                        crate::types::ScalarAttributeType::S => "S",
                        crate::types::ScalarAttributeType::N => "N",
                        crate::types::ScalarAttributeType::B => "B",
                    };
                    let key_type = match elem.key_type {
                        crate::types::KeyType::HASH => "HASH",
                        crate::types::KeyType::RANGE => "RANGE",
                    };
                    return Err(DynoxideError::ValidationException(format!(
                        "One or more parameter values were invalid: Attributes cannot be \
                         redefined. Please check that your attribute has the same type as \
                         previously defined. Existing schema: \
                         VectorIndexSchema:[VectorAttribute: key{{{attr}:L:{dims}}}] \
                         New schema: Schema:[SchemaElement: key{{{attr}:{type_letter}:{key_type}}}]",
                        attr = elem.attribute_name,
                        dims = vix.dimensions,
                    )));
                }
                let gsi_def = create.definition();
                // A new index's key attributes must all appear in the request's
                // own AttributeDefinitions, not the merged stored set: DynamoDB
                // requires the request to (re)declare them even when the table
                // already defines the attribute.
                validation::validate_gsi(
                    &gsi_def,
                    request.attribute_definitions.as_deref().unwrap_or(&[]),
                )?;
                // An INCLUDE projection has to name what it includes. Checked
                // here rather than in `validate_projection`, which also
                // serves CreateTable's indexes.
                if create.projection.projection_type == Some(crate::types::ProjectionType::INCLUDE)
                    && create.projection.non_key_attributes.is_none()
                {
                    return Err(DynoxideError::ValidationException(
                        "One or more parameter values were invalid: ProjectionType is \
                         INCLUDE, but NonKeyAttributes is not specified"
                            .to_string(),
                    ));
                }
                // A new index follows the billing mode the table ends up in:
                // on demand it takes no throughput, provisioned it needs its
                // own. A table an earlier release created with neither a
                // billing mode nor throughput has no capacity to match, so
                // its indexes need none either.
                //
                // DynamoDB's two answers below were captured for an index
                // sent with no throughput to a provisioned table, and with
                // throughput to an on-demand one (eu-west-2, 29 November
                // 2026). A throughput naming one unit, or neither, was not
                // sent: on a provisioned table it gets the both-units message
                // by extension. Nor was a capacity above 10^12, which the
                // table's own throughput is refused for and an index's is
                // not, here or on CreateTable.
                let target_billing_mode = request
                    .billing_mode
                    .as_deref()
                    .unwrap_or(current_billing_mode);
                let table_has_throughput = meta.provisioned_throughput.is_some()
                    || request.provisioned_throughput.is_some();
                let both_units = create.provisioned_throughput.as_ref().is_some_and(|pt| {
                    pt.read_capacity_units.is_some() && pt.write_capacity_units.is_some()
                });
                if target_billing_mode == "PAY_PER_REQUEST"
                    && create.provisioned_throughput.is_some()
                {
                    return Err(DynoxideError::ValidationException(format!(
                        "One or more parameter values were invalid: Neither ReadCapacityUnits \
                         nor WriteCapacityUnits can be specified for index: {} when \
                         BillingMode is PAY_PER_REQUEST",
                        create.index_name
                    )));
                }
                if target_billing_mode == "PROVISIONED" && table_has_throughput && !both_units {
                    return Err(DynoxideError::ValidationException(format!(
                        "One or more parameter values were invalid: Both ReadCapacityUnits \
                         and WriteCapacityUnits must be specified for index: {}",
                        create.index_name
                    )));
                }
                // The table's limit of global secondary indexes. One create
                // per call and no delete beside it, so the stored count is
                // the one that matters.
                if current_gsis.len() >= MAX_GSIS_PER_TABLE {
                    return Err(DynoxideError::LimitExceededException(format!(
                        "Subscriber limit exceeded: Number of global secondary indexes exceeds \
                         per-table limit of {MAX_GSIS_PER_TABLE}"
                    )));
                }
                // The budget of projected attributes every index of the table
                // shares. DynamoDB's answer is captured for CreateTable, with
                // global secondary indexes only; the same rule and message
                // are applied to an index added later, and local secondary
                // indexes are counted in both places by extension.
                let projected = current_gsis
                    .iter()
                    .map(|g| &g.projection.non_key_attributes)
                    .chain(lsi_defs.iter().map(|l| &l.non_key_attributes))
                    .chain(std::iter::once(&create.projection.non_key_attributes))
                    .map(|names| names.as_ref().map_or(0, Vec::len))
                    .sum();
                if let Some(message) = validation::projected_attribute_budget_error(projected) {
                    return Err(DynoxideError::ValidationException(message));
                }
            }
            if let Some(ref delete) = update.delete
                && !current_gsis
                    .iter()
                    .any(|g| g.index_name == delete.index_name)
            {
                // The name of a local secondary index is refused as one that
                // cannot be deleted; any other name is an index the table
                // does not have (eu-west-2, 29 November 2026).
                if lsi_defs.iter().any(|l| l.index_name == delete.index_name) {
                    return Err(DynoxideError::ValidationException(format!(
                        "Cannot delete an index that is not a GlobalSecondaryIndex: {}",
                        delete.index_name
                    )));
                }
                return Err(DynoxideError::ResourceNotFoundException(format!(
                    "Requested resource not found: Index {} for table {}",
                    delete.index_name, request.table_name
                )));
            }
        }
    }

    // Validate all vector index updates before making any changes.
    if let Some(ref updates) = request.vector_index_updates {
        // Only one vector index action per call; the rejection is the GSI
        // online-index machinery's own error. Captured from real DynamoDB
        // (eu-west-2, 2026-08-11). Whether a call mixing GSI and vector
        // actions trips a combined limit is uncaptured; each family keeps
        // its own count here.
        if updates.len() > 1 {
            return Err(DynoxideError::LimitExceededException(
                ONE_ONLINE_INDEX.to_string(),
            ));
        }
        // The limit is per table, not per call. A second online index action is
        // refused while one is still creating even when it arrives in its own
        // UpdateTable, carrying the same message (captured eu-west-2,
        // 2026-08-23: a create of a second index and a delete of a third both
        // answered this while the first was still CREATING). The one action
        // that gets through is a delete of the creating index itself, which is
        // how a create is cancelled.
        //
        // Only indexes the table still defines are consulted, so a stale entry
        // for one that has gone cannot wedge every later update.
        let creating = lifecycle.phases_of(
            storage,
            &request.table_name,
            current_vixs.iter().map(|v| v.index_name.as_str()),
        );
        let targeted = updates.first().and_then(|u| u.delete.as_ref());
        let cancels_the_creating_index =
            targeted.is_some_and(|d| creating.get(&d.index_name).is_creating());
        if !updates.is_empty() && creating.any_creating() && !cancels_the_creating_index {
            return Err(DynoxideError::LimitExceededException(
                ONE_ONLINE_INDEX.to_string(),
            ));
        }

        // Cancelling is only available once the index is past allocating.
        // DynamoDB refuses the delete before that and says which phase to
        // retry in, so the wait is discoverable from the answer rather than
        // something a caller has to know (captured eu-west-2, 2026-08-23).
        if let Some(delete) = targeted
            && !creating.get(&delete.index_name).accepts_delete()
        {
            return Err(DynoxideError::ResourceInUseException(
                index_creation_is_allocating(&request.table_name, &delete.index_name),
            ));
        }

        for update in updates {
            if let Some(ref create) = update.create {
                // Vector indexes only exist on PAY_PER_REQUEST tables; the
                // UpdateTable path carries the same string as CreateTable's
                // gate. Captured from real DynamoDB (eu-west-2 and us-east-1,
                // 2026-08-12).
                let target_billing_mode = request
                    .billing_mode
                    .as_deref()
                    .unwrap_or(current_billing_mode);
                if target_billing_mode != "PAY_PER_REQUEST" {
                    return Err(DynoxideError::ValidationException(
                        "One or more parameter values were invalid: Vector indexes are \
                         only supported for PAY_PER_REQUEST tables"
                            .to_string(),
                    ));
                }

                // The vector create path has its own duplicate wording, with
                // no index name in it: not the GSI duplicate string and not
                // CreateTable's classic cross-index one. The check spans all
                // index families: a name held by a live GSI or LSI collides
                // too, with the same wording. Captured from real DynamoDB
                // (eu-west-2 and us-east-1, 2026-08-12).
                if current_vixs
                    .iter()
                    .any(|v| v.index_name == create.index_name)
                    || current_gsis
                        .iter()
                        .any(|g| g.index_name == create.index_name)
                    || lsi_defs.iter().any(|l| l.index_name == create.index_name)
                {
                    return Err(DynoxideError::ValidationException(
                        "Attempting to create an index which already exists".to_string(),
                    ));
                }

                // A new index's SearchSchema attributes must all appear in the
                // request's own AttributeDefinitions, mirroring the GSI rule.
                // Always entry 1 in the rendered path: a call carries at most
                // one create action.
                validation::validate_vector_index(
                    create,
                    request.attribute_definitions.as_deref().unwrap_or(&[]),
                    "vectorIndexUpdates.1.member.create",
                )?;

                // Count limit (five per table), same string as CreateTable's.
                // Captured from real DynamoDB (eu-west-2, 2026-08-11). A
                // delete cannot share the call to free a slot: one entry per
                // call, one action per entry, so the stored count is the
                // effective one.
                if current_vixs.len() >= 5 {
                    return Err(DynoxideError::ValidationException(
                        "One or more parameter values were invalid: VectorIndex count \
                         exceeds the per-table limit of 5"
                            .to_string(),
                    ));
                }

                // Indexes on one vector attribute must agree on dimensions.
                // The string is captured on the CreateTable path (eu-west-2,
                // 2026-08-11); the invariant is structural, so the same check
                // applies here.
                if current_vixs.iter().any(|v| {
                    v.vector_attribute.attribute_name == create.vector_attribute.attribute_name
                        && v.dimensions != create.dimensions
                }) {
                    return Err(DynoxideError::ValidationException(format!(
                        "One or more parameter values were invalid: Conflicting attribute \
                         definition for '{}'. All VectorIndexes on the same vector attribute \
                         must use the same dimensions.",
                        create.vector_attribute.attribute_name
                    )));
                }

                // The vector attribute must not be declared in
                // AttributeDefinitions, checked against the merged set since
                // the stored definitions count on UpdateTable. The string is
                // captured on the CreateTable path only (eu-west-2 and
                // us-east-1, 2026-08-12); the same rule is applied here.
                let attr = create.vector_attribute.attribute_name.as_str();
                if attr_defs.iter().any(|d| d.attribute_name == attr) {
                    return Err(DynoxideError::ValidationException(format!(
                        "One or more parameter values were invalid: Conflicting attribute \
                         definition for '{attr}'. An attribute cannot be defined in \
                         AttributeDefinitions when used as a VectorAttribute."
                    )));
                }
            }
            if let Some(ref delete) = update.delete
                && !current_vixs
                    .iter()
                    .any(|v| v.index_name == delete.index_name)
            {
                // Bare index name, no quoting. Captured from real DynamoDB
                // (eu-west-2 and us-east-1, 2026-08-12).
                return Err(DynoxideError::ResourceNotFoundException(format!(
                    "Requested resource not found: Index {} for table {}",
                    delete.index_name, request.table_name
                )));
            }
        }
    }

    // Determine if this is a throughput increase or decrease.
    // Ensure timestamps strictly increase across successive updates
    // (the dynalite test expects LastDecreaseDateTime > LastIncreaseDateTime).
    let now = {
        use std::sync::atomic::{AtomicU64, Ordering};
        static LAST_TS: AtomicU64 = AtomicU64::new(0);
        let wall = web_time::SystemTime::now()
            .duration_since(web_time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs_f64();
        loop {
            let prev_bits = LAST_TS.load(Ordering::SeqCst);
            let prev_f = f64::from_bits(prev_bits);
            let candidate = if wall > prev_f { wall } else { prev_f + 0.001 };
            let candidate_bits = candidate.to_bits();
            if LAST_TS
                .compare_exchange(
                    prev_bits,
                    candidate_bits,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                )
                .is_ok()
            {
                break candidate;
            }
        }
    };

    let (cur_rcu, cur_wcu) = parse_current_throughput(&meta);
    let is_pt_update = request.provisioned_throughput.is_some();
    let (new_rcu, new_wcu) = if let Some(ref pt) = request.provisioned_throughput {
        let obj = pt.as_object();
        (
            obj.and_then(|o| o.get("ReadCapacityUnits"))
                .and_then(|v| v.as_i64())
                .unwrap_or(0),
            obj.and_then(|o| o.get("WriteCapacityUnits"))
                .and_then(|v| v.as_i64())
                .unwrap_or(0),
        )
    } else {
        (cur_rcu, cur_wcu)
    };

    let is_increase = new_rcu > cur_rcu || new_wcu > cur_wcu;
    let is_decrease = new_rcu < cur_rcu || new_wcu < cur_wcu;

    // OnDemandThroughput merges member-wise over the stored ceilings, with -1
    // removing a member (captured from real DynamoDB, eu-west-2 2026-07-24).
    // The response echoes the merge with any -1 kept verbatim; the stored
    // state has it stripped, and an empty result clears the column.
    let odt_change = request.on_demand_throughput.as_ref().map(|req_odt| {
        let stored: crate::types::OnDemandThroughput = meta
            .on_demand_throughput
            .as_deref()
            .and_then(|json| serde_json::from_str(json).ok())
            .unwrap_or_default();
        let echo = crate::types::OnDemandThroughput {
            max_read_request_units: req_odt
                .max_read_request_units
                .or(stored.max_read_request_units),
            max_write_request_units: req_odt
                .max_write_request_units
                .or(stored.max_write_request_units),
        };
        let strip = |v: Option<i64>| v.filter(|&v| v != -1);
        let effective = crate::types::OnDemandThroughput {
            max_read_request_units: strip(echo.max_read_request_units),
            max_write_request_units: strip(echo.max_write_request_units),
        };
        (echo, effective)
    });

    // A throughput change is still being applied, which here is until the
    // table is next described or the eighth other request about it, and
    // DynamoDB takes no second one meanwhile
    // (eu-west-2, 29 November 2026). Checked last, so a request that is wrong
    // in itself is still told so.
    //
    // What was captured is a second change of the table's throughput sent
    // straight after a first. The edges are this engine's reading of it:
    // - The window opens on any accepted request carrying
    //   `ProvisionedThroughput`, a switch to PROVISIONED included.
    // - Only another request carrying `ProvisionedThroughput` is refused. A
    //   throughput Update for one index, and a switch to PAY_PER_REQUEST, are
    //   accepted meanwhile.
    // - A request for the values the table already has is told they will not
    //   change, by the check further up, and never reaches this one.
    if is_pt_update && pending_changes::on_table(&meta).table() {
        return Err(DynoxideError::ResourceInUseException(format!(
            "Attempt to change a resource which is still in use: Table IOPS are currently being \
             updated. Table: {}",
            request.table_name
        )));
    }

    // A request naming the class the table already has changes nothing, so
    // it is neither counted as a change nor refused for the limit below:
    // DynamoDB's answer to one wasn't captured.
    let current_table_class = meta.table_class.as_deref().unwrap_or("STANDARD");
    let class_changes = request
        .table_class
        .as_deref()
        .is_some_and(|class| class != current_table_class);

    // The request is valid in itself; perform the mutations inside a single
    // transaction.
    let changes = helpers::with_write_transaction(storage, async {
        // A table's class can change twice in 30 days, and DynamoDB refuses
        // a third change with the class left as it was (eu-west-2,
        // 29 November 2026). The limit is a wait like the others strict
        // timing stands for, so it applies only with strict timing on. With
        // it off a third change is taken, as it was before the limit, and
        // every change is still recorded, for the time DescribeTable reports.
        // Checked first, before anything is written, so a request that asks
        // for a refused class change and something else applies none of it:
        // DynamoDB's answer to such a request wasn't captured.
        //
        // The record is read inside the write transaction, so that a second
        // process on the same file can't read it between this one's read and
        // its write and lose a change's time, and the time is taken once the
        // transaction is open, so two changes are stamped in the order they
        // were applied.
        let mut changes = SettingChanges::load(storage, &meta).await?;
        let changed_at = setting_changes::now(storage);
        if class_changes
            && pending_changes::strict_timing()
            && changes.table_class_limit_reached(changed_at)
        {
            return Err(DynoxideError::LimitExceededException(format!(
                "Subscriber limit exceeded: Updates to TableClass are limited to \
                 {TABLE_CLASS_CHANGES_ALLOWED} times in {TABLE_CLASS_WINDOW_DAYS} day(s)."
            )));
        }
        let mut billing_mode_switches = false;

        // The SQLite tables the table's indexes are stored in, read again from
        // `_tables` under the write lock and edited as indexes are added and
        // dropped, then recorded with the rest of the row. The update is
        // refused unless the row is still the one it was checked against.
        let mut names = IndexNames::read(storage, &meta).await?;
        if let Some(ref updates) = request.global_secondary_index_updates {
            for update in updates {
                if let Some(ref create) = update.create {
                    let gsi_def = create.definition();

                    names.add(IndexKind::Gsi, &create.index_name)?;
                    let into = names.meta.index_table(IndexKind::Gsi, &create.index_name)?;
                    storage.create_gsi_table(&into).await?;

                    // The items already in the table were written before the
                    // index had a say in its key's type, so the backfill
                    // checks each against the declared type and passes over
                    // one that doesn't match.
                    let gsi_p = gsi::gsi_to_def(&gsi_def)?.checking_key_types(&attr_defs);
                    gsi::backfill_gsi_into(
                        storage,
                        names.meta.data_table(),
                        &key_schema,
                        &gsi_p,
                        &into,
                    )
                    .await?;

                    current_gsis.push(gsi_def);
                    added_by_update_table.insert(create.index_name.clone());
                }

                if let Some(ref delete) = update.delete {
                    let dropped = names.remove(IndexKind::Gsi, &delete.index_name)?;
                    storage.drop_gsi_table(&dropped).await?;
                    current_gsis.retain(|g| g.index_name != delete.index_name);
                    added_by_update_table.remove(&delete.index_name);
                }
            }
        }

        if let Some(ref updates) = request.vector_index_updates {
            for update in updates {
                if let Some(ref create) = update.create {
                    names.add(IndexKind::Vector, &create.index_name)?;
                    let into = names
                        .meta
                        .index_table(IndexKind::Vector, &create.index_name)?;
                    storage.create_vector_table(&into).await?;

                    // Backfill runs synchronously inside this transaction and
                    // covers the items that exist as of this call; index
                    // maintenance on later writes arrives separately. The
                    // response still reports the index CREATING per the
                    // captured lifecycle walk.
                    backfill_vector_index(
                        storage,
                        names.meta.data_table(),
                        &key_schema,
                        create,
                        &attr_defs,
                        &into,
                    )
                    .await?;

                    current_vixs.push(create.clone());
                }

                if let Some(ref delete) = update.delete {
                    let dropped = names.remove(IndexKind::Vector, &delete.index_name)?;
                    storage.drop_vector_table(&dropped).await?;
                    current_vixs.retain(|v| v.index_name != delete.index_name);
                }
            }

            // An item is billed at a size that depends on which attributes a
            // vector index reads, so the stored sizes TableSizeBytes sums
            // follow the index set as it now stands.
            super::vector_index::recompute_billed_sizes(
                storage,
                names.meta.data_table(),
                &current_vixs,
            )
            .await?;
        }

        // Reconcile AttributeDefinitions to exactly the attributes still
        // referenced by the table key schema and surviving index key schemas.
        // Surviving vector indexes' SearchSchema attributes count as used, so
        // a GSI delete cannot prune an attribute a live vector schema needs.
        // See reconcile_attribute_definitions for the AWS-verified rules.
        reconcile_attribute_definitions(
            &mut attr_defs,
            &key_schema,
            &current_gsis,
            &lsi_defs,
            &current_vixs,
        );

        // An index added here keeps the throughput it was given while the
        // table is provisioned, and drops it when the table switches to on
        // demand, so it is described at 0/0 from then on, as it was before
        // indexes added here kept their throughput. An index made with its
        // table keeps its throughput through the switch, as it always has.
        // What DynamoDB describes for either after a switch was not captured.
        if request.billing_mode.as_deref() == Some("PAY_PER_REQUEST") {
            for gsi in current_gsis
                .iter_mut()
                .filter(|gsi| added_by_update_table.contains(&gsi.index_name))
            {
                gsi.provisioned_throughput = None;
            }
        }

        // Update metadata
        let attr_defs_json = serde_json::to_string(&attr_defs)
            .map_err(|e| DynoxideError::InternalServerError(e.to_string()))?;
        let gsi_json = if current_gsis.is_empty() {
            None
        } else {
            Some(stored_gsi_definitions(
                &current_gsis,
                &added_by_update_table,
            )?)
        };

        storage
            .update_table_metadata(&request.table_name, &attr_defs_json, gsi_json.as_deref())
            .await?;
        names.record(storage).await?;

        // Persist vector index definitions only when this request changed
        // them, following the gsi_definitions convention (NULL when none
        // remain).
        if request
            .vector_index_updates
            .as_ref()
            .is_some_and(|u| !u.is_empty())
        {
            let vix_json = if current_vixs.is_empty() {
                None
            } else {
                Some(
                    serde_json::to_string(&current_vixs)
                        .map_err(|e| DynoxideError::InternalServerError(e.to_string()))?,
                )
            };
            storage
                .update_vector_index_definitions(&request.table_name, vix_json.as_deref())
                .await?;
        }

        // Update provisioned throughput if requested
        if is_pt_update {
            let prev = parse_stored_throughput(&meta);
            let mut stored = StoredProvisionedThroughput {
                read_capacity_units: new_rcu,
                write_capacity_units: new_wcu,
                last_increase_date_time: prev.as_ref().and_then(|p| p.last_increase_date_time),
                last_decrease_date_time: prev.as_ref().and_then(|p| p.last_decrease_date_time),
                number_of_decreases_today: prev
                    .as_ref()
                    .and_then(|p| p.number_of_decreases_today)
                    .or(Some(0)),
            };
            if is_increase {
                stored.last_increase_date_time = Some(now);
            }
            if is_decrease {
                stored.last_decrease_date_time = Some(now);
                stored.number_of_decreases_today =
                    Some(stored.number_of_decreases_today.unwrap_or(0) + 1);
            }
            let pt_json = serde_json::to_string(&stored)
                .map_err(|e| DynoxideError::InternalServerError(e.to_string()))?;
            storage
                .update_provisioned_throughput(&request.table_name, &pt_json)
                .await?;
        }

        // Handle deletion protection changes
        if let Some(enabled) = request.deletion_protection_enabled {
            storage
                .update_deletion_protection(&request.table_name, enabled)
                .await?;
        }

        // Handle table class changes
        if let Some(ref table_class) = request.table_class {
            storage
                .update_table_class(&request.table_name, table_class)
                .await?;
        }
        // The time of a change is stored with it, in the same transaction, so
        // the limit and the description below can't disagree with the class
        // the table ends up in.
        if class_changes {
            changes.record_table_class_change(changed_at);
        }

        // Handle on-demand throughput changes
        if let Some((_, ref effective)) = odt_change {
            if effective.max_read_request_units.is_none()
                && effective.max_write_request_units.is_none()
            {
                storage
                    .clear_on_demand_throughput(&request.table_name)
                    .await?;
            } else {
                let json = serde_json::to_string(effective)
                    .map_err(|e| DynoxideError::InternalServerError(e.to_string()))?;
                storage
                    .update_on_demand_throughput(&request.table_name, &json)
                    .await?;
            }
        }

        // Handle billing mode changes
        if let Some(ref billing_mode) = request.billing_mode {
            storage
                .update_billing_mode(&request.table_name, billing_mode)
                .await?;
            if billing_mode == "PAY_PER_REQUEST" {
                // Clear provisioned throughput to avoid stale data
                storage
                    .clear_provisioned_throughput(&request.table_name)
                    .await?;
            } else if billing_mode == "PROVISIONED" {
                // Switching away from on-demand clears the stored ceilings,
                // matching real DynamoDB (eu-west-2 capture, 2026-07-24).
                storage
                    .clear_on_demand_throughput(&request.table_name)
                    .await?;
            }
            // A request for the mode the table is already in switches
            // nothing, and is not recorded as a switch: DynamoDB accepts one
            // for on-demand, and what it then reports wasn't captured.
            if billing_mode != current_billing_mode {
                changes.record_billing_mode_switch(billing_mode, changed_at);
                billing_mode_switches = true;
            }
        }
        if class_changes || billing_mode_switches {
            changes.store(storage, &request.table_name).await?;
        }

        // Handle stream specification changes
        if let Some(ref spec) = request.stream_specification {
            // The table's streams as they are now that this request holds
            // the write lock. The checks above read the table before it did,
            // and another process may have enabled or disabled a stream
            // since, so they are made again here, where nothing can change
            // before the write.
            let enabled = storage
                .table_streams(&request.table_name)
                .await?
                .iter()
                .any(|stream| stream.is_enabled());
            if spec.stream_enabled {
                if enabled {
                    return Err(stream_already_enabled(&request.table_name));
                }
                let view_type = spec
                    .stream_view_type
                    .as_deref()
                    .unwrap_or("NEW_AND_OLD_IMAGES");
                // Enabling a stream again makes a new one, with an ARN of
                // its own, beside the one that was disabled (eu-west-2,
                // 29 November 2026). The label comes from the clock, and one
                // enabled in the instant an earlier stream of the table name
                // was takes the next label free (see `enable_stream`).
                let label = streams::generate_stream_label(storage.clock());
                storage
                    .enable_stream(&request.table_name, view_type, &label)
                    .await?;
            } else {
                if !enabled {
                    return Err(no_stream_to_disable(&request.table_name));
                }
                storage.disable_stream(&request.table_name).await?;
            }
        }

        Ok(changes)
    })
    .await?;

    // Arm and disarm only once the transaction has committed, so a failed
    // update leaves no index claiming to be creating. A delete disarms whether
    // or not the index finished creating: cancelling a creating index has to
    // clear its entry, or DeleteTable's guard keeps refusing on an index that
    // no longer exists.
    let mut deleted_vector_indexes: Vec<&str> = Vec::new();
    if let Some(ref updates) = request.vector_index_updates {
        for update in updates {
            if let Some(ref create) = update.create {
                lifecycle.arm(storage, &request.table_name, &create.index_name);
            }
            if let Some(ref delete) = update.delete {
                lifecycle.disarm(&request.table_name, &delete.index_name);
                deleted_vector_indexes.push(&delete.index_name);
            }
        }
    }

    // A global secondary index is armed and forgotten on the same terms. The
    // index is built and its rows are in place. With strict timing on it is
    // then held as still being created until the table has been described
    // twice, or asked about eight times otherwise (arming does nothing with
    // it off): the answer below and the first describe announce it CREATING,
    // and reads of it are refused until it ends. This request does not count
    // against what it arms. Each is armed for the table and the index as they
    // now stand.
    let updated_meta = helpers::require_table(storage, &request.table_name).await?;
    for update in request.global_secondary_index_updates.iter().flatten() {
        if let Some(ref create) = update.create {
            pending_changes::arm_index_build(&updated_meta, &create.index_name);
        }
        if let Some(ref delete) = update.delete {
            pending_changes::forget_index(&request.table_name, &delete.index_name);
        }
    }
    // A throughput change holds the table UPDATING the same way.
    if is_pt_update {
        pending_changes::arm_throughput_change(&updated_meta);
    }

    // Build response from updated metadata
    let vector_phases = lifecycle.phases_armed_on(storage, &request.table_name);
    let (item_count, table_size_bytes) =
        crate::actions::describe_table::item_count_and_size(storage, &updated_meta).await;
    // Read again rather than reused from the checks above: this request may
    // have armed or forgotten an index since. Not counted as a describe, or
    // as a request: this one was counted before it armed anything.
    let pending = pending_changes::on_table(&updated_meta);
    let mut desc = build_table_description(
        &updated_meta,
        item_count,
        table_size_bytes,
        &vector_phases,
        &pending,
        &changes,
    );
    crate::actions::describe_table::fill_index_figures(storage, &updated_meta, &mut desc).await;

    // A vector index this request deleted is still listed in the answer, as
    // DELETING, and gone from the next description (eu-west-2, 29 November
    // 2026). Its rows went with the transaction above, so only the listing is
    // kept, built from the definition as it stood before the delete.
    if !deleted_vector_indexes.is_empty() {
        let mut deleting = build_table_description(
            &meta,
            None,
            None,
            &VectorIndexPhases::default(),
            &pending_changes::PendingOn::default(),
            &changes,
        )
        .vector_indexes
        .unwrap_or_default();
        deleting.retain(|v| {
            deleted_vector_indexes
                .iter()
                .any(|name| *name == v.index_name)
        });
        for index in &mut deleting {
            index.index_status = "DELETING".to_string();
            index.backfilling = None;
        }
        desc.vector_indexes
            .get_or_insert_with(Vec::new)
            .extend(deleting);
    }

    // The UpdateTable response echoes the merged ceilings with any -1 kept
    // verbatim; only DescribeTable afterwards shows the post-removal state.
    if let Some((echo, _)) = odt_change {
        desc.on_demand_throughput = Some(echo);
    }

    // A vector index create reports the table UPDATING (captured eu-west-2,
    // 2026-08-11). The description above already says so, because a just-armed
    // index is allocating and that is what holds the table there; this states
    // it outright so the response does not depend on how the allocation window
    // is tuned. Everything else in the answer, the index's own CREATING
    // included, comes from the phases, which every later DescribeTable reads
    // too, so this response and the next description cannot disagree.
    if let Some(ref updates) = request.vector_index_updates
        && updates.iter().any(|u| u.create.is_some())
    {
        desc.table_status = "UPDATING".to_string();
    }

    // DynamoDB returns UPDATING status during throughput changes
    if is_pt_update {
        desc.table_status = "UPDATING".to_string();

        // The immediate response shows the OLD throughput values while the
        // table is in UPDATING status, but with updated timestamps.
        let stored = parse_stored_throughput(&updated_meta);
        if let Some(ref mut pt) = desc.provisioned_throughput {
            pt.read_capacity_units = cur_rcu as u64;
            pt.write_capacity_units = cur_wcu as u64;
            if let Some(ref s) = stored {
                pt.last_increase_date_time = s.last_increase_date_time;
                pt.last_decrease_date_time = s.last_decrease_date_time;
                pt.number_of_decreases_today = s.number_of_decreases_today.unwrap_or(0);
            }
        }
    }

    Ok(UpdateTableResponse {
        table_description: desc,
    })
}

/// Reconcile `attr_defs` to exactly the attributes referenced by the table key
/// schema plus every surviving index key schema. Real DynamoDB keeps the two in
/// lockstep: an attribute orphaned by a GSI delete is pruned, and an entry used
/// by no key schema is dropped rather than stored (neither is an error).
/// Verified against AWS in eu-west-2.
///
/// Surviving vector indexes' SearchSchema attributes join the used set: they
/// are declared in AttributeDefinitions like key attributes, so a GSI delete
/// must not prune an attribute a live vector schema still references. The
/// vector attribute itself never appears in AttributeDefinitions and needs no
/// entry here.
fn reconcile_attribute_definitions(
    attr_defs: &mut Vec<AttributeDefinition>,
    key_schema: &helpers::KeySchema,
    gsis: &[GlobalSecondaryIndex],
    lsi_defs: &[crate::actions::lsi::LsiDef],
    vixs: &[VectorIndex],
) {
    let mut used: std::collections::HashSet<&str> = std::collections::HashSet::new();
    used.insert(key_schema.partition_key.as_str());
    if let Some(ref sk) = key_schema.sort_key {
        used.insert(sk.as_str());
    }
    for g in gsis {
        for k in &g.key_schema {
            used.insert(k.attribute_name.as_str());
        }
    }
    for lsi in lsi_defs {
        used.insert(lsi.pk_attr.as_str());
        if let Some(ref sk) = lsi.sk_attr {
            used.insert(sk.as_str());
        }
    }
    for vix in vixs {
        if let Some(ref schema) = vix.search_schema {
            for elem in schema {
                used.insert(elem.attribute_name.as_str());
            }
        }
    }
    attr_defs.retain(|d| used.contains(d.attribute_name.as_str()));
}

/// Request-model constraint errors for `GlobalSecondaryIndexUpdates` actions,
/// shared between the operation-layer validation and the raw parse
/// path's cross-family envelope.
fn collect_gsi_update_errors(updates: &[GlobalSecondaryIndexUpdate], errors: &mut Vec<String>) {
    for (i, update) in updates.iter().enumerate() {
        if let Some(ref upd) = update.update {
            // Validate Update.IndexName
            if upd.index_name.len() < 3 {
                errors.push(format!("Value '{}' at 'globalSecondaryIndexUpdates.{}.member.update.indexName' failed to satisfy constraint: Member must have length greater than or equal to 3", upd.index_name, i + 1));
            }
            if !upd.index_name.is_empty()
                && !upd
                    .index_name
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-' || c == '.')
            {
                errors.push(format!("Value '{}' at 'globalSecondaryIndexUpdates.{}.member.update.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+", upd.index_name, i + 1));
            }
            // Validate Update.ProvisionedThroughput
            if let Some(ref pt) = upd.provisioned_throughput {
                let wcu = pt.write_capacity_units;
                let rcu = pt.read_capacity_units;
                if wcu.is_none() {
                    errors.push(format!("Value null at 'globalSecondaryIndexUpdates.{}.member.update.provisionedThroughput.writeCapacityUnits' failed to satisfy constraint: Member must not be null", i + 1));
                } else if let Some(w) = wcu
                    && w < 1
                {
                    errors.push(format!("Value '{}' at 'globalSecondaryIndexUpdates.{}.member.update.provisionedThroughput.writeCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1", w, i + 1));
                }
                if rcu.is_none() {
                    errors.push(format!("Value null at 'globalSecondaryIndexUpdates.{}.member.update.provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must not be null", i + 1));
                } else if let Some(r) = rcu
                    && r < 1
                {
                    errors.push(format!("Value '{}' at 'globalSecondaryIndexUpdates.{}.member.update.provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1", r, i + 1));
                }
            } else {
                errors.push(format!("Value null at 'globalSecondaryIndexUpdates.{}.member.update.provisionedThroughput' failed to satisfy constraint: Member must not be null", i + 1));
            }
        }
        // A Create action's ProvisionedThroughput is the same shape as an
        // Update action's, so a unit below 1 is listed the same way. A unit
        // left out is not listed: the create answers it by naming the index.
        if let Some(pt) = update
            .create
            .as_ref()
            .and_then(|c| c.provisioned_throughput.as_ref())
        {
            let units = [
                ("writeCapacityUnits", pt.write_capacity_units),
                ("readCapacityUnits", pt.read_capacity_units),
            ];
            for (member, value) in units {
                if let Some(value) = value
                    && value < 1
                {
                    errors.push(format!("Value '{}' at 'globalSecondaryIndexUpdates.{}.member.create.provisionedThroughput.{member}' failed to satisfy constraint: Member must have value greater than or equal to 1", value, i + 1));
                }
            }
        }
        // A Create or Delete action's index name: the length in characters,
        // then the pattern, ahead of the table lookup (captured eu-west-2 and
        // us-east-1, 12 November 2026).
        let actions = [
            ("create", update.create.as_ref().map(|c| &c.index_name)),
            ("delete", update.delete.as_ref().map(|d| &d.index_name)),
        ];
        for (action, name) in actions {
            if let Some(name) = name {
                errors.extend(crate::validation::index_name_errors(
                    name,
                    &format!(
                        "globalSecondaryIndexUpdates.{}.member.{action}.indexName",
                        i + 1
                    ),
                ));
            }
        }
    }
}

/// Validate UpdateTable request parameters before checking table existence.
///
/// DynamoDB validates these parameters first and returns ValidationException
/// rather than ResourceNotFoundException when both are invalid.
fn validate_update_request(request: &UpdateTableRequest) -> Result<()> {
    // Multi-field constraint errors
    let mut errors = Vec::new();

    // Validate ProvisionedThroughput fields
    if let Some(ref pt) = request.provisioned_throughput
        && let Some(obj) = pt.as_object()
    {
        let wcu = obj.get("WriteCapacityUnits");
        let rcu = obj.get("ReadCapacityUnits");
        if wcu.is_none() || wcu == Some(&serde_json::Value::Null) {
            errors.push("Value null at 'provisionedThroughput.writeCapacityUnits' failed to satisfy constraint: Member must not be null".to_string());
        } else if let Some(w) = wcu.and_then(|v| v.as_i64())
            && w < 1
        {
            errors.push(format!("Value '{}' at 'provisionedThroughput.writeCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1", w));
        }
        if rcu.is_none() || rcu == Some(&serde_json::Value::Null) {
            errors.push("Value null at 'provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must not be null".to_string());
        } else if let Some(r) = rcu.and_then(|v| v.as_i64())
            && r < 1
        {
            errors.push(format!("Value '{}' at 'provisionedThroughput.readCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1", r));
        }
    }

    // Validate GlobalSecondaryIndexUpdates fields
    if let Some(ref updates) = request.global_secondary_index_updates {
        collect_gsi_update_errors(updates, &mut errors);
    }

    // Cap at 10 errors
    errors.truncate(10);

    if !errors.is_empty() {
        let prefix = format!(
            "{} validation error{} detected: ",
            errors.len(),
            if errors.len() == 1 { "" } else { "s" }
        );
        return Err(DynoxideError::ValidationException(format!(
            "{}{}",
            prefix,
            errors.join("; ")
        )));
    }

    // Single-error validations (after multi-field)

    // BillingMode enum validation
    if let Some(ref bm) = request.billing_mode
        && bm != "PROVISIONED"
        && bm != "PAY_PER_REQUEST"
    {
        return Err(DynoxideError::ValidationException(format!(
            "1 validation error detected: Value '{}' at 'billingMode' \
                 failed to satisfy constraint: Member must satisfy enum value set: \
                 [PROVISIONED, PAY_PER_REQUEST]",
            bm
        )));
    }

    // A table class DynamoDB doesn't have, `standard` and an empty string
    // among them, gets CreateTable's sentence, with the value left out, on a
    // table that exists and on one that doesn't (eu-west-2 and us-west-2,
    // 30 November 2026).
    if let Some(ref tc) = request.table_class
        && tc != "STANDARD"
        && tc != "STANDARD_INFREQUENT_ACCESS"
    {
        return Err(DynoxideError::ValidationException(
            "Invalid table-class parameter provided. Please try again with a valid \
             table-class value: [STANDARD, STANDARD_INFREQUENT_ACCESS]."
                .to_string(),
        ));
    }

    // BillingMode PAY_PER_REQUEST with ProvisionedThroughput is not allowed.
    // The message names the member, not its two units: those are named when
    // throughput is sent alone to a table that is already on demand
    // (eu-west-2, 29 November 2026, on an on-demand table). A provisioned
    // table sent the same pair, to switch it, gets the same message by
    // extension: that request was not sent.
    if request.billing_mode.as_deref() == Some("PAY_PER_REQUEST")
        && request.provisioned_throughput.is_some()
    {
        return Err(DynoxideError::ValidationException(
            "One or more parameter values were invalid: \
             ProvisionedThroughput cannot be specified when BillingMode is PAY_PER_REQUEST"
                .to_string(),
        ));
    }

    // ProvisionedThroughput out-of-bounds
    if let Some(ref pt) = request.provisioned_throughput
        && let Some(obj) = pt.as_object()
    {
        let rcu = obj
            .get("ReadCapacityUnits")
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        let wcu = obj
            .get("WriteCapacityUnits")
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        if rcu > MAX_THROUGHPUT {
            return Err(DynoxideError::ValidationException(format!(
                "Given value {} for ReadCapacityUnits is out of bounds",
                rcu
            )));
        }
        if wcu > MAX_THROUGHPUT {
            return Err(DynoxideError::ValidationException(format!(
                "Given value {} for WriteCapacityUnits is out of bounds",
                wcu
            )));
        }
    }

    // "At least one of ...": a request must change something. A lone
    // TableClass, OnDemandThroughput, or DeletionProtectionEnabled counts, the
    // same as a throughput/billing/stream change. An empty
    // GlobalSecondaryIndexUpdates array is treated as "no GSI change" rather
    // than satisfying the requirement on its own.
    let no_config_change = request.provisioned_throughput.is_none()
        && request.billing_mode.is_none()
        && request.stream_specification.is_none()
        && request.deletion_protection_enabled.is_none()
        && request.table_class.is_none()
        && request.on_demand_throughput.is_none();
    let no_gsi_change = request
        .global_secondary_index_updates
        .as_ref()
        .is_none_or(|updates| updates.is_empty());
    let no_vector_change = request
        .vector_index_updates
        .as_ref()
        .is_none_or(|updates| updates.is_empty());
    if no_gsi_change && no_config_change && no_vector_change {
        return Err(DynoxideError::ValidationException(
            "At least one of ProvisionedThroughput, BillingMode, UpdateStreamEnabled, GlobalSecondaryIndexUpdates or SSESpecification or ReplicaUpdates is required".to_string(),
        ));
    }

    // Validate GSI update structural constraints
    if let Some(ref updates) = request.global_secondary_index_updates {
        // Check empty index struct (no Update, Create, or Delete)
        for update in updates {
            if update.update.is_none() && update.create.is_none() && update.delete.is_none() {
                return Err(DynoxideError::ValidationException(
                    "One or more parameter values were invalid: One of GlobalSecondaryIndexUpdate.Update, GlobalSecondaryIndexUpdate.Create, GlobalSecondaryIndexUpdate.Delete must not be null".to_string(),
                ));
            }
        }

        // Check repeated index names. Names that differ only in case are
        // different indexes (see the duplicate check on a create below).
        let mut seen_names = std::collections::HashSet::new();
        for update in updates {
            let name = if let Some(ref u) = update.update {
                Some(u.index_name.as_str())
            } else if let Some(ref c) = update.create {
                Some(c.index_name.as_str())
            } else {
                update.delete.as_ref().map(|d| d.index_name.as_str())
            };
            if let Some(name) = name
                && !seen_names.insert(name)
            {
                return Err(DynoxideError::ValidationException(format!(
                    "One or more parameter values were invalid: Only one global secondary index update per index is allowed simultaneously. Index: {}",
                    name
                )));
            }
        }
    }

    // Validate vector index update structural constraints. An entry carrying
    // neither action mirrors the GSI structural message (with the two actions
    // the vector family has); this shape is not captured.
    if let Some(ref updates) = request.vector_index_updates {
        for update in updates {
            if update.create.is_none() && update.delete.is_none() {
                return Err(DynoxideError::ValidationException(
                    "One or more parameter values were invalid: One of \
                     VectorIndexUpdate.Create, VectorIndexUpdate.Delete must not be null"
                        .to_string(),
                ));
            }
            // A single entry cannot carry both actions: a per-object
            // structural rule with its own string, distinct from the
            // one-action-per-call LimitExceededException. Captured from real
            // DynamoDB (eu-west-2 and us-east-1, 2026-08-12).
            if update.create.is_some() && update.delete.is_some() {
                return Err(DynoxideError::ValidationException(
                    "One or more parameter values were invalid: Only one vector index \
                     action is allowed per VectorIndexUpdate object"
                        .to_string(),
                ));
            }
        }
    }

    Ok(())
}

/// Extended provisioned throughput stored in metadata, including timestamps.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct StoredProvisionedThroughput {
    #[serde(rename = "ReadCapacityUnits")]
    read_capacity_units: i64,
    #[serde(rename = "WriteCapacityUnits")]
    write_capacity_units: i64,
    #[serde(
        rename = "LastIncreaseDateTime",
        skip_serializing_if = "Option::is_none"
    )]
    last_increase_date_time: Option<f64>,
    #[serde(
        rename = "LastDecreaseDateTime",
        skip_serializing_if = "Option::is_none"
    )]
    last_decrease_date_time: Option<f64>,
    #[serde(
        rename = "NumberOfDecreasesToday",
        skip_serializing_if = "Option::is_none"
    )]
    number_of_decreases_today: Option<u64>,
}

/// The member of a stored index definition that marks an index added by
/// `UpdateTable` rather than made with its table. Only this module reads or
/// writes it, and every other reader of the definitions passes over it.
const ADDED_BY_UPDATE_TABLE: &str = "AddedByUpdateTable";

/// The names of the indexes in stored definitions that were added by
/// `UpdateTable`.
fn indexes_added_by_update_table(stored: Option<&str>) -> std::collections::HashSet<String> {
    let Some(stored) = stored else {
        return Default::default();
    };
    serde_json::from_str::<Vec<serde_json::Value>>(stored)
        .unwrap_or_default()
        .into_iter()
        .filter(|gsi| gsi[ADDED_BY_UPDATE_TABLE] == serde_json::Value::Bool(true))
        .filter_map(|gsi| gsi["IndexName"].as_str().map(str::to_string))
        .collect()
}

/// The index definitions as they are stored, with the indexes added by
/// `UpdateTable` marked as such.
fn stored_gsi_definitions(
    gsis: &[GlobalSecondaryIndex],
    added_by_update_table: &std::collections::HashSet<String>,
) -> Result<String> {
    let mut stored = serde_json::to_value(gsis)
        .map_err(|e| DynoxideError::InternalServerError(e.to_string()))?;
    for gsi in stored.as_array_mut().into_iter().flatten() {
        let added = gsi["IndexName"]
            .as_str()
            .is_some_and(|name| added_by_update_table.contains(name));
        if added && let Some(gsi) = gsi.as_object_mut() {
            gsi.insert(ADDED_BY_UPDATE_TABLE.to_string(), true.into());
        }
    }
    serde_json::to_string(&stored).map_err(|e| DynoxideError::InternalServerError(e.to_string()))
}

/// Parse current provisioned throughput from table metadata.
fn parse_current_throughput(meta: &crate::storage::TableMetadata) -> (i64, i64) {
    parse_stored_throughput(meta)
        .map(|pt| (pt.read_capacity_units, pt.write_capacity_units))
        .unwrap_or((0, 0))
}

/// Parse the full stored provisioned throughput including timestamps.
fn parse_stored_throughput(
    meta: &crate::storage::TableMetadata,
) -> Option<StoredProvisionedThroughput> {
    meta.provisioned_throughput
        .as_ref()
        .and_then(|pt_json| serde_json::from_str(pt_json).ok())
}

/// A table's `physical_name` and `index_tables`, as one UpdateTable edits them.
struct IndexNames {
    /// The table's row, its `index_tables` kept up to date with `tables`, so
    /// that every index table is named from it.
    meta: crate::storage::TableMetadata,
    tables: std::collections::BTreeMap<String, String>,
    changed: bool,
}

impl IndexNames {
    async fn read<S: StorageBackend>(
        storage: &S,
        validated: &crate::storage::TableMetadata,
    ) -> Result<Self> {
        let meta = helpers::require_current_table(storage, &validated.table_name).await?;
        // The update was checked against `validated`, and its definitions and
        // names are built from it, so a row another process has changed since
        // can't take them. ResourceInUseException, which SDKs retry, and the
        // retry is checked against the row as it now is.
        if !helpers::same_table_and_indexes(validated, &meta) {
            return Err(DynoxideError::ResourceInUseException(format!(
                "Attempt to change a resource which is still in use: Table {} was changed \
                 by another request while this one was being processed",
                validated.table_name
            )));
        }
        let tables = match meta.index_tables.as_deref() {
            Some(json) => serde_json::from_str(json).map_err(|e| {
                DynoxideError::InternalServerError(format!("Bad index_tables JSON: {e}"))
            })?,
            None => Default::default(),
        };
        Ok(Self {
            meta,
            tables,
            changed: false,
        })
    }

    /// Give a new index an encoded name of its own. A table stored under its
    /// own name gets one too: the name builds before 1.9.0 would give the
    /// index could be another index's, since SQLite compares names ignoring
    /// case.
    fn add(&mut self, kind: IndexKind, index: &str) -> Result<()> {
        let name = &self.meta.table_name;
        self.tables.insert(
            crate::storage_backend::sql_builders::index_tables_key(kind, index),
            crate::storage_backend::sql_builders::encoded_index_name(name, kind, index),
        );
        self.sync()
    }

    /// Forget a dropped index's name, returning the table it was stored in.
    fn remove(&mut self, kind: IndexKind, index: &str) -> Result<IndexTable<'static>> {
        let table = self.meta.index_table(kind, index)?.into_owned();
        self.tables
            .remove(&crate::storage_backend::sql_builders::index_tables_key(
                kind, index,
            ));
        self.sync()?;
        Ok(table)
    }

    fn sync(&mut self) -> Result<()> {
        self.changed = true;
        self.meta.index_tables = if self.tables.is_empty() {
            None
        } else {
            Some(
                serde_json::to_string(&self.tables)
                    .map_err(|e| DynoxideError::InternalServerError(e.to_string()))?,
            )
        };
        Ok(())
    }

    /// Record the index names in `_tables`, when an index was added or
    /// dropped. Only `index_tables` is written, and only to the row with the
    /// table id read under the lock.
    async fn record<S: StorageBackend>(&self, storage: &S) -> Result<()> {
        if self.changed
            && !storage
                .set_index_tables(
                    &self.meta.table_name,
                    self.meta.table_id.as_deref(),
                    self.meta.index_tables.as_deref(),
                )
                .await?
        {
            return Err(DynoxideError::InternalServerError(format!(
                "table {} changed while it was being updated",
                self.meta.table_name
            )));
        }
        Ok(())
    }
}

/// Backfill existing items into a newly created vector index, processing in
/// batches like [`gsi::backfill_gsi_into`].
///
/// The rows are read from the data table `from` and go to the vector table
/// `into`.
///
/// Items holding values a live write would reject are skipped silently: the
/// index goes active without them, while re-putting the same item once the
/// index exists is rejected. That asymmetry is real DynamoDB's behaviour,
/// captured in eu-west-2 and us-east-1 on 2026-08-12.
pub(crate) async fn backfill_vector_index<S: StorageBackend>(
    storage: &S,
    from: DataTable<'_>,
    key_schema: &helpers::KeySchema,
    vix: &VectorIndex,
    attr_defs: &[AttributeDefinition],
    into: &IndexTable<'_>,
) -> Result<()> {
    const BATCH_SIZE: usize = 1000;
    let mut last_pk: Option<String> = None;
    let mut last_sk: Option<String> = None;

    loop {
        let items = storage
            .scan_items(
                from,
                &crate::storage::ScanParams {
                    limit: Some(BATCH_SIZE),
                    exclusive_start_pk: last_pk.as_deref(),
                    exclusive_start_sk: last_sk.as_deref(),
                    ..Default::default()
                },
            )
            .await?;

        if items.is_empty() {
            break;
        }

        let mut rows: Vec<crate::storage_backend::VectorItemRow> = Vec::new();
        for (pk, sk, item_json) in &items {
            let item: Item = serde_json::from_str(item_json)
                .map_err(|e| DynoxideError::InternalServerError(format!("Bad item JSON: {e}")))?;

            if let Some(row) = super::vector_index::vector_index_row(
                &item,
                vix,
                &key_schema.partition_key,
                key_schema.sort_key.as_deref(),
                attr_defs,
                pk,
                sk,
            )? {
                rows.push(row);
            }
        }

        storage.insert_vector_items(into, &rows).await?;

        let last = &items[items.len() - 1];
        last_pk = Some(last.0.clone());
        last_sk = Some(last.1.clone());

        if items.len() < BATCH_SIZE {
            break;
        }
    }

    Ok(())
}

/// DynamoDB's refusal to enable a stream on a table that has one enabled.
fn stream_already_enabled(table_name: &str) -> DynoxideError {
    DynoxideError::ValidationException(format!(
        "Table already has an enabled stream: TableName: {table_name}"
    ))
}

/// DynamoDB's refusal to disable a stream on a table that has none enabled.
fn no_stream_to_disable(table_name: &str) -> DynoxideError {
    DynoxideError::ValidationException(format!(
        "Table has no stream to disable: TableName: {table_name}"
    ))
}
