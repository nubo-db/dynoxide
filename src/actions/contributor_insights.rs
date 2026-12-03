//! Contributor insights: DescribeContributorInsights,
//! UpdateContributorInsights and ListContributorInsights.
//!
//! DynamoDB publishes a table's most-accessed and most-throttled keys to
//! CloudWatch while contributor insights is on. Dynoxide has no CloudWatch,
//! so it keeps only the switch: each table's status, and each global
//! secondary index's, as one of the table's records
//! ([`table_records`](super::table_records)). A table starts `DISABLED`.
//!
//! Each of the three operations refuses a table that doesn't exist with
//! `ResourceNotFoundException` "Requested resource not found: Table: <name>
//! not found", ahead of anything else about the table.
//!
//! Captured on DynamoDB in eu-west-2 and us-west-2 on 3 December 2026:
//! - The answer to an ENABLE of a table says `ENABLING`.
//! - ListContributorInsights naming a table whose contributor insights were
//!   never enabled answers an empty `ContributorInsightsSummaries`, leaving
//!   out the table and its global secondary index.
//!
//! Not from a capture, and following DynamoDB's API reference instead:
//! - ENABLE and DISABLE take effect at once, with strict timing on or off:
//!   every describe after an ENABLE says `ENABLED`. Nothing captured says
//!   how long `ENABLING` lasts or what it refuses, so it is only ever the
//!   ENABLE's own answer. That answer is `ENABLING` for an index too, and
//!   for a table already enabled, and it carries the mode; a DISABLE answers
//!   `DISABLED`, never `DISABLING`. Each of these is inference.
//! - An `IndexName` names a global secondary index of the table, and one the
//!   table doesn't have is refused as `ResourceNotFoundException`
//!   "Requested resource not found: Index: <name> not found".
//! - `ContributorInsightsMode` is `ACCESSED_AND_THROTTLED_KEYS` unless the
//!   ENABLE names `THROTTLED_KEYS`, and is reported only while enabled.
//! - ListContributorInsights lists only the tables and indexes that are on,
//!   with a `TableName` or without. Leaving out one that was enabled and then
//!   disabled is inference: DynamoDB was asked only about one never enabled.
//! - `MaxResults` runs from 1 to 100, and the `NextToken` a page gives back
//!   is where the next page starts.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::table_records::{self, Kind};
use crate::errors::{DynoxideError, Result};
use crate::storage::TableMetadata;
use crate::storage_backend::StorageBackend;

const ENABLED: &str = "ENABLED";
/// What the answer to an ENABLE says.
const ENABLING: &str = "ENABLING";
const DISABLED: &str = "DISABLED";
const DEFAULT_MODE: &str = "ACCESSED_AND_THROTTLED_KEYS";
const MODES: [&str; 2] = ["ACCESSED_AND_THROTTLED_KEYS", "THROTTLED_KEYS"];
const ACTIONS: [&str; 2] = ["ENABLE", "DISABLE"];
const MAX_RESULTS: i64 = 100;

/// One table's or index's switch, as stored.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Switch {
    #[serde(rename = "Status")]
    status: String,
    #[serde(rename = "Mode", default, skip_serializing_if = "Option::is_none")]
    mode: Option<String>,
    #[serde(rename = "LastUpdateDateTime")]
    last_update: f64,
}

/// A table's record: its own switch and its indexes', each absent until
/// first changed.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct Insights {
    #[serde(rename = "Table", default, skip_serializing_if = "Option::is_none")]
    table: Option<Switch>,
    #[serde(
        rename = "Indexes",
        default,
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    indexes: BTreeMap<String, Switch>,
}

impl Insights {
    fn switch(&self, index: Option<&str>) -> Option<&Switch> {
        match index {
            None => self.table.as_ref(),
            Some(index) => self.indexes.get(index),
        }
    }
}

fn table_not_found(table_name: &str) -> DynoxideError {
    DynoxideError::ResourceNotFoundException(format!(
        "Requested resource not found: Table: {table_name} not found"
    ))
}

/// The table's global secondary index names, in the order the table lists
/// them.
fn index_names(meta: &TableMetadata) -> Result<Vec<String>> {
    Ok(super::gsi::parse_gsi_defs(meta)?
        .into_iter()
        .map(|gsi| gsi.index_name)
        .collect())
}

fn require_index(meta: &TableMetadata, index: Option<&str>) -> Result<()> {
    if let Some(index) = index
        && !index_names(meta)?.iter().any(|name| name == index)
    {
        return Err(DynoxideError::ResourceNotFoundException(format!(
            "Requested resource not found: Index: {index} not found"
        )));
    }
    Ok(())
}

fn enum_fault(value: &str, path: &str, set: &[&str]) -> String {
    format!(
        "Value '{value}' at '{path}' failed to satisfy constraint: Member must satisfy enum value set: [{}]",
        set.join(", ")
    )
}

fn index_name_faults(index: Option<&str>) -> Vec<String> {
    index.map_or_else(Vec::new, |index| {
        crate::validation::index_name_errors(index, "indexName")
    })
}

/// The table name a request names: an ARN in its place is read as the name,
/// and the name is checked as DescribeTable checks it.
fn resolve_table_name(table_name: &mut String) -> Result<()> {
    crate::table_arn::resolve(table_name, crate::table_arn::Plane::Control)?;
    crate::validation::validate_control_table_name(table_name)
}

fn required(member: &str) -> String {
    format!("VALIDATION:The parameter '{member}' is required but was not present in the request")
}

// ---------------------------------------------------------------------------
// DescribeContributorInsights
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct DescribeRaw {
    #[serde(rename = "TableName", default)]
    table_name: Option<String>,
    #[serde(rename = "IndexName", default)]
    index_name: Option<String>,
}

#[derive(Debug, Default)]
pub struct DescribeContributorInsightsRequest {
    pub table_name: String,
    pub index_name: Option<String>,
}

impl<'de> Deserialize<'de> for DescribeContributorInsightsRequest {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let raw = DescribeRaw::deserialize(d)?;
        let Some(table_name) = raw.table_name else {
            return Err(serde::de::Error::custom(required("TableName")));
        };
        if let Some(msg) = crate::validation::control_table_name_rejection(&table_name) {
            return Err(serde::de::Error::custom(format!("VALIDATION:{msg}")));
        }
        if let Some(msg) = crate::validation::format_validation_errors(&index_name_faults(
            raw.index_name.as_deref(),
        )) {
            return Err(serde::de::Error::custom(format!("VALIDATION:{msg}")));
        }
        Ok(Self {
            table_name,
            index_name: raw.index_name,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DescribeContributorInsightsResponse {
    #[serde(rename = "TableName")]
    pub table_name: String,
    #[serde(rename = "IndexName", skip_serializing_if = "Option::is_none")]
    pub index_name: Option<String>,
    #[serde(rename = "ContributorInsightsStatus")]
    pub contributor_insights_status: String,
    #[serde(
        rename = "ContributorInsightsMode",
        skip_serializing_if = "Option::is_none"
    )]
    pub contributor_insights_mode: Option<String>,
    /// When the status last changed, in seconds since the Unix epoch. Absent
    /// while it never has.
    #[serde(rename = "LastUpdateDateTime", skip_serializing_if = "Option::is_none")]
    pub last_update_date_time: Option<f64>,
}

pub async fn describe<S: StorageBackend>(
    storage: &S,
    request: DescribeContributorInsightsRequest,
) -> Result<DescribeContributorInsightsResponse> {
    let mut request = request;
    resolve_table_name(&mut request.table_name)?;
    if let Some(msg) = crate::validation::format_validation_errors(&index_name_faults(
        request.index_name.as_deref(),
    )) {
        return Err(DynoxideError::ValidationException(msg));
    }
    // With strict timing on, the request is served as on an active table.
    super::pending_changes::served(&request.table_name);
    let meta = storage
        .get_table_metadata(&request.table_name)
        .await?
        .ok_or_else(|| table_not_found(&request.table_name))?;
    require_index(&meta, request.index_name.as_deref())?;
    let insights: Insights = table_records::load(storage, Kind::ContributorInsights, &meta)
        .await?
        .unwrap_or_default();
    let switch = insights.switch(request.index_name.as_deref());
    let (status, mode) = reported(switch);
    Ok(DescribeContributorInsightsResponse {
        table_name: request.table_name,
        index_name: request.index_name,
        contributor_insights_status: status,
        contributor_insights_mode: mode,
        last_update_date_time: switch.map(|s| s.last_update),
    })
}

/// The status and mode a switch reports: `DISABLED` and no mode until it is
/// first changed, and a mode only while enabled.
fn reported(switch: Option<&Switch>) -> (String, Option<String>) {
    match switch {
        Some(s) if s.status == ENABLED => (
            ENABLED.to_string(),
            Some(s.mode.clone().unwrap_or_else(|| DEFAULT_MODE.to_string())),
        ),
        _ => (DISABLED.to_string(), None),
    }
}

// ---------------------------------------------------------------------------
// UpdateContributorInsights
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct UpdateRaw {
    #[serde(rename = "TableName", default)]
    table_name: Option<String>,
    #[serde(rename = "IndexName", default)]
    index_name: Option<String>,
    #[serde(rename = "ContributorInsightsAction", default)]
    contributor_insights_action: Option<String>,
    #[serde(rename = "ContributorInsightsMode", default)]
    contributor_insights_mode: Option<String>,
}

#[derive(Debug, Default)]
pub struct UpdateContributorInsightsRequest {
    pub table_name: String,
    pub index_name: Option<String>,
    /// `ENABLE` or `DISABLE`.
    pub contributor_insights_action: String,
    /// `ACCESSED_AND_THROTTLED_KEYS` or `THROTTLED_KEYS`.
    pub contributor_insights_mode: Option<String>,
}

/// The faults in an update's action and mode, in the order the request
/// lists its members.
fn update_faults(index: Option<&str>, action: &str, mode: Option<&str>) -> Vec<String> {
    let mut faults = index_name_faults(index);
    if !ACTIONS.contains(&action) {
        faults.push(enum_fault(action, "contributorInsightsAction", &ACTIONS));
    }
    if let Some(mode) = mode
        && !MODES.contains(&mode)
    {
        faults.push(enum_fault(mode, "contributorInsightsMode", &MODES));
    }
    faults
}

impl<'de> Deserialize<'de> for UpdateContributorInsightsRequest {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let raw = UpdateRaw::deserialize(d)?;
        let Some(table_name) = raw.table_name else {
            return Err(serde::de::Error::custom(required("TableName")));
        };
        if let Some(msg) = crate::validation::control_table_name_rejection(&table_name) {
            return Err(serde::de::Error::custom(format!("VALIDATION:{msg}")));
        }
        let Some(action) = raw.contributor_insights_action else {
            return Err(serde::de::Error::custom(required(
                "ContributorInsightsAction",
            )));
        };
        let faults = update_faults(
            raw.index_name.as_deref(),
            &action,
            raw.contributor_insights_mode.as_deref(),
        );
        if let Some(msg) = crate::validation::format_validation_errors(&faults) {
            return Err(serde::de::Error::custom(format!("VALIDATION:{msg}")));
        }
        Ok(Self {
            table_name,
            index_name: raw.index_name,
            contributor_insights_action: action,
            contributor_insights_mode: raw.contributor_insights_mode,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UpdateContributorInsightsResponse {
    #[serde(rename = "TableName")]
    pub table_name: String,
    #[serde(rename = "IndexName", skip_serializing_if = "Option::is_none")]
    pub index_name: Option<String>,
    #[serde(rename = "ContributorInsightsStatus")]
    pub contributor_insights_status: String,
    #[serde(
        rename = "ContributorInsightsMode",
        skip_serializing_if = "Option::is_none"
    )]
    pub contributor_insights_mode: Option<String>,
}

pub async fn update<S: StorageBackend>(
    storage: &S,
    request: UpdateContributorInsightsRequest,
) -> Result<UpdateContributorInsightsResponse> {
    let mut request = request;
    resolve_table_name(&mut request.table_name)?;
    let faults = update_faults(
        request.index_name.as_deref(),
        &request.contributor_insights_action,
        request.contributor_insights_mode.as_deref(),
    );
    if let Some(msg) = crate::validation::format_validation_errors(&faults) {
        return Err(DynoxideError::ValidationException(msg));
    }
    super::pending_changes::served(&request.table_name);

    let switch = super::helpers::with_write_transaction(storage, async {
        // Read fresh under the write lock: the record names the table's id,
        // and another engine on the file may have replaced the table.
        let meta = storage
            .fresh_table_metadata(&request.table_name)
            .await?
            .ok_or_else(|| table_not_found(&request.table_name))?;
        require_index(&meta, request.index_name.as_deref())?;
        let mut insights: Insights = table_records::load(storage, Kind::ContributorInsights, &meta)
            .await?
            .unwrap_or_default();
        let enable = request.contributor_insights_action == "ENABLE";
        let switch = Switch {
            status: if enable { ENABLED } else { DISABLED }.to_string(),
            mode: if enable {
                request.contributor_insights_mode.clone()
            } else {
                None
            },
            last_update: super::setting_changes::now(storage),
        };
        match request.index_name.as_deref() {
            None => insights.table = Some(switch.clone()),
            Some(index) => {
                insights.indexes.insert(index.to_string(), switch.clone());
            }
        }
        table_records::store(storage, Kind::ContributorInsights, &meta, &insights).await?;
        Ok(switch)
    })
    .await?;

    // The switch is stored ENABLED, so every describe after this says so;
    // only this answer says ENABLING.
    let (mut status, mode) = reported(Some(&switch));
    if status == ENABLED {
        status = ENABLING.to_string();
    }
    Ok(UpdateContributorInsightsResponse {
        table_name: request.table_name,
        index_name: request.index_name,
        contributor_insights_status: status,
        contributor_insights_mode: mode,
    })
}

// ---------------------------------------------------------------------------
// ListContributorInsights
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct ListRaw {
    #[serde(rename = "TableName", default)]
    table_name: Option<String>,
    #[serde(rename = "NextToken", default)]
    next_token: Option<String>,
    #[serde(rename = "MaxResults", default)]
    max_results: Option<i64>,
}

#[derive(Debug, Default)]
pub struct ListContributorInsightsRequest {
    pub table_name: Option<String>,
    pub next_token: Option<String>,
    pub max_results: Option<i64>,
}

fn max_results_fault(max_results: Option<i64>) -> Option<String> {
    max_results.filter(|&n| n > MAX_RESULTS).map(|n| {
        format!(
            "Value '{n}' at 'maxResults' failed to satisfy constraint: Member must have value less than or equal to {MAX_RESULTS}"
        )
    })
}

impl<'de> Deserialize<'de> for ListContributorInsightsRequest {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let raw = ListRaw::deserialize(d)?;
        if let Some(table_name) = raw.table_name.as_deref()
            && let Some(msg) = crate::validation::control_table_name_rejection(table_name)
        {
            return Err(serde::de::Error::custom(format!("VALIDATION:{msg}")));
        }
        if let Some(fault) = max_results_fault(raw.max_results) {
            return Err(serde::de::Error::custom(format!(
                "VALIDATION:{}",
                crate::validation::envelope_message(&fault)
            )));
        }
        Ok(Self {
            table_name: raw.table_name,
            next_token: raw.next_token,
            max_results: raw.max_results,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ContributorInsightsSummary {
    #[serde(rename = "TableName")]
    pub table_name: String,
    #[serde(rename = "IndexName", skip_serializing_if = "Option::is_none")]
    pub index_name: Option<String>,
    #[serde(rename = "ContributorInsightsStatus")]
    pub contributor_insights_status: String,
    #[serde(
        rename = "ContributorInsightsMode",
        skip_serializing_if = "Option::is_none"
    )]
    pub contributor_insights_mode: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ListContributorInsightsResponse {
    #[serde(rename = "ContributorInsightsSummaries")]
    pub contributor_insights_summaries: Vec<ContributorInsightsSummary>,
    #[serde(rename = "NextToken", skip_serializing_if = "Option::is_none")]
    pub next_token: Option<String>,
}

/// The summaries for one table: the table, then each index in the table's
/// order, each only while it is on.
fn summaries_for(
    meta: &TableMetadata,
    insights: &Insights,
) -> Result<Vec<ContributorInsightsSummary>> {
    let entries = std::iter::once(None).chain(index_names(meta)?.into_iter().map(Some));
    Ok(entries
        .filter_map(|index| {
            let (status, mode) = reported(insights.switch(index.as_deref()));
            (status != DISABLED).then(|| ContributorInsightsSummary {
                table_name: meta.table_name.clone(),
                index_name: index,
                contributor_insights_status: status,
                contributor_insights_mode: mode,
            })
        })
        .collect())
}

pub async fn list<S: StorageBackend>(
    storage: &S,
    request: ListContributorInsightsRequest,
) -> Result<ListContributorInsightsResponse> {
    let mut request = request;
    if let Some(fault) = max_results_fault(request.max_results) {
        return Err(DynoxideError::ValidationException(
            crate::validation::envelope_message(&fault),
        ));
    }
    let limit = request
        .max_results
        .filter(|&n| n > 0)
        .unwrap_or(MAX_RESULTS) as usize;
    let start = match request.next_token.as_deref() {
        None => 0,
        Some(token) => token.parse::<usize>().map_err(|_| {
            DynoxideError::ValidationException(format!("Invalid NextToken: {token}"))
        })?,
    };

    let all = match request.table_name.as_mut() {
        Some(table_name) => {
            resolve_table_name(table_name)?;
            super::pending_changes::served(table_name);
            let meta = storage
                .get_table_metadata(table_name)
                .await?
                .ok_or_else(|| table_not_found(table_name))?;
            let insights: Insights = table_records::load(storage, Kind::ContributorInsights, &meta)
                .await?
                .unwrap_or_default();
            summaries_for(&meta, &insights)?
        }
        None => {
            let mut all = Vec::new();
            for listed in
                table_records::list::<Insights, _>(storage, Kind::ContributorInsights).await?
            {
                // A record left by an earlier table of the name is passed over.
                let Some(meta) = storage.get_table_metadata(&listed.table_name).await? else {
                    continue;
                };
                if super::table_id_of(&meta) != listed.table_id {
                    continue;
                }
                all.extend(summaries_for(&meta, &listed.record)?);
            }
            all
        }
    };

    let page: Vec<_> = all.iter().skip(start).take(limit).cloned().collect();
    let next = start + page.len();
    Ok(ListContributorInsightsResponse {
        contributor_insights_summaries: page,
        next_token: (next < all.len()).then(|| next.to_string()),
    })
}
