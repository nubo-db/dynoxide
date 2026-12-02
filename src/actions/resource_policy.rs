//! Resource-based policies: PutResourcePolicy, GetResourcePolicy and
//! DeleteResourcePolicy.
//!
//! Dynoxide has no IAM and enforces nothing: it keeps a table's policy and
//! its revision, as one of the table's records
//! ([`table_records`](super::table_records)), and answers the three
//! operations as DynamoDB does. A policy goes when its table is deleted.
//!
//! The ARN is read as a table's ARN on the control plane, so its region has
//! to be the request's; the account isn't checked. One that doesn't start
//! `arn:` is refused with `One or more parameter values were invalid: ARNs
//! must start with 'arn:': <arn>`, any other that isn't a table's with
//! `One or more parameter values were invalid: Invalid resource Arn: <arn>`,
//! and a table that doesn't exist with `ResourceNotFoundException`
//! `Requested resource not found: Table: <name> not found`.
//!
//! Following DynamoDB's documentation, not a capture: a stream's ARN
//! (`<table ARN>/stream/<label>`) takes a policy of its own, kept beside the
//! table's and going with the table, and an index's ARN is refused as not a
//! table's or a stream's. A stream ARN whose label none of the table's
//! streams has is answered as DescribeStream answers it,
//! `Requested resource not found: Stream: <arn> not found`, and a revision
//! condition on a stream names the stream ARN where a table's names the
//! table; neither wording is captured.
//!
//! A document of more than 20,480 bytes, counted as sent with its whitespace,
//! is refused. The document is stored compact, with `Version` and `Statement`
//! first and each statement's `Sid`, `Effect`, `Principal`, `Action` and
//! `Resource` first, each other key in the order it was sent, and a
//! statement's one-element `Action` array written as the string. Putting the
//! document that is attached again changes nothing and returns its revision.
//!
//! A revision is a time in milliseconds, later than the one before it.
//! `ExpectedRevisionId` makes a put or a delete conditional on the revision
//! attached, `NO_POLICY` standing for none, and a condition that doesn't hold
//! is refused with `PolicyNotFoundException`, its message saying what was
//! found. A delete with nothing attached and no condition, or `NO_POLICY`,
//! succeeds and returns no revision.
//!
//! Not from a capture, and inferred: a document that isn't a JSON object is
//! refused with `One or more parameter values were invalid: Invalid policy
//! document`, and the size is checked before the table is looked up.

use serde::{Deserialize, Serialize};

use super::table_records::{self, Kind};
use crate::errors::{DynoxideError, Result};
use crate::storage::TableMetadata;
use crate::storage_backend::StorageBackend;

/// The most bytes a document may have, as sent.
pub const MAX_POLICY_BYTES: usize = 20_480;

/// The `ExpectedRevisionId` that stands for "no policy attached".
pub const NO_POLICY: &str = "NO_POLICY";

const INVALID: &str = "One or more parameter values were invalid";

// ---------------------------------------------------------------------------
// The stored record
// ---------------------------------------------------------------------------

/// A table's policy record. After a delete the record stays, with no
/// document, so the next revision still comes after the last.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct PolicyRecord {
    /// The document as stored, compact and in the order described above.
    #[serde(rename = "Policy", default, skip_serializing_if = "Option::is_none")]
    policy: Option<String>,
    /// The revision of the attached document.
    #[serde(
        rename = "RevisionId",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    revision_id: Option<String>,
    /// The latest revision given out for the table, attached or not.
    #[serde(rename = "LastRevision", default)]
    last_revision: u64,
}

impl PolicyRecord {
    fn attached(&self) -> Option<(&str, &str)> {
        Some((self.policy.as_deref()?, self.revision_id.as_deref()?))
    }
}

// ---------------------------------------------------------------------------
// The document
// ---------------------------------------------------------------------------

/// A JSON value that keeps its objects' keys in the order they were read.
/// The crate's `serde_json` maps sort their keys, so the document is read
/// with this instead.
#[derive(Debug, Clone, PartialEq)]
enum Ordered {
    Null,
    Bool(bool),
    Number(serde_json::Number),
    String(String),
    Array(Vec<Ordered>),
    Object(Vec<(String, Ordered)>),
}

impl<'de> Deserialize<'de> for Ordered {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = Ordered;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a JSON value")
            }
            fn visit_unit<E>(self) -> std::result::Result<Ordered, E> {
                Ok(Ordered::Null)
            }
            fn visit_none<E>(self) -> std::result::Result<Ordered, E> {
                Ok(Ordered::Null)
            }
            fn visit_bool<E>(self, v: bool) -> std::result::Result<Ordered, E> {
                Ok(Ordered::Bool(v))
            }
            fn visit_i64<E>(self, v: i64) -> std::result::Result<Ordered, E> {
                Ok(Ordered::Number(v.into()))
            }
            fn visit_u64<E>(self, v: u64) -> std::result::Result<Ordered, E> {
                Ok(Ordered::Number(v.into()))
            }
            fn visit_f64<E: serde::de::Error>(self, v: f64) -> std::result::Result<Ordered, E> {
                serde_json::Number::from_f64(v)
                    .map(Ordered::Number)
                    .ok_or_else(|| E::custom("a number JSON can't hold"))
            }
            fn visit_str<E>(self, v: &str) -> std::result::Result<Ordered, E> {
                Ok(Ordered::String(v.to_string()))
            }
            fn visit_string<E>(self, v: String) -> std::result::Result<Ordered, E> {
                Ok(Ordered::String(v))
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> std::result::Result<Ordered, A::Error> {
                let mut items = Vec::new();
                while let Some(item) = seq.next_element()? {
                    items.push(item);
                }
                Ok(Ordered::Array(items))
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Ordered, A::Error> {
                let mut members = Vec::new();
                while let Some((key, value)) = map.next_entry::<String, Ordered>()? {
                    members.push((key, value));
                }
                Ok(Ordered::Object(members))
            }
        }
        d.deserialize_any(Visitor)
    }
}

impl Ordered {
    /// Write the value compact, keys in the order held.
    fn write(&self, out: &mut String) {
        match self {
            Ordered::Null => out.push_str("null"),
            Ordered::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
            Ordered::Number(n) => out.push_str(&n.to_string()),
            Ordered::String(s) => write_string(s, out),
            Ordered::Array(items) => {
                out.push('[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    item.write(out);
                }
                out.push(']');
            }
            Ordered::Object(members) => {
                out.push('{');
                for (i, (key, value)) in members.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    write_string(key, out);
                    out.push(':');
                    value.write(out);
                }
                out.push('}');
            }
        }
    }
}

fn write_string(s: &str, out: &mut String) {
    // serde_json's string writer: quotes, backslashes and control characters
    // escaped, everything else, `/` included, as it is.
    out.push_str(&serde_json::to_string(s).unwrap_or_default());
}

/// `members` with the keys in `first` moved to the front in that order, the
/// rest after them as they were.
fn keys_first(members: Vec<(String, Ordered)>, first: &[&str]) -> Vec<(String, Ordered)> {
    let (mut named, rest): (Vec<_>, Vec<_>) = members
        .into_iter()
        .partition(|(key, _)| first.contains(&key.as_str()));
    named.sort_by_key(|(key, _)| first.iter().position(|f| f == key));
    named.extend(rest);
    named
}

/// A statement as stored: its keys ordered and a one-element `Action` array
/// written as the string.
fn stored_statement(statement: Ordered) -> Ordered {
    let Ordered::Object(members) = statement else {
        return statement;
    };
    let members = members
        .into_iter()
        .map(|(key, value)| match (key.as_str(), value) {
            ("Action", Ordered::Array(mut actions)) if actions.len() == 1 => {
                (key, actions.remove(0))
            }
            (_, value) => (key, value),
        })
        .collect();
    Ordered::Object(keys_first(
        members,
        &["Sid", "Effect", "Principal", "Action", "Resource"],
    ))
}

/// The document as DynamoDB stores it, or `None` when it isn't a JSON
/// object.
fn stored_document(sent: &str) -> Option<String> {
    let Ordered::Object(members) = serde_json::from_str::<Ordered>(sent).ok()? else {
        return None;
    };
    let members = members
        .into_iter()
        .map(|(key, value)| match (key.as_str(), value) {
            ("Statement", Ordered::Array(statements)) => (
                key,
                Ordered::Array(statements.into_iter().map(stored_statement).collect()),
            ),
            ("Statement", statement @ Ordered::Object(_)) => (key, stored_statement(statement)),
            (_, value) => (key, value),
        })
        .collect();
    let mut out = String::with_capacity(sent.len());
    Ordered::Object(keys_first(members, &["Version", "Statement"])).write(&mut out);
    Some(out)
}

// ---------------------------------------------------------------------------
// Shared checks
// ---------------------------------------------------------------------------

/// What a `ResourceArn` names: a table, or one of its streams.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Resource {
    table_name: String,
    /// The stream's label, for a stream's ARN.
    stream_label: Option<String>,
}

impl Resource {
    /// How a revision condition names the resource: the table by name, a
    /// stream by its ARN.
    fn named(&self, resource_arn: &str) -> String {
        match self.stream_label {
            None => format!("table {}", self.table_name),
            Some(_) => format!("stream {resource_arn}"),
        }
    }
}

/// What `resource_arn` names, or the validation error for one that isn't a
/// table's or a stream's ARN. An index's ARN is neither.
fn resource_of(resource_arn: &str) -> Result<Resource> {
    if !crate::table_arn::is_arn(resource_arn) {
        return Err(DynoxideError::ValidationException(format!(
            "{INVALID}: ARNs must start with 'arn:': {resource_arn}"
        )));
    }
    let invalid = || {
        DynoxideError::ValidationException(format!(
            "{INVALID}: Invalid resource Arn: {resource_arn}"
        ))
    };
    let (table_arn, stream_label) = match resource_arn.split_once("/stream/") {
        Some((table_arn, label)) if !label.is_empty() && !label.contains('/') => {
            (table_arn, Some(label.to_string()))
        }
        Some(_) => return Err(invalid()),
        None => (resource_arn, None),
    };
    crate::table_arn::read(table_arn, crate::table_arn::Plane::Control)
        .map(|arn| Resource {
            table_name: arn.table_name.to_string(),
            stream_label,
        })
        .map_err(|_| invalid())
}

fn stream_not_found(resource_arn: &str) -> DynoxideError {
    DynoxideError::ResourceNotFoundException(format!(
        "Requested resource not found: Stream: {resource_arn} not found"
    ))
}

/// The policies of a table's streams, by label.
type StreamPolicies = std::collections::BTreeMap<String, PolicyRecord>;

fn table_not_found(table_name: &str) -> DynoxideError {
    DynoxideError::ResourceNotFoundException(format!(
        "Requested resource not found: Table: {table_name} not found"
    ))
}

fn policy_not_found(detail: &str) -> DynoxideError {
    DynoxideError::PolicyNotFoundException(format!(
        "Resource-based policy not found for the provided ResourceArn: {detail}"
    ))
}

/// Refuse a write whose `ExpectedRevisionId` doesn't match what is attached.
/// `named` is how the message names the resource, `table <name>` or
/// `stream <arn>`.
fn check_expected(expected: Option<&str>, record: &PolicyRecord, named: &str) -> Result<()> {
    let Some(expected) = expected else {
        return Ok(());
    };
    match record.attached() {
        None if expected == NO_POLICY => Ok(()),
        None => Err(policy_not_found(&format!(
            "Requested update for policy with revision id {expected}, but {named} has no \
             associated policy."
        ))),
        Some((_, current)) if current == expected => Ok(()),
        Some((_, current)) => Err(policy_not_found(&format!(
            "Requested update for policy with revision id {expected}, but the policy \
             associated to target {named} has revision id {current}."
        ))),
    }
}

fn required(member: &str) -> String {
    format!(
        "VALIDATION:1 validation error detected: Value null at '{member}' failed to satisfy \
         constraint: Member must not be null"
    )
}

/// The resource's policy record as `meta`'s table holds it, with the
/// policies of all its streams for a stream. A stream label none of the
/// table's streams has is not found.
async fn load_record<S: StorageBackend>(
    storage: &S,
    meta: &TableMetadata,
    resource: &Resource,
    resource_arn: &str,
) -> Result<(PolicyRecord, StreamPolicies)> {
    let Some(label) = resource.stream_label.as_deref() else {
        let record = table_records::load(storage, Kind::ResourcePolicy, meta)
            .await?
            .unwrap_or_default();
        return Ok((record, StreamPolicies::new()));
    };
    let streams = storage.table_streams(&resource.table_name).await?;
    if !streams.iter().any(|stream| stream.label == label) {
        return Err(stream_not_found(resource_arn));
    }
    let policies: StreamPolicies = table_records::load(storage, Kind::StreamPolicies, meta)
        .await?
        .unwrap_or_default();
    let record = policies.get(label).cloned().unwrap_or_default();
    Ok((record, policies))
}

/// Store `record` as the resource's policy record.
async fn store_record<S: StorageBackend>(
    storage: &S,
    meta: &TableMetadata,
    resource: &Resource,
    record: PolicyRecord,
    mut policies: StreamPolicies,
) -> Result<()> {
    match resource.stream_label.as_deref() {
        None => table_records::store(storage, Kind::ResourcePolicy, meta, &record).await,
        Some(label) => {
            policies.insert(label.to_string(), record);
            table_records::store(storage, Kind::StreamPolicies, meta, &policies).await
        }
    }
}

/// The table, read fresh under the write lock, and the resource's policy
/// record.
async fn current<S: StorageBackend>(
    storage: &S,
    resource: &Resource,
    resource_arn: &str,
) -> Result<(TableMetadata, PolicyRecord, StreamPolicies)> {
    let meta = storage
        .fresh_table_metadata(&resource.table_name)
        .await?
        .ok_or_else(|| table_not_found(&resource.table_name))?;
    let (record, policies) = load_record(storage, &meta, resource, resource_arn).await?;
    Ok((meta, record, policies))
}

// ---------------------------------------------------------------------------
// PutResourcePolicy
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct PutRaw {
    #[serde(rename = "ResourceArn", default)]
    resource_arn: Option<String>,
    #[serde(rename = "Policy", default)]
    policy: Option<String>,
    #[serde(rename = "ExpectedRevisionId", default)]
    expected_revision_id: Option<String>,
    #[serde(rename = "ConfirmRemoveSelfResourceAccess", default)]
    confirm_remove_self_resource_access: Option<bool>,
}

#[derive(Debug, Default)]
pub struct PutResourcePolicyRequest {
    pub resource_arn: String,
    pub policy: String,
    pub expected_revision_id: Option<String>,
    /// Accepted and ignored: Dynoxide enforces no policy, so none can lock
    /// the caller out.
    pub confirm_remove_self_resource_access: Option<bool>,
}

impl<'de> Deserialize<'de> for PutResourcePolicyRequest {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let raw = PutRaw::deserialize(d)?;
        let Some(resource_arn) = raw.resource_arn else {
            return Err(serde::de::Error::custom(required("resourceArn")));
        };
        let Some(policy) = raw.policy else {
            return Err(serde::de::Error::custom(required("policy")));
        };
        Ok(Self {
            resource_arn,
            policy,
            expected_revision_id: raw.expected_revision_id,
            confirm_remove_self_resource_access: raw.confirm_remove_self_resource_access,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PutResourcePolicyResponse {
    #[serde(rename = "RevisionId")]
    pub revision_id: String,
}

pub async fn put<S: StorageBackend>(
    storage: &S,
    request: PutResourcePolicyRequest,
) -> Result<PutResourcePolicyResponse> {
    let resource = resource_of(&request.resource_arn)?;
    let table_name = resource.table_name.clone();
    if request.policy.len() > MAX_POLICY_BYTES {
        return Err(DynoxideError::ValidationException(format!(
            "{INVALID}: Maximum policy size of {MAX_POLICY_BYTES} bytes exceeded"
        )));
    }
    let document = stored_document(&request.policy).ok_or_else(|| {
        DynoxideError::ValidationException(format!("{INVALID}: Invalid policy document"))
    })?;
    super::pending_changes::served(&table_name);

    let revision = super::helpers::with_write_transaction(storage, async {
        let (meta, mut record, policies) =
            current(storage, &resource, &request.resource_arn).await?;
        check_expected(
            request.expected_revision_id.as_deref(),
            &record,
            &resource.named(&request.resource_arn),
        )?;
        if let Some((attached, revision)) = record.attached()
            && attached == document
        {
            return Ok(revision.to_string());
        }
        let now_ms = (storage.clock().now_unix_secs_f64() * 1000.0).floor() as u64;
        let revision = now_ms.max(record.last_revision + 1);
        record = PolicyRecord {
            policy: Some(document.clone()),
            revision_id: Some(revision.to_string()),
            last_revision: revision,
        };
        store_record(storage, &meta, &resource, record, policies).await?;
        Ok(revision.to_string())
    })
    .await?;

    Ok(PutResourcePolicyResponse {
        revision_id: revision,
    })
}

// ---------------------------------------------------------------------------
// GetResourcePolicy
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct ArnRaw {
    #[serde(rename = "ResourceArn", default)]
    resource_arn: Option<String>,
}

#[derive(Debug, Default)]
pub struct GetResourcePolicyRequest {
    pub resource_arn: String,
}

impl<'de> Deserialize<'de> for GetResourcePolicyRequest {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let raw = ArnRaw::deserialize(d)?;
        let Some(resource_arn) = raw.resource_arn else {
            return Err(serde::de::Error::custom(required("resourceArn")));
        };
        Ok(Self { resource_arn })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GetResourcePolicyResponse {
    #[serde(rename = "Policy")]
    pub policy: String,
    #[serde(rename = "RevisionId")]
    pub revision_id: String,
}

pub async fn get<S: StorageBackend>(
    storage: &S,
    request: GetResourcePolicyRequest,
) -> Result<GetResourcePolicyResponse> {
    let resource = resource_of(&request.resource_arn)?;
    let table_name = resource.table_name.as_str();
    super::pending_changes::served(table_name);
    let meta = storage
        .get_table_metadata(table_name)
        .await?
        .ok_or_else(|| table_not_found(table_name))?;
    let (record, _) = load_record(storage, &meta, &resource, &request.resource_arn).await?;
    match record.attached() {
        Some((policy, revision)) => Ok(GetResourcePolicyResponse {
            policy: policy.to_string(),
            revision_id: revision.to_string(),
        }),
        None => Err(policy_not_found(&request.resource_arn)),
    }
}

// ---------------------------------------------------------------------------
// DeleteResourcePolicy
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct DeleteRaw {
    #[serde(rename = "ResourceArn", default)]
    resource_arn: Option<String>,
    #[serde(rename = "ExpectedRevisionId", default)]
    expected_revision_id: Option<String>,
}

#[derive(Debug, Default)]
pub struct DeleteResourcePolicyRequest {
    pub resource_arn: String,
    pub expected_revision_id: Option<String>,
}

impl<'de> Deserialize<'de> for DeleteResourcePolicyRequest {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let raw = DeleteRaw::deserialize(d)?;
        let Some(resource_arn) = raw.resource_arn else {
            return Err(serde::de::Error::custom(required("resourceArn")));
        };
        Ok(Self {
            resource_arn,
            expected_revision_id: raw.expected_revision_id,
        })
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DeleteResourcePolicyResponse {
    /// The revision removed. Absent when nothing was attached.
    #[serde(rename = "RevisionId", skip_serializing_if = "Option::is_none")]
    pub revision_id: Option<String>,
}

pub async fn delete<S: StorageBackend>(
    storage: &S,
    request: DeleteResourcePolicyRequest,
) -> Result<DeleteResourcePolicyResponse> {
    let resource = resource_of(&request.resource_arn)?;
    super::pending_changes::served(&resource.table_name);

    let revision = super::helpers::with_write_transaction(storage, async {
        let (meta, record, policies) = current(storage, &resource, &request.resource_arn).await?;
        check_expected(
            request.expected_revision_id.as_deref(),
            &record,
            &resource.named(&request.resource_arn),
        )?;
        let Some((_, revision)) = record.attached() else {
            return Ok(None);
        };
        let revision = revision.to_string();
        let emptied = PolicyRecord {
            policy: None,
            revision_id: None,
            last_revision: record.last_revision,
        };
        store_record(storage, &meta, &resource, emptied, policies).await?;
        Ok(Some(revision))
    })
    .await?;

    Ok(DeleteResourcePolicyResponse {
        revision_id: revision,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_document_is_stored_compact_in_the_fixed_order() {
        let sent = r#"{
  "Statement": [
    {"Resource": "arn:aws:dynamodb:r:1:table/t", "Condition": {"b": 1, "a": 2},
     "Action": ["dynamodb:Query"], "Principal": {"AWS": "x"}, "Effect": "Allow", "Sid": "s"}
  ],
  "Id": "first",
  "Version": "2012-10-17"
}"#;
        assert_eq!(
            stored_document(sent).unwrap(),
            r#"{"Version":"2012-10-17","Statement":[{"Sid":"s","Effect":"Allow","Principal":{"AWS":"x"},"Action":"dynamodb:Query","Resource":"arn:aws:dynamodb:r:1:table/t","Condition":{"b":1,"a":2}}],"Id":"first"}"#
        );
    }

    #[test]
    fn storing_a_stored_document_changes_nothing() {
        let once = stored_document(
            r#"{"Version":"2012-10-17","Statement":[{"Action":["a","b"],"Sid":"x/y"}]}"#,
        )
        .unwrap();
        assert_eq!(stored_document(&once).unwrap(), once);
        // Two actions stay an array, and a slash is not escaped.
        assert_eq!(
            once,
            r#"{"Version":"2012-10-17","Statement":[{"Sid":"x/y","Action":["a","b"]}]}"#
        );
    }

    #[test]
    fn a_stream_arn_names_its_table_and_label_and_an_index_arn_is_refused() {
        let table = crate::streams::table_arn("Orders");
        assert_eq!(
            resource_of(&table).unwrap(),
            Resource {
                table_name: "Orders".into(),
                stream_label: None
            }
        );
        assert_eq!(
            resource_of(&format!("{table}/stream/2026-01-01T00:00:00.000")).unwrap(),
            Resource {
                table_name: "Orders".into(),
                stream_label: Some("2026-01-01T00:00:00.000".into())
            }
        );
        for refused in [
            format!("{table}/index/byStatus"),
            format!("{table}/stream/"),
            format!("{table}/stream/a/b"),
        ] {
            let err = resource_of(&refused).unwrap_err().to_string();
            assert!(err.contains("Invalid resource Arn"), "{refused}: {err}");
        }
    }

    #[test]
    fn a_document_that_is_not_an_object_is_not_stored() {
        assert_eq!(stored_document("[]"), None);
        assert_eq!(stored_document("{"), None);
        assert_eq!(stored_document("\"policy\""), None);
    }
}
