//! The SearchVectors operation: exact brute-force KNN over a vector index's
//! shadow table.
//!
//! Validation ordering and every pinned error string come from real DynamoDB
//! behaviour captured in eu-west-2 on 2026-08-11, with follow-up captures on
//! 2026-08-12 and 2026-08-13 that were byte-identical in eu-west-2 and
//! us-east-1. Where the captures are silent (noted inline) the behaviour
//! follows the Query family's conventions.
//!
//! Scoring follows the captured precision rule: elements are f32 (the
//! index's storage precision), but all accumulation and the full score
//! computation run in f64, and the final score saturates to the f32 range,
//! so a score that would overflow f32 reports exactly f32::MAX or -f32::MAX,
//! never infinity or NaN (captured from real DynamoDB (eu-west-2 and
//! us-east-1, 2026-08-13)). The zero-magnitude COSINE operand keeps its
//! defined answer (exactly 1.0, captured) for true zero vectors only; an
//! operand whose f32 squares would underflow scores normally under the f64
//! accumulation. Equal scores order by score then
//! base-table primary key; real DynamoDB's tie order is non-deterministic
//! (three identical calls returned three orderings, captured 2026-08-12), so
//! a deterministic local order is a benign documented divergence.

use crate::actions::helpers;
use crate::actions::vector_index::{
    hash_attr, parse_attr_defs, parse_vector_defs, scalar_type_str,
};
use crate::actions::vector_lifecycle::VectorIndexLifecycle;
use crate::errors::{DynoxideError, Result};
use crate::expressions;
use crate::expressions::PathElement;
use crate::expressions::condition::{CompOp, ConditionExpr, Operand};
use crate::storage_backend::{IndexKind, StorageBackend, VectorCandidateRow};
use crate::types::{AttributeValue, Item};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// Internal deserialisation struct for detecting missing fields.
///
/// The four required members are declared in the order DynamoDB names them
/// when more than one is missing: IndexName, SearchVector, TableName, TopK
/// (captured eu-west-2 and us-east-1, 23 October 2026). Serde reports the
/// first missing field in declaration order, so the order is load-bearing.
#[derive(Debug, Default, Deserialize)]
struct SearchVectorsRequestRaw {
    /// Required: a missing IndexName, SearchVector, TableName or TopK gets
    /// serde's own "missing field `IndexName` at line 1 column N", which is
    /// DynamoDB's answer too (captured 2026-10-09, six of six regions, and for
    /// TableName eu-west-2 and us-east-1, 9 October 2026), ahead of any
    /// member constraint.
    #[serde(rename = "IndexName")]
    index_name: String,
    /// A bare JSON array of number attribute values, not wrapped in `L`
    /// (confirmed on the wire against the AWS SDK's serialisation).
    #[serde(rename = "SearchVector", deserialize_with = "strict_values::vector")]
    search_vector: Vec<serde_json::Value>,
    #[serde(rename = "TableName")]
    table_name: String,
    /// Deserialised as i32 so a fractional or out-of-i32-range value rejects
    /// inside serde with the raw serde-style SerializationException message
    /// real DynamoDB returns for a fractional TopK: "invalid type: floating
    /// point `3.5`, expected i32 at line 1 column N", captured from real
    /// DynamoDB (eu-west-2 and us-east-1, 2026-08-13). See
    /// `serde_errors::map_serde_to_dynamodb_message` for the pass-through.
    #[serde(rename = "TopK")]
    top_k: i32,
    #[serde(rename = "SearchConditionExpression", default)]
    search_condition_expression: Option<String>,
    #[serde(rename = "ProjectionExpression", default)]
    projection_expression: Option<String>,
    #[serde(
        rename = "ExpressionAttributeNames",
        default,
        deserialize_with = "crate::empty_names::deserialize_names"
    )]
    expression_attribute_names: Option<HashMap<String, String>>,
    #[serde(
        rename = "ExpressionAttributeValues",
        default,
        deserialize_with = "strict_values::value_map"
    )]
    expression_attribute_values: Option<Vec<(String, serde_json::Value)>>,
    #[serde(rename = "ReturnConsumedCapacity", default)]
    return_consumed_capacity: Option<String>,
}

/// SearchVectors' strict reading of attribute values.
///
/// DynamoDB's SearchVectors deserialiser reads each value as a tagged type,
/// one member at a time, unlike the other operations, which look at a value
/// whole. Everything here was captured from the search endpoint in eu-west-2
/// and us-east-1 on 23 October 2026:
///
/// - A value that is null, has no member or a second one, or is a number, a
///   boolean or a list, at the top or inside a list or map, is a
///   SerializationException with no message.
/// - A member holding the wrong JSON type quotes the deserialiser, position
///   included: "invalid type: integer `1`, expected a string at line 1 column
///   N". B and BS name their type "a Base64-encoded string".
/// - A member DynamoDB does not know, or a bare string where a value belongs,
///   is a ValidationException listing the members it does know, including the
///   six it keeps for itself (see [`INTERNAL_TYPES`]).
///
/// Only the shape is checked here: the value comes back as JSON, for the
/// request decoder to check once the members it reports first are clean.
mod strict_values {
    use serde::Deserialize;
    use serde::de::{self, Deserializer, MapAccess, SeqAccess, Unexpected, Visitor};
    use serde_json::Value;
    use std::collections::HashMap;
    use std::fmt;

    /// The members DynamoDB's deserialiser knows, in the order it lists them.
    const VARIANTS: &[&str] = &[
        "B",
        "BOOL",
        "BS",
        "DECIMAL",
        "DECIMALSET",
        "DOUBLE",
        "DOUBLESET",
        "INT",
        "INTSET",
        "L",
        "M",
        "N",
        "NS",
        "NULL",
        "S",
        "SS",
    ];

    /// The members DynamoDB reads but does not accept in a request, refused as
    /// "This type mapping is not supported" once the value has been read.
    pub(super) const INTERNAL_TYPES: &[&str] = &[
        "DECIMAL",
        "DECIMALSET",
        "DOUBLE",
        "DOUBLESET",
        "INT",
        "INTSET",
    ];

    /// The SerializationException with no message a shapeless value gets.
    fn shapeless<E: de::Error>() -> E {
        E::custom(crate::serde_errors::SERIALIZATION_MARKER)
    }

    /// An attribute value's JSON, checked member by member.
    struct Shape;

    /// A value, wherever one belongs: shaped, kept as JSON.
    struct Element(Value);

    impl<'de> Deserialize<'de> for Element {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            deserializer.deserialize_any(Shape).map(Element)
        }
    }

    /// B and BS members, whose type DynamoDB names as a Base64-encoded string.
    struct Base64Text(String);

    impl<'de> Deserialize<'de> for Base64Text {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            struct Text;
            impl Visitor<'_> for Text {
                type Value = String;
                fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                    f.write_str("a Base64-encoded string")
                }
                fn visit_str<E: de::Error>(self, v: &str) -> Result<String, E> {
                    Ok(v.to_string())
                }
            }
            deserializer.deserialize_string(Text).map(Base64Text)
        }
    }

    impl<'de> Visitor<'de> for Shape {
        type Value = Value;

        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("an attribute value")
        }

        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
            let Some(member) = map.next_key::<String>()? else {
                return Err(shapeless());
            };
            let value = match member.as_str() {
                "S" | "N" | "INT" | "DECIMAL" | "DOUBLE" => Value::String(map.next_value()?),
                "B" => Value::String(map.next_value::<Base64Text>()?.0),
                "BOOL" | "NULL" => Value::Bool(map.next_value()?),
                "SS" | "NS" | "INTSET" | "DECIMALSET" | "DOUBLESET" => {
                    Value::from(map.next_value::<Vec<String>>()?)
                }
                "BS" => Value::from(
                    map.next_value::<Vec<Base64Text>>()?
                        .into_iter()
                        .map(|text| text.0)
                        .collect::<Vec<_>>(),
                ),
                "L" => Value::Array(
                    map.next_value::<Vec<Element>>()?
                        .into_iter()
                        .map(|element| element.0)
                        .collect(),
                ),
                "M" => Value::Object(
                    map.next_value::<HashMap<String, Element>>()?
                        .into_iter()
                        .map(|(name, element)| (name, element.0))
                        .collect(),
                ),
                _ => return Err(de::Error::unknown_variant(&member, VARIANTS)),
            };
            if map.next_key::<de::IgnoredAny>()?.is_some() {
                return Err(shapeless());
            }
            let mut object = serde_json::Map::new();
            object.insert(member, value);
            Ok(Value::Object(object))
        }

        /// A bare string is read as a member's name with no value.
        fn visit_str<E: de::Error>(self, v: &str) -> Result<Value, E> {
            if VARIANTS.contains(&v) {
                Err(E::invalid_type(Unexpected::UnitVariant, &"newtype variant"))
            } else {
                Err(E::unknown_variant(v, VARIANTS))
            }
        }

        fn visit_unit<E: de::Error>(self) -> Result<Value, E> {
            Err(shapeless())
        }
        fn visit_bool<E: de::Error>(self, _: bool) -> Result<Value, E> {
            Err(shapeless())
        }
        fn visit_i64<E: de::Error>(self, _: i64) -> Result<Value, E> {
            Err(shapeless())
        }
        fn visit_u64<E: de::Error>(self, _: u64) -> Result<Value, E> {
            Err(shapeless())
        }
        fn visit_f64<E: de::Error>(self, _: f64) -> Result<Value, E> {
            Err(shapeless())
        }
        fn visit_seq<A: SeqAccess<'de>>(self, _: A) -> Result<Value, A::Error> {
            Err(shapeless())
        }
    }

    /// SearchVector, each element read strictly.
    pub(super) fn vector<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<Value>, D::Error> {
        let values = Vec::<Element>::deserialize(deserializer)?;
        Ok(values.into_iter().map(|value| value.0).collect())
    }

    /// ExpressionAttributeValues, each value read strictly, in the order
    /// written. A null map reads as absent.
    pub(super) fn value_map<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<Vec<(String, Value)>>, D::Error> {
        struct Values;
        impl<'de> Visitor<'de> for Values {
            type Value = Vec<(String, Value)>;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("a map")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut values = Vec::new();
                while let Some((name, value)) = map.next_entry::<String, Element>()? {
                    values.push((name, value.0));
                }
                Ok(values)
            }
        }
        struct Present;
        impl<'de> Visitor<'de> for Present {
            type Value = Option<Vec<(String, Value)>>;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("a map")
            }
            fn visit_none<E: de::Error>(self) -> Result<Self::Value, E> {
                Ok(None)
            }
            fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                Ok(None)
            }
            fn visit_some<D: Deserializer<'de>>(self, d: D) -> Result<Self::Value, D::Error> {
                d.deserialize_map(Values).map(Some)
            }
        }
        deserializer.deserialize_option(Present)
    }
}

/// Check one expression value DynamoDB has read, as SearchVectors checks it
/// after the members it reports first: a member it keeps for itself, an empty
/// set, then whatever the shared decoder refuses (a number it cannot read, a
/// NULL that is not true). The refusals are bare, with no key named (captured
/// eu-west-2 and us-east-1, 23 October 2026). The error carries the marker
/// prefix the shared decoder uses, for [`crate::serde_errors`] to classify.
fn read_expression_value(raw: serde_json::Value) -> std::result::Result<AttributeValue, String> {
    if let Some(object) = raw.as_object() {
        if object
            .keys()
            .any(|member| strict_values::INTERNAL_TYPES.contains(&member.as_str()))
        {
            return Err(format!(
                "{}This type mapping is not supported",
                crate::serde_errors::VALIDATION_MARKER
            ));
        }
        if let Some(refusal) = object
            .iter()
            .find_map(|(member, value)| crate::types::empty_set_refusal(member, value))
        {
            return Err(format!(
                "{}{refusal}",
                crate::serde_errors::VALIDATION_MARKER
            ));
        }
    }
    AttributeValue::deserialize(raw).map_err(|e| e.to_string())
}

/// Read a search vector element DynamoDB has read: anything but a number is
/// refused when the vector is checked, so only a number's text is kept.
fn read_vector_element(raw: serde_json::Value) -> Option<AttributeValue> {
    match raw {
        serde_json::Value::Object(mut object) if object.len() == 1 => match object.remove("N") {
            Some(serde_json::Value::String(n)) => Some(AttributeValue::N(n)),
            _ => None,
        },
        _ => None,
    }
}

/// A SearchVectors request.
#[derive(Debug, Default)]
pub struct SearchVectorsRequest {
    pub table_name: String,
    pub index_name: String,
    /// The query vector as wire-shaped attribute values; validated against
    /// the index in `execute`.
    pub search_vector: Vec<AttributeValue>,
    pub top_k: i64,
    pub search_condition_expression: Option<String>,
    pub projection_expression: Option<String>,
    pub expression_attribute_names: Option<HashMap<String, String>>,
    pub expression_attribute_values: Option<HashMap<String, AttributeValue>>,
    pub return_consumed_capacity: Option<String>,
}

/// The IndexName, SearchVector and TopK member constraints, in the order they
/// are reported.
///
/// The one copy, asked by the request decoder and by `execute`, so a request
/// built in Rust meets the same checks and gets the same words as one decoded
/// from a body.
///
/// The short-name rejection carries no value echo and spells the member path
/// 'IndexName' (captured from real DynamoDB, eu-west-2 and us-east-1,
/// 2026-08-13). The upper bound mirrors the 255 the CreateTable family
/// enforces; its wording for this operation is uncaptured beyond the no-echo
/// form the captured lower bound establishes. An empty vector rejects in the
/// same no-echo, 'SearchVector' member-path form (captured from real
/// DynamoDB, eu-west-2 and us-east-1, 2026-08-13).
///
/// TopK below 1 rejects at the request-model layer, in the newer layer's
/// wording with no value echo (captured 2026-10-09, six of six regions). Only
/// the lower bound lives here: 101 rejects bare at the operation layer with
/// its own captured message, and non-integer values never reach this point
/// (the i32 field rejects them inside serde).
fn member_constraint_errors(index_name: &str, search_vector_len: usize, top_k: i64) -> Vec<String> {
    let mut errors = Vec::new();
    if index_name.len() < 3 {
        errors.push(
            "Value at 'IndexName' failed to satisfy constraint: \
             Member must have length greater than or equal to 3"
                .to_string(),
        );
    } else if index_name.len() > 255 {
        errors.push(
            "Value at 'IndexName' failed to satisfy constraint: \
             Member must have length less than or equal to 255"
                .to_string(),
        );
    }
    if search_vector_len == 0 {
        errors.push(
            "Value at 'SearchVector' failed to satisfy constraint: \
             Member must have length greater than or equal to 1"
                .to_string(),
        );
    }
    if top_k < 1 {
        errors.push(
            "Value at 'TopK' failed to satisfy constraint: \
             Member must have value greater than or equal to 1"
                .to_string(),
        );
    }
    errors
}

impl<'de> serde::Deserialize<'de> for SearchVectorsRequest {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        // A member holding the wrong JSON type, an explicit null for a required
        // member included, is refused by DynamoDB's strict deserialiser as a
        // SerializationException quoting it, position included: "invalid type:
        // null, expected a string at line 1 column N" (captured eu-west-2 and
        // us-east-1, 9 and 23 October 2026). Every other operation maps these
        // to its own words, so the pass-through is made here rather than in the
        // shared decoder. A null optional member reads as absent, as it does on
        // DynamoDB.
        // An integer TopK beyond i32 is quoted the same way, as a
        // ValidationException (captured eu-west-2 and us-east-1, 23 October
        // 2026).
        let raw = SearchVectorsRequestRaw::deserialize(deserializer).map_err(|e| {
            let msg = e.to_string();
            let marker = if msg.starts_with("invalid type: ") {
                crate::serde_errors::SERIALIZATION_AS_READ_MARKER
            } else if msg.starts_with("invalid value: ") {
                crate::serde_errors::VALIDATION_AS_READ_MARKER
            } else if msg.starts_with("invalid length ") {
                // A body given as an array, read by position and running
                // short. No capture covers SearchVectors here, so it keeps the
                // answer it has given all along, where the other operations
                // refuse an array body with no message.
                return serde::de::Error::custom(format!(
                    "{}Start of structure or map found where not expected",
                    crate::serde_errors::SERIALIZATION_MARKER
                ));
            } else {
                return e;
            };
            serde::de::Error::custom(format!("{marker}{msg}"))
        })?;
        use crate::validation::format_validation_errors;

        // An empty table name is the newer validation layer's own check,
        // reported on its own (captured 2026-10-09, six of six regions that
        // serve SearchVectors). A missing one never gets this far.
        if raw.table_name.is_empty() {
            return Err(serde::de::Error::custom(format!(
                "VALIDATION:{}",
                crate::validation::envelope_message(crate::validation::EMPTY_TABLE_NAME_REJECTION)
            )));
        }

        let errors = member_constraint_errors(
            &raw.index_name,
            raw.search_vector.len(),
            i64::from(raw.top_k),
        );

        if let Some(msg) = format_validation_errors(&errors) {
            return Err(serde::de::Error::custom(format!("VALIDATION:{msg}")));
        }

        // A table name that breaks its constraints comes after those members
        // and ahead of ReturnConsumedCapacity, without the envelope, one error
        // per name (captured 2026-10-09, six of six regions).
        if let Some(msg) = crate::validation::first_table_name_error(&raw.table_name) {
            return Err(serde::de::Error::custom(format!("VALIDATION:{msg}")));
        }

        if let Some(e) = return_consumed_capacity_error(raw.return_consumed_capacity.as_deref()) {
            return Err(serde::de::Error::custom(format!("VALIDATION:{e}")));
        }

        // Then the TopK ceiling, the search vector and the expression values,
        // as `execute` checks a request built in Rust.
        if let Some(e) = top_k_ceiling_error(i64::from(raw.top_k)) {
            return Err(serde::de::Error::custom(format!("VALIDATION:{e}")));
        }
        let search_vector = raw
            .search_vector
            .into_iter()
            .map(read_vector_element)
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| {
                serde::de::Error::custom(format!("VALIDATION:{}", invalid_search_vector()))
            })?;
        search_vector_floats(&search_vector)
            .map_err(|e| serde::de::Error::custom(format!("VALIDATION:{e}")))?;
        let expression_attribute_values = raw
            .expression_attribute_values
            .map(|values| {
                values
                    .into_iter()
                    .map(|(name, value)| Ok((name, read_expression_value(value)?)))
                    .collect::<std::result::Result<HashMap<_, _>, String>>()
            })
            .transpose()
            .map_err(serde::de::Error::custom)?;

        Ok(SearchVectorsRequest {
            table_name: raw.table_name,
            index_name: raw.index_name,
            search_vector,
            top_k: i64::from(raw.top_k),
            search_condition_expression: raw.search_condition_expression,
            projection_expression: raw.projection_expression,
            expression_attribute_names: raw.expression_attribute_names,
            expression_attribute_values,
            return_consumed_capacity: raw.return_consumed_capacity,
        })
    }
}

/// A SearchVectors response: ranked results, best first. `SearchResults` is
/// the response's only data key; there is no pagination surface (captured).
///
/// `ConsumedCapacity` carries request bytes alone, with no `CapacityUnits` and
/// no `TableName`, and reads the same under `TOTAL` and `INDEXES`.
#[derive(Debug, Default, Serialize)]
pub struct SearchVectorsResponse {
    #[serde(rename = "SearchResults")]
    pub search_results: Vec<SearchResult>,
    #[serde(rename = "ConsumedCapacity", skip_serializing_if = "Option::is_none")]
    pub consumed_capacity: Option<crate::types::VectorSearchCapacity>,
}

// VectorSearchRequestBytes, as captured in eu-west-2 and us-west-2 on
// 2026-11-30 across TopK, item count, projection, item size, attribute type
// and dimensions:
//
//   figure = max(1024, a part that grows with Dimensions + the sum over results)
//
// Each result returned costs 66 bytes, plus each attribute its stored index
// entry holds other than the vector (see `search_value_bytes`), plus
// `4 x Dimensions + 1` when the result carries the vector. Within one index
// and one moment that per-result cost was the same in both regions and on
// every repeat. The attribute's name costs nothing, and a ProjectionExpression
// that leaves stored attributes out doesn't lower it. TopK beyond the results
// returned, the search vector's values, the number of items in the index and
// the entries a filter rejects add nothing.

/// The fixed cost of every search per dimension of the index. DynamoDB's own
/// varies: between 18 and 32 bytes a dimension, between the two regions,
/// between rounds twenty minutes apart on an unchanged index, and at times
/// between identical searches. 28 is the figure eu-west-2 gave once settled
/// on the 3- and 6-dimension indexes, and sits among the levels the larger
/// indexes kept returning (26.6 to 30.5).
const SEARCH_BYTES_PER_DIMENSION: usize = 28;

/// The cost of each result before what its entry holds.
const SEARCH_BYTES_PER_RESULT: usize = 66;

/// A stored value of at least this many bytes costs 3 bytes beside its
/// value rather than 2. Captured values were all 20 bytes or less, or at
/// least 200, so the boundary is only known to sit between the two; 200 is
/// the smallest value seen costing 3.
const SEARCH_LONG_VALUE_BYTES: usize = 200;

/// `content` bytes of a value with the 2 (or 3) bytes that go beside them.
fn search_framed_bytes(content: usize) -> usize {
    content
        + if content >= SEARCH_LONG_VALUE_BYTES {
            3
        } else {
            2
        }
}

/// What one stored value costs a search result. Captured in eu-west-2 and
/// us-west-2 on 2026-11-30, one value of each type beside a key: a string,
/// a number or a binary costs its size plus 2, `BOOL` 2, `NULL` 1,
/// `SS ["ab", "cd"]` 8, `L [S "ab", N "1"]` 12 and `M {k: S "v"}` 7. A set
/// counts each member as its size plus 1, a list each element as its own
/// cost plus 1, and a map each entry as its name's length plus 1 plus the
/// value's cost; with one sample of each, how deeper nesting and longer
/// members cost is that reading carried on.
fn search_value_bytes(value: &AttributeValue) -> usize {
    match value {
        AttributeValue::BOOL(_) => 2,
        AttributeValue::NULL(_) => 1,
        AttributeValue::SS(ss) => search_framed_bytes(ss.iter().map(|s| s.len() + 1).sum()),
        AttributeValue::NS(ns) => {
            search_framed_bytes(ns.iter().map(|n| crate::types::number_size(n) + 1).sum())
        }
        AttributeValue::BS(bs) => search_framed_bytes(bs.iter().map(|b| b.len() + 1).sum()),
        AttributeValue::L(list) => {
            search_framed_bytes(list.iter().map(|v| search_value_bytes(v) + 1).sum())
        }
        AttributeValue::M(map) => search_framed_bytes(
            map.iter()
                .map(|(name, v)| name.len() + 1 + search_value_bytes(v))
                .sum(),
        ),
        AttributeValue::S(_) | AttributeValue::N(_) | AttributeValue::B(_) => {
            search_framed_bytes(value.size())
        }
    }
}

/// What one result adds to VectorSearchRequestBytes for the index entry it
/// was read from, whatever the projection returns of it. The vector is
/// counted by [`search_returned_vector_bytes`], and only when returned.
fn search_result_bytes(entry: &Item, vix: &crate::types::VectorIndex) -> usize {
    let vector_attr = vix.vector_attribute.attribute_name.as_str();
    let stored: usize = entry
        .iter()
        .filter(|(name, _)| name.as_str() != vector_attr)
        .map(|(_, value)| search_value_bytes(value))
        .sum();
    SEARCH_BYTES_PER_RESULT + stored
}

/// What a result carrying its vector adds on top: 13 at 3 dimensions, 513 at
/// 128, 4097 at 1024.
fn search_returned_vector_bytes(vix: &crate::types::VectorIndex) -> usize {
    crate::types::vector_billed_bytes(vix.dimensions) + 1
}

/// VectorSearchRequestBytes for a search of `vix` whose results come to
/// `results_bytes`, held to the 1KB floor. Exact at the floor and in every
/// difference between two searches of one index; an absolute figure above
/// the floor carries the fixed part, which DynamoDB doesn't repeat.
fn search_request_bytes(vix: &crate::types::VectorIndex, results_bytes: usize) -> f64 {
    crate::types::vector_request_bytes(
        SEARCH_BYTES_PER_DIMENSION * vix.dimensions as usize + results_bytes,
    )
}

/// One search hit: the projected item and its score as a JSON double.
#[derive(Debug, Serialize)]
pub struct SearchResult {
    #[serde(rename = "Item")]
    // Number sets in numeric order here, as DynamoDB returns them;
    // pinned by set_order's every_response_item_field test.
    pub item: Item,
    #[serde(rename = "Score")]
    pub score: f64,
}

/// The captured rejection for a query vector whose elements are not all
/// finite 32-bit floats (an L-wrapped element, a non-number, or an
/// out-of-f32-range value all report the same string; captured 2026-08-11
/// and 2026-08-12).
fn invalid_search_vector() -> DynoxideError {
    DynoxideError::ValidationException(
        "Search vector contains invalid values. All values in the search vector must be a \
         32-bit floating-point number attribute"
            .to_string(),
    )
}

/// The rejection DynamoDB gave for any comparator other than `=` when first
/// captured (eu-west-2, 2026-08-11). The November 2026 captures (eu-west-2
/// and us-west-2, 2026-11-30) answer the shapes they cover by the rules in
/// [`shape_error`] and [`condition_rule_error`] instead, so this now covers
/// only the shapes no capture reaches: `attribute_not_exists`,
/// `attribute_type`, `contains`, `size`, a BETWEEN or IN that isn't one
/// attribute against values, and a nested path anywhere but under a top-level
/// `=`. Those are refused before the table is looked up, as they always were.
fn invalid_comparator() -> DynoxideError {
    DynoxideError::ValidationException(
        "Invalid SearchConditionExpression: Invalid comparator used in SearchConditionExpression"
            .to_string(),
    )
}

/// A comparison between two values or two attributes (captured eu-west-2
/// and us-west-2, 2026-11-30).
fn invalid_condition(reason: &str) -> DynoxideError {
    DynoxideError::ValidationException(format!(
        "Invalid SearchConditionExpression: Invalid condition in SearchConditionExpression: \
         {reason}"
    ))
}

/// One conjunct of a SearchConditionExpression joined to the rest by AND
/// alone: an attribute compared with a value, in either order.
struct Conjunct {
    /// Resolved top-level attribute name.
    attr: String,
    /// Whether the path descends below the top level. Only an `=` conjunct
    /// can have one here, and it is refused once every conjunct is read.
    nested: bool,
    /// The operator as written.
    op: CompOp,
    /// Whether the value is written first (`:lo < price`).
    value_first: bool,
    /// The resolved comparison operand.
    value: AttributeValue,
}

impl Conjunct {
    /// Whether a stored value passes this comparison. A comparison written
    /// value first is applied as the comparison it states: `:lo < price`
    /// keeps a price above `:lo` (captured eu-west-2 and us-west-2,
    /// 2026-11-30).
    fn passes(&self, stored: &AttributeValue) -> bool {
        let op = if self.value_first {
            match self.op {
                CompOp::Lt => CompOp::Gt,
                CompOp::Le => CompOp::Ge,
                CompOp::Gt => CompOp::Lt,
                CompOp::Ge => CompOp::Le,
                ref same => same.clone(),
            }
        } else {
            self.op.clone()
        };
        expressions::condition::compare_values(stored, &op, &self.value)
    }

    fn is_equality_on(&self, attr: &str) -> bool {
        self.op == CompOp::Eq && self.attr == attr
    }
}

/// How a SearchConditionExpression uses one attribute.
enum UseKind {
    Eq,
    Ne,
    /// `<`, `<=`, `>` or `>=`, as written.
    Range(&'static str),
    Between,
    In,
    Exists,
}

/// One use of an attribute, in the order the expression is written.
struct AttrUse {
    attr: String,
    kind: UseKind,
    /// Whether it is a comparison joined to the rest by AND alone, rather
    /// than inside OR, NOT, IN or BETWEEN.
    top: bool,
    /// The values it is compared with.
    values: Vec<AttributeValue>,
}

/// A SearchConditionExpression read for the index's rules and for filtering.
#[derive(Default)]
struct SearchCondition {
    /// The comparisons joined by AND alone, in written order.
    conjuncts: Vec<Conjunct>,
    /// The other terms joined by AND: OR, NOT, IN, BETWEEN and
    /// `attribute_exists`, applied to the filter attributes as stated.
    others: Vec<ConditionExpr>,
    /// Every attribute use, in written order.
    uses: Vec<AttrUse>,
}

fn use_kind(op: &CompOp) -> UseKind {
    match op {
        CompOp::Eq => UseKind::Eq,
        CompOp::Ne => UseKind::Ne,
        CompOp::Lt => UseKind::Range("<"),
        CompOp::Le => UseKind::Range("<="),
        CompOp::Gt => UseKind::Range(">"),
        CompOp::Ge => UseKind::Range(">="),
    }
}

/// The first shape in a parsed SearchConditionExpression that is refused
/// before the table is looked up, in written order, or `None`. Captured in
/// eu-west-2 and us-west-2 on 2026-11-30: a comparison between two values or
/// two attributes has its own message, as does `begins_with`; OR, NOT, IN,
/// BETWEEN and `attribute_exists` are read on, and the index decides what
/// they may use (see [`condition_rule_error`]). Anything else keeps
/// [`invalid_comparator`]. The shape is refused whole, ahead of any undefined
/// name or value inside it.
///
/// A condition of 300 operators can be 300 levels deep, so the walk keeps the
/// terms still to visit in a list rather than calling itself once per level.
fn shape_error(expr: &ConditionExpr) -> Option<DynoxideError> {
    // Each term with whether it is joined to the top by AND alone, the right
    // side pushed first so that terms are visited in written order.
    let mut pending = vec![(expr, true)];
    while let Some((term, top)) = pending.pop() {
        match term {
            ConditionExpr::And(left, right) => {
                pending.push((right, top));
                pending.push((left, top));
            }
            ConditionExpr::Or(left, right) => {
                pending.push((right, false));
                pending.push((left, false));
            }
            ConditionExpr::Not(inner) => pending.push((inner, false)),
            term => {
                if let Some(e) = term_shape_error(term, top) {
                    return Some(e);
                }
            }
        }
    }
    None
}

/// [`shape_error`] for one term that is not AND, OR or NOT.
fn term_shape_error(expr: &ConditionExpr, top: bool) -> Option<DynoxideError> {
    let single = |path: &[PathElement]| path.len() == 1;
    match expr {
        ConditionExpr::Comparison { left, op, right } => match (left, right) {
            (Operand::Path(path), Operand::ValueRef(_))
            | (Operand::ValueRef(_), Operand::Path(path)) => {
                // A nested path under a top-level `=` is read on and refused
                // with its own message below.
                (!single(path) && !(top && *op == CompOp::Eq)).then(invalid_comparator)
            }
            (Operand::ValueRef(_), Operand::ValueRef(_)) => {
                Some(invalid_condition("No attribute names used in a condition"))
            }
            (Operand::Path(_), Operand::Path(_)) => Some(invalid_condition(
                "Multiple attribute names used in one condition",
            )),
            _ => Some(invalid_comparator()),
        },
        ConditionExpr::Between {
            operand: Operand::Path(path),
            lo: Operand::ValueRef(_),
            hi: Operand::ValueRef(_),
        } if single(path) => None,
        ConditionExpr::In {
            operand: Operand::Path(path),
            values,
        } if single(path) && values.iter().all(|v| matches!(v, Operand::ValueRef(_))) => None,
        ConditionExpr::AttributeExists(path) if single(path) => None,
        ConditionExpr::BeginsWith(..) => Some(DynoxideError::ValidationException(
            "Invalid SearchConditionExpression: The function is not allowed in a search \
             condition; function: begins_with"
                .to_string(),
        )),
        _ => Some(invalid_comparator()),
    }
}

/// An undefined name or value carries the operation's prefix (captured on a
/// missing table and a missing index, eu-west-2 and us-west-2, 2026-11-30).
fn prefixed(e: String) -> DynoxideError {
    DynoxideError::ValidationException(format!("Invalid SearchConditionExpression: {e}"))
}

/// The top-level attribute a path names, resolved.
fn resolve_attr(
    path: &[PathElement],
    tracker: &expressions::TrackedExpressionAttributes,
) -> Result<String> {
    match path.first() {
        Some(PathElement::Attribute(name)) => tracker.resolve_name(name).map_err(prefixed),
        // A path starting with an index access cannot parse, so this arm is
        // defensive.
        _ => Err(invalid_comparator()),
    }
}

/// The value an operand [`shape_error`] has accepted as a value refers to.
fn resolve_value(
    operand: &Operand,
    tracker: &expressions::TrackedExpressionAttributes,
) -> Result<AttributeValue> {
    match operand {
        Operand::ValueRef(name) => Ok(tracker.resolve_value(name).map_err(prefixed)?.clone()),
        _ => Err(invalid_comparator()),
    }
}

/// An attribute compared with a value, in either order.
fn read_comparison(
    left: &Operand,
    op: &CompOp,
    right: &Operand,
    tracker: &expressions::TrackedExpressionAttributes,
) -> Result<Conjunct> {
    let (path, value, value_first) = match (left, right) {
        (Operand::Path(p), v @ Operand::ValueRef(_)) => (p, v, false),
        (v @ Operand::ValueRef(_), Operand::Path(p)) => (p, v, true),
        _ => return Err(invalid_comparator()),
    };
    Ok(Conjunct {
        attr: resolve_attr(path, tracker)?,
        nested: path.len() > 1,
        op: op.clone(),
        value_first,
        value: resolve_value(value, tracker)?,
    })
}

/// Read a parsed SearchConditionExpression before the table is looked up:
/// its shape first ([`shape_error`]), then each name and value. Which uses
/// are allowed takes the index, so that is left to [`condition_rule_error`].
fn read_condition(
    expr: &ConditionExpr,
    tracker: &expressions::TrackedExpressionAttributes,
) -> Result<SearchCondition> {
    if let Some(e) = shape_error(expr) {
        return Err(e);
    }
    let mut condition = SearchCondition::default();
    // The terms joined by AND alone, in written order, without a call per
    // level (see [`shape_error`]).
    let mut pending = vec![expr];
    while let Some(term) = pending.pop() {
        match term {
            ConditionExpr::And(left, right) => {
                pending.push(right);
                pending.push(left);
            }
            ConditionExpr::Comparison { left, op, right } => {
                let conjunct = read_comparison(left, op, right, tracker)?;
                condition.uses.push(AttrUse {
                    attr: conjunct.attr.clone(),
                    kind: use_kind(op),
                    top: true,
                    values: vec![conjunct.value.clone()],
                });
                condition.conjuncts.push(conjunct);
            }
            other => {
                read_uses(other, tracker, &mut condition.uses)?;
                condition.others.push(other.clone());
            }
        }
    }
    Ok(condition)
}

/// The attribute uses inside a term that is not a plain comparison, in
/// written order, without a call per level (see [`shape_error`]).
fn read_uses(
    expr: &ConditionExpr,
    tracker: &expressions::TrackedExpressionAttributes,
    uses: &mut Vec<AttrUse>,
) -> Result<()> {
    let mut pending = vec![expr];
    while let Some(term) = pending.pop() {
        match term {
            ConditionExpr::And(left, right) | ConditionExpr::Or(left, right) => {
                pending.push(right);
                pending.push(left);
            }
            ConditionExpr::Not(inner) => pending.push(inner),
            term => read_term_uses(term, tracker, uses)?,
        }
    }
    Ok(())
}

/// [`read_uses`] for one term that is not AND, OR or NOT.
fn read_term_uses(
    expr: &ConditionExpr,
    tracker: &expressions::TrackedExpressionAttributes,
    uses: &mut Vec<AttrUse>,
) -> Result<()> {
    let mut push = |attr: String, kind: UseKind, values: Vec<AttributeValue>| {
        uses.push(AttrUse {
            attr,
            kind,
            top: false,
            values,
        });
    };
    match expr {
        ConditionExpr::Comparison { left, op, right } => {
            let c = read_comparison(left, op, right, tracker)?;
            push(c.attr, use_kind(op), vec![c.value]);
            Ok(())
        }
        ConditionExpr::Between {
            operand: Operand::Path(path),
            lo,
            hi,
        } => {
            let attr = resolve_attr(path, tracker)?;
            let values = vec![resolve_value(lo, tracker)?, resolve_value(hi, tracker)?];
            push(attr, UseKind::Between, values);
            Ok(())
        }
        ConditionExpr::In {
            operand: Operand::Path(path),
            values,
        } => {
            let attr = resolve_attr(path, tracker)?;
            let values = values
                .iter()
                .map(|v| resolve_value(v, tracker))
                .collect::<Result<Vec<_>>>()?;
            push(attr, UseKind::In, values);
            Ok(())
        }
        ConditionExpr::AttributeExists(path) => {
            let attr = resolve_attr(path, tracker)?;
            push(attr, UseKind::Exists, Vec::new());
            Ok(())
        }
        // Refused by `shape_error` before this is reached.
        _ => Err(invalid_comparator()),
    }
}

/// What DynamoDB refuses in a SearchConditionExpression (`None` for no
/// expression) once it has the index, in the order it checks. Captured in
/// eu-west-2 and us-west-2 on 2026-11-30, identical in both and on every
/// repeat:
///
/// 1. The HASH attribute takes `=` joined to the rest by AND, and nothing
///    else: not another operator either way round, not beside a valid `=`,
///    and not inside OR, NOT, IN or BETWEEN. This comes first, ahead of a
///    missing equality and of a String filter's range.
/// 2. Every attribute must be in the SearchSchema.
/// 3. The HASH attribute must have an `=`. With no expression at all the
///    message is a different one (captured 2026-08-11).
/// 4. A range (`<`, `<=`, `>`, `>=` or BETWEEN) is allowed on an
///    INLINE_FILTER attribute only if it is declared N. The message names the
///    first such operator in the order the expression is written, as written.
///    `<>`, IN, OR, NOT and `attribute_exists` are allowed on any filter
///    attribute.
/// 5. Each value's type must match the attribute's declared type.
/// 6. The HASH value must not be an empty string (captured 2026-08-13).
///
/// Where 2 and 5 sit against the others is not captured, apart from 2 coming
/// after 1 for `tenant = :t AND nosuch < :c`; they keep the places they had.
/// `attribute_exists` on the HASH attribute, and IN on a String filter
/// attribute, follow these rules without a capture of their own.
fn condition_rule_error(
    condition: Option<&SearchCondition>,
    vix: &crate::types::VectorIndex,
    attr_defs: &[crate::types::AttributeDefinition],
) -> Option<DynoxideError> {
    let refuse = |message: String| Some(DynoxideError::ValidationException(message));
    let hash = hash_attr(vix);
    let Some(condition) = condition else {
        return hash.and_then(|_| {
            refuse(
                "SearchConditionExpression must be provided when SearchSchema has a HASH key"
                    .to_string(),
            )
        });
    };
    let uses = &condition.uses;

    if let Some(hash) = hash
        && uses
            .iter()
            .any(|u| u.attr == hash && !(u.top && matches!(u.kind, UseKind::Eq)))
    {
        return refuse(format!(
            "SearchConditionExpression must use = on the HASH attribute, not inside OR or NOT; \
             HASH attribute: {hash}"
        ));
    }

    let schema = vix.search_schema.as_deref().unwrap_or_default();
    let element = |attr: &str| schema.iter().find(|e| e.attribute_name == attr);
    if let Some(outside) = uses.iter().find(|u| element(&u.attr).is_none()) {
        // The message preserves AWS's own grammar exactly as captured.
        return refuse(format!(
            "SearchConditionExpression must not contain any attributes that is not in \
             SearchSchema. Invalid attribute: {}",
            outside.attr
        ));
    }

    if let Some(hash) = hash
        && !condition.conjuncts.iter().any(|c| c.is_equality_on(hash))
    {
        return refuse(
            "SearchConditionExpression must have all HASH attributes in configured SearchSchema"
                .to_string(),
        );
    }

    let declared = |attr: &str| {
        attr_defs
            .iter()
            .find(|def| def.attribute_name == attr)
            .map(|def| scalar_type_str(&def.attribute_type))
    };
    for u in uses {
        let operator = match u.kind {
            UseKind::Range(op) => op,
            UseKind::Between => "BETWEEN",
            _ => continue,
        };
        if element(&u.attr).is_some_and(|e| e.search_schema_element_type == "INLINE_FILTER")
            && let Some(declared) = declared(&u.attr)
            && declared != "N"
        {
            return refuse(format!(
                "SearchConditionExpression allows this operator only on Number (N) attributes; \
                 operator: {operator}, attribute: {attr}, attribute type: {declared}",
                attr = u.attr
            ));
        }
    }

    // CreateTable guarantees a declaration for every SearchSchema attribute,
    // so a missing one is defensive only. The format is captured for an N
    // value against a declared S on the HASH attribute (2026-08-13), and on
    // INLINE_FILTER attributes in both directions, under `=` and `>`
    // (2026-11-30).
    for u in uses {
        if let Some(declared) = declared(&u.attr)
            && let Some(actual) = u
                .values
                .iter()
                .map(AttributeValue::type_name)
                .find(|actual| *actual != declared)
        {
            return refuse(format!(
                "Type of '{attr}' attribute in SearchConditionExpression ({actual}) does not \
                 match type in search schema ({declared})",
                attr = u.attr
            ));
        }
    }

    // An empty-string operand rejects with a "Key:" suffix, distinct from the
    // write path's IndexName/IndexKey form (captured from real DynamoDB
    // (eu-west-2 and us-east-1, 2026-08-13)). An empty binary operand is
    // uncaptured and falls through: the write path never stores an empty
    // binary hash value, so it matches nothing.
    if let Some(hash) = hash
        && condition.conjuncts.iter().any(|c| {
            c.is_equality_on(hash) && matches!(&c.value, AttributeValue::S(s) if s.is_empty())
        })
    {
        return refuse(format!(
            "One or more parameter values are not valid. The AttributeValue for a key attribute \
             cannot contain an empty string value. Key: {hash}"
        ));
    }
    None
}

/// Compute one candidate's score against the query vector. Elements are f32
/// (the index's storage precision), but all accumulation and the full score
/// computation run in f64, and the final score saturates to the f32 range:
/// AWS accumulates in wider-than-f32 precision and clamps the result, so
/// cancelling DOT_PRODUCT terms whose products overflow f32 report exactly 0
/// and an overflowing EUCLIDEAN distance reports exactly f32::MAX rather
/// than infinity (captured from real DynamoDB (eu-west-2 and us-east-1,
/// 2026-08-13)).
fn score_candidate(distance_function: &str, query: &[f32], stored: &[f32]) -> f64 {
    let score = match distance_function {
        "EUCLIDEAN" => {
            let mut sum = 0.0f64;
            for (q, s) in query.iter().zip(stored) {
                let d = f64::from(*q) - f64::from(*s);
                sum += d * d;
            }
            sum.sqrt()
        }
        "DOT_PRODUCT" => {
            // Higher is better; negative values are legal (captured).
            let mut dot = 0.0f64;
            for (q, s) in query.iter().zip(stored) {
                dot += f64::from(*q) * f64::from(*s);
            }
            dot
        }
        // COSINE
        _ => {
            let mut dot = 0.0f64;
            let mut qq = 0.0f64;
            let mut ss = 0.0f64;
            for (q, s) in query.iter().zip(stored) {
                dot += f64::from(*q) * f64::from(*s);
                qq += f64::from(*q) * f64::from(*q);
                ss += f64::from(*s) * f64::from(*s);
            }
            // A zero-magnitude operand on either side scores exactly 1.0
            // (captured 2026-08-12): an explicit branch, never a division.
            // Only a true zero vector lands here: the f64 squares of finite
            // f32 elements cannot underflow to zero, so an operand like
            // [1e-23, 0] scores normally (captured from real DynamoDB
            // (eu-west-2 and us-east-1, 2026-08-13)).
            if qq == 0.0 || ss == 0.0 {
                return 1.0;
            }
            // A self-match must land exactly on the extremal score; rounding
            // through the norms could otherwise leave sign noise near zero.
            if query == stored {
                return 0.0;
            }
            let c = 1.0 - dot / (qq.sqrt() * ss.sqrt());
            // Clamp at the metric boundaries so floating-point noise can
            // never report a negative distance or one beyond opposite.
            c.clamp(0.0, 2.0)
        }
    };
    // Saturate the final score to the f32 range, preserving sign: a value
    // that would overflow becomes exactly f32::MAX or -f32::MAX (captured
    // from real DynamoDB (eu-west-2 and us-east-1, 2026-08-13)).
    score.clamp(-f64::from(f32::MAX), f64::from(f32::MAX))
}

/// Whether this distance function ranks higher scores as better.
fn higher_is_better(distance_function: &str) -> bool {
    distance_function == "DOT_PRODUCT"
}

/// Validate the query vector: element validity first, then the dimension
/// count. The order is captured: an L-wrapped single element reports the
/// invalid-values message even though its element count also mismatches.
/// The query vector as f32s, or the captured refusal for any element that is
/// not a number reading as a finite 32-bit float. Out-of-range values overflow
/// to infinity on conversion; real DynamoDB rejects them with the same
/// invalid-values string (captured 2026-08-12), and rejects every element that
/// is not a number, whatever it is, before the table is looked up (captured
/// eu-west-2 and us-east-1, 23 October 2026).
fn search_vector_floats(search_vector: &[AttributeValue]) -> Result<Vec<f32>> {
    search_vector
        .iter()
        .map(|elem| match elem {
            AttributeValue::N(n) => match n.parse::<f32>() {
                Ok(v) if v.is_finite() => Ok(v),
                _ => Err(invalid_search_vector()),
            },
            _ => Err(invalid_search_vector()),
        })
        .collect()
}

/// ReturnConsumedCapacity outside its enum, checked on its own and reported
/// bare, after the member constraints and the table name and ahead of the TopK
/// ceiling; a member constraint beside it is reported alone (captured
/// eu-west-2 and us-east-1, 23 October 2026).
fn return_consumed_capacity_error(mode: Option<&str>) -> Option<DynoxideError> {
    crate::validation::return_consumed_capacity_rejection(mode)
        .map(DynoxideError::ValidationException)
}

/// TopK beyond the upper bound rejects bare with the value interpolated
/// (captured 2026-08-11: 101), after the member constraints and before the
/// search vector (captured eu-west-2 and us-east-1, 23 October 2026). The
/// lower bound is a member constraint.
fn top_k_ceiling_error(top_k: i64) -> Option<DynoxideError> {
    (top_k > 100).then(|| {
        DynoxideError::ValidationException(format!(
            "Provided TopK value '{top_k}' is out of valid range. The value must be between 1 \
             and 100 inclusive"
        ))
    })
}

/// SearchVectors' checks on its expression parameters, before the
/// expressions are parsed: an empty map, then a malformed key, then a map
/// with no expression to use it, names ahead of values throughout. Names may
/// serve either expression; values only SearchConditionExpression. Every
/// refusal is bare (captured eu-west-2 and us-east-1, 23 October 2026).
fn check_expression_parameters(request: &SearchVectorsRequest) -> Result<()> {
    let refuse = |message: String| Err(DynoxideError::ValidationException(message));
    let names = request.expression_attribute_names.as_ref();
    let values = request.expression_attribute_values.as_ref();
    if names.is_some_and(HashMap::is_empty) {
        return refuse("ExpressionAttributeNames must not be empty".to_string());
    }
    if values.is_some_and(HashMap::is_empty) {
        return refuse("ExpressionAttributeValues must not be empty".to_string());
    }
    for (map, keys, prefix) in [
        (
            "ExpressionAttributeNames",
            names.map(|n| n.keys().collect::<Vec<_>>()),
            '#',
        ),
        (
            "ExpressionAttributeValues",
            values.map(|v| v.keys().collect::<Vec<_>>()),
            ':',
        ),
    ] {
        let mut keys = keys.unwrap_or_default();
        keys.sort();
        if let Some(key) = keys
            .into_iter()
            .find(|key| !key.starts_with(prefix) || !key.is_ascii())
        {
            return refuse(format!(
                "{map} contains invalid key: Syntax error; key: \"{key}\""
            ));
        }
    }
    let condition = request.search_condition_expression.is_some();
    if names.is_some() && !condition && request.projection_expression.is_none() {
        return refuse(
            "ExpressionAttributeNames can only be specified when using expressions".to_string(),
        );
    }
    if values.is_some() && !condition {
        return refuse(
            "ExpressionAttributeValues can only be specified when using expressions".to_string(),
        );
    }
    Ok(())
}

pub async fn execute<S: StorageBackend>(
    storage: &S,
    request: SearchVectorsRequest,
    lifecycle: &VectorIndexLifecycle,
) -> Result<SearchVectorsResponse> {
    // A table named by its ARN is worked on by its bare name from here. The
    // answer never names the table. SearchVectors was not captured with an
    // ARN, and refuses another account's ahead of its own checks.
    let mut request = request;
    crate::table_arn::refuse_another_account(&request.table_name)?;
    crate::table_arn::resolve(&mut request.table_name, crate::table_arn::Plane::Data)?;
    // Validate table name format before checking existence, mirroring the
    // Query family.
    // The same table-name answers the request decoder gives: the empty name
    // enveloped, any other name error bare.
    if request.table_name.is_empty() {
        return Err(DynoxideError::ValidationException(
            crate::validation::envelope_message(crate::validation::EMPTY_TABLE_NAME_REJECTION),
        ));
    }
    // The member constraints, as the decoder reports them: ahead of a
    // malformed table name, which is only looked at once the members are
    // clean.
    if let Some(msg) = crate::validation::format_validation_errors(&member_constraint_errors(
        &request.index_name,
        request.search_vector.len(),
        request.top_k,
    )) {
        return Err(DynoxideError::ValidationException(msg));
    }
    if let Some(msg) = crate::validation::first_table_name_error(&request.table_name) {
        return Err(DynoxideError::ValidationException(msg));
    }

    if let Some(e) = return_consumed_capacity_error(request.return_consumed_capacity.as_deref()) {
        return Err(e);
    }
    if let Some(e) = top_k_ceiling_error(request.top_k) {
        return Err(e);
    }

    // Then the search vector, then each expression value, as the request
    // decoder checks them. A value built in Rust goes through the same reading
    // as one decoded from a body, so it meets the same refusals.
    let query_vec = search_vector_floats(&request.search_vector)?;
    for value in request
        .expression_attribute_values
        .iter()
        .flat_map(HashMap::values)
    {
        let raw = serde_json::to_value(value)
            .map_err(|e| DynoxideError::InternalServerError(e.to_string()))?;
        read_expression_value(raw).map_err(|msg| {
            crate::serde_errors::classify_marked_serde_error(&msg)
                .unwrap_or(DynoxideError::ValidationException(msg))
        })?;
    }

    check_expression_parameters(&request)?;

    // Expression syntax, and the reading of the expression into comparisons,
    // run before the table existence check, mirroring the Query family's
    // captured validate-input-first ordering. Which comparisons the index
    // allows is decided once it is resolved below: a comparison the index
    // refuses, sent to a table or an index that doesn't exist, gets the
    // missing table or index (captured eu-west-2 and us-west-2, 2026-11-30).
    let tracker = expressions::TrackedExpressionAttributes::new(
        &request.expression_attribute_names,
        &request.expression_attribute_values,
    );

    let mut search_condition = SearchCondition::default();
    let condition = match request.search_condition_expression.as_deref() {
        Some("") => {
            return Err(DynoxideError::ValidationException(
                "Invalid SearchConditionExpression: The expression can not be empty;".to_string(),
            ));
        }
        Some(expr_str) => {
            // The parser applies the shared expression size limit; its errors
            // (and undefined `#name` references) carry the operation's prefix
            // the way FilterExpression errors do on Query. The prefix was
            // captured on the generic comparator string alone (eu-west-2,
            // 2026-08-11); the rest of the family adopts it.
            let parsed = expressions::condition::parse(expr_str).map_err(|e| {
                DynoxideError::ValidationException(format!(
                    "Invalid SearchConditionExpression: {e}"
                ))
            })?;
            expressions::condition::validate_name_refs(
                &parsed,
                &request.expression_attribute_names,
            )
            .map_err(|e| {
                DynoxideError::ValidationException(format!(
                    "Invalid SearchConditionExpression: {e}"
                ))
            })?;
            search_condition = read_condition(&parsed, &tracker)?;
            Some(parsed)
        }
        None => None,
    };

    let projection = match request.projection_expression.as_deref() {
        Some("") => {
            return Err(DynoxideError::ValidationException(
                "Invalid ProjectionExpression: The expression can not be empty;".to_string(),
            ));
        }
        Some(proj_expr) => Some(
            expressions::projection::parse(proj_expr)
                .map_err(DynoxideError::ValidationException)?,
        ),
        None => None,
    };

    // A condition on a nested attribute is refused outright, with one message
    // covering both element types (captured eu-west-2, 2026-08-19), before an
    // unused name or value and before the table is looked up, as is a second
    // condition on one attribute (captured eu-west-2 and us-east-1, 23 October
    // 2026). Without
    // this a nested path silently matched nothing, so a malformed search was
    // indistinguishable from one that found nothing.
    let conjuncts = &search_condition.conjuncts;
    if conjuncts.iter().any(|c| c.nested) {
        return Err(DynoxideError::ValidationException(
            "Invalid SearchConditionExpression: SearchConditionExpression cannot have \
             conditions on nested attributes"
                .to_string(),
        ));
    }

    // Exactly one `=` condition per attribute. Two that contradict, two that
    // agree, and two carrying a type error between them all give this same
    // message, and the order they appear in does not change it (captured
    // eu-west-2, 2026-08-19, and on a missing table 23 October 2026). On 30
    // November 2026 (eu-west-2 and us-west-2) DynamoDB instead accepted two on
    // a filter attribute, matching nothing, and gave two on the HASH attribute
    // a message of its own. With the captures split by date this earlier
    // answer stays for both. Reconciling two scope values would be modelling
    // something the wire never accepts, so the checks below can assume one
    // HASH equality. An `=` beside another operator on one attribute is not
    // two `=` conditions, and is answered by the index's rules below.
    {
        let mut seen: Vec<&str> = Vec::with_capacity(conjuncts.len());
        for c in conjuncts.iter().filter(|c| c.op == CompOp::Eq) {
            if seen.contains(&c.attr.as_str()) {
                return Err(DynoxideError::ValidationException(
                    "Invalid SearchConditionExpression: SearchConditionExpression must only \
                     contain one condition per attribute"
                        .to_string(),
                ));
            }
            seen.push(&c.attr);
        }
    }

    // Register what the expressions use, then refuse an unused name or value
    // before the table is looked up, names first (captured eu-west-2 and
    // us-east-1, 23 October 2026).
    if let Some(ref cond) = condition {
        tracker.track_condition_expr(cond);
    }
    if let Some(ref proj) = projection {
        tracker.track_projection_expr(proj);
        expressions::projection::validate(proj, &tracker)
            .map_err(DynoxideError::ValidationException)?;
    }
    tracker.check_unused()?;

    let meta = helpers::require_table_for_item_op(storage, &request.table_name).await?;
    let vixs = parse_vector_defs(&meta)?;
    let Some(vix) = vixs.iter().find(|v| v.index_name == request.index_name) else {
        return Err(DynoxideError::ValidationException(format!(
            "The table does not have the specified index: {}",
            request.index_name
        )));
    };

    // An index added to a live table refuses a search for the whole of its
    // creation window, and keeps refusing for a period after it reports ACTIVE
    // (captured eu-west-2, 2026-08-11). Placed after index resolution so an
    // unknown index still answers its own message, and before the vector and
    // SearchSchema checks: this ordering against them is uncaptured, and is
    // chosen to match the operation's other resource-state answers rather than
    // its input validation.
    if !lifecycle
        .phase_of_index(storage, &request.table_name, &request.index_name)
        .is_searchable()
    {
        return Err(DynoxideError::ValidationException(format!(
            "Cannot search backfilling vector index: {}",
            request.index_name
        )));
    }

    if query_vec.len() != vix.dimensions as usize {
        return Err(DynoxideError::ValidationException(format!(
            "Input search vector dimension {} does not match vector index dimension {}",
            query_vec.len(),
            vix.dimensions
        )));
    }

    // The conditions the index allows, now that it is in hand. Captured
    // behind the dimension check: a range on the HASH attribute with a
    // vector of the wrong length is answered with the dimension (eu-west-2
    // and us-west-2, 2026-11-30).
    let attr_defs = parse_attr_defs(&meta)?;
    let checked = condition.as_ref().map(|_| &search_condition);
    if let Some(e) = condition_rule_error(checked, vix, &attr_defs) {
        return Err(e);
    }

    // Candidate load, scoped through the indexed hash_value column when the
    // schema declares a HASH element. The operand is encoded with the same
    // key-string encoding the write path stores, so the two sides agree by
    // construction. The rules above leave exactly one `=` on the HASH
    // attribute and nothing else on it.
    let index_hash_attr = hash_attr(vix);
    let mut hash_scope: Option<String> = None;
    let mut unscopable_hash = false;
    if let Some(hash) = index_hash_attr {
        for c in conjuncts.iter().filter(|c| c.is_equality_on(hash)) {
            // The non-key-able arm of `to_key_string` is unreachable after the
            // type check above, which itself only runs when the attribute has a
            // declaration to check against. It stays as defence in depth, and
            // it fails closed: leaving the scope unset would load every
            // partition rather than none, so a value that cannot be a key
            // matches nothing instead of matching everything.
            match c.value.to_key_string() {
                Some(key) => hash_scope = Some(key),
                None => unscopable_hash = true,
            }
        }
    }

    let candidates: Vec<VectorCandidateRow> = if unscopable_hash {
        Vec::new()
    } else {
        storage
            .query_vector_candidates(
                &meta.index_table(IndexKind::Vector, &request.index_name)?,
                hash_scope.as_deref(),
            )
            .await?
    };

    // Score the candidates that pass every INLINE_FILTER condition: each
    // comparison checks the stored filter_json entry with the condition
    // machinery's comparison (numeric for N). An item without the filter
    // attribute is excluded by a comparison, whatever the operator; that is
    // captured for `=` alone. OR, NOT, IN, BETWEEN and `attribute_exists` are
    // evaluated over the stored filter attributes as a FilterExpression would
    // be (captured on items that all hold the attributes, eu-west-2 and
    // us-west-2, 2026-11-30). HASH comparisons were fully settled by the
    // scoped load above, and the rules leave the HASH attribute out of the
    // other terms.
    let filter_conjuncts: Vec<&Conjunct> = conjuncts
        .iter()
        .filter(|c| Some(c.attr.as_str()) != index_hash_attr)
        .collect();
    let filter_terms = &search_condition.others;
    let mut scored: Vec<(f64, &VectorCandidateRow)> = Vec::with_capacity(candidates.len());
    for row in &candidates {
        let filter_map: HashMap<String, AttributeValue> =
            if filter_conjuncts.is_empty() && filter_terms.is_empty() {
                HashMap::new()
            } else {
                serde_json::from_str(&row.filter_json).map_err(|e| {
                    DynoxideError::InternalServerError(format!("Bad filter JSON in storage: {e}"))
                })?
            };
        let mut passes = filter_conjuncts.iter().all(|c| {
            filter_map
                .get(&c.attr)
                .is_some_and(|stored| c.passes(stored))
        });
        for term in filter_terms {
            if !passes {
                break;
            }
            passes =
                expressions::condition::evaluate(term, &filter_map, &tracker).map_err(prefixed)?;
        }
        if !passes {
            continue;
        }

        let stored_vec: Vec<f32> = serde_json::from_str(&row.vector_json).map_err(|e| {
            DynoxideError::InternalServerError(format!("Bad vector JSON in storage: {e}"))
        })?;
        scored.push((
            score_candidate(&vix.distance_function, &query_vec, &stored_vec),
            row,
        ));
    }

    // Rank in the metric's direction with a total-order comparison. The sort
    // is stable and the candidate load is ordered by base-table primary key,
    // so equal scores keep that order: the deterministic tie-break.
    if higher_is_better(&vix.distance_function) {
        scored.sort_by(|a, b| b.0.total_cmp(&a.0));
    } else {
        scored.sort_by(|a, b| a.0.total_cmp(&b.0));
    }
    scored.truncate(request.top_k as usize);

    // Build results from the projected item copies. The vector attribute is
    // excluded by default and returned when a ProjectionExpression names it,
    // whatever the index projects: a KEYS_ONLY or INCLUDE index hands it back
    // too (eu-west-2 and us-west-2, 2026-11-30). The copy returned is the
    // index's f32 truncation (captured).
    let loop_tracker = expressions::TrackedExpressionAttributes::without_tracking(
        &request.expression_attribute_names,
        &request.expression_attribute_values,
    );
    let no_keys: &[String] = &[];

    // The projected entries are loaded here, for the survivors alone. The
    // candidate scan leaves them behind, so a search over a large index no
    // longer materialises every entry to score it and drop it.
    let survivor_keys: Vec<(String, String)> = scored
        .iter()
        .map(|(_, row)| (row.table_pk.clone(), row.table_sk.clone()))
        .collect();
    let items: HashMap<(String, String), String> = storage
        .vector_items_for_keys(
            &meta.index_table(IndexKind::Vector, &request.index_name)?,
            &survivor_keys,
        )
        .await?
        .into_iter()
        .map(|(pk, sk, item_json)| ((pk, sk), item_json))
        .collect();

    let mut search_results = Vec::with_capacity(scored.len());
    let mut results_bytes: usize = 0;
    for (score, row) in scored {
        let key = (row.table_pk.clone(), row.table_sk.clone());
        // A row that went between the scoring pass and this read is dropped
        // rather than raised. The facade holds the backend for the whole call
        // so it cannot happen there, but a caller driving the storage trait
        // directly can delete underneath a search, and answering a concurrent
        // delete with a 500 would be worse than answering with one result
        // fewer.
        let Some(item_json) = items.get(&key) else {
            continue;
        };
        let mut item: Item = serde_json::from_str(item_json).map_err(|e| {
            DynoxideError::InternalServerError(format!("Bad item JSON in storage: {e}"))
        })?;
        results_bytes += search_result_bytes(&item, vix);
        let result_item = if let Some(ref proj) = projection {
            // An index that doesn't project the vector still holds it to
            // score against, so a projection naming it gets it from there.
            if !item.contains_key(&vix.vector_attribute.attribute_name) {
                let stored_vec: Vec<f32> = serde_json::from_str(&row.vector_json).map_err(|e| {
                    DynoxideError::InternalServerError(format!("Bad vector JSON in storage: {e}"))
                })?;
                item.insert(
                    vix.vector_attribute.attribute_name.clone(),
                    AttributeValue::L(
                        stored_vec
                            .iter()
                            .map(|v| AttributeValue::N(crate::types::f32_number_string(*v)))
                            .collect(),
                    ),
                );
            }
            expressions::projection::apply(&item, proj, &loop_tracker, no_keys)
                .map_err(DynoxideError::ValidationException)?
        } else {
            let mut item = item;
            item.remove(&vix.vector_attribute.attribute_name);
            item
        };
        if result_item.contains_key(&vix.vector_attribute.attribute_name) {
            results_bytes += search_returned_vector_bytes(vix);
        }
        search_results.push(SearchResult {
            item: result_item,
            score,
        });
    }

    // Identical under TOTAL and INDEXES, absent under NONE (captured).
    let consumed_capacity =
        crate::types::capacity_wanted(request.return_consumed_capacity.as_deref()).then(|| {
            crate::types::VectorSearchCapacity {
                vector_search_request_bytes: search_request_bytes(vix, results_bytes),
            }
        });

    Ok(SearchVectorsResponse {
        search_results,
        consumed_capacity,
    })
}
