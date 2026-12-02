//! GSI maintenance helpers.
//!
//! Handles keeping GSI tables in sync with base table writes.

use crate::errors::{DynoxideError, Result};
use crate::storage::TableMetadata;
use crate::storage_backend::{DataTable, IndexKind, IndexTable, IndexWriteOp, StorageBackend};
use crate::types::{
    AttributeDefinition, AttributeValue, GlobalSecondaryIndex, Item, KeyType, ProjectionType,
    ScalarAttributeType,
};
use std::collections::HashMap;

/// Where a write lands in the base table, how the table's own keys are named,
/// what the item looked like before it, and whether the caller wants capacity.
/// Shared by the GSI, LSI and vector fan-out, which all need the key strings to
/// address index rows and the key attribute names to rebuild the projected entry
/// on either side of the write.
///
/// The old image and the capacity mode live here rather than as arguments
/// because all three fan-outs must be given the same pair. Passed separately
/// they were repeated at every call site, and a site with two plausible old
/// images in scope could hand one fan-out the wrong one and still compile:
/// `update_item` holds both the pre-mutation copy and the genuinely-absent
/// image a create-through-update needs, and swapping them turns an insert
/// charge into a change charge. Built once per site, the three fan-outs cannot
/// disagree.
pub struct IndexWrite<'a> {
    /// The table's metadata row, which names the SQLite table each of its
    /// indexes is stored in.
    pub meta: &'a TableMetadata,
    /// The base table partition key, as the string index rows are addressed by.
    pub pk: &'a str,
    /// The base table sort key, empty for a table without one.
    pub sk: &'a str,
    pub pk_attr: &'a str,
    pub sk_attr: Option<&'a str>,
    /// The item as it stood before this write, or `None` where no row existed.
    /// Absence has to be genuine: a key-only stand-in reads as a change rather
    /// than an insert.
    pub old_item: Option<&'a Item>,
    /// The caller's `ReturnConsumedCapacity`, deciding whether the fan-outs
    /// size their work at all.
    pub capacity_mode: Option<&'a str>,
}

/// Parsed index definition for convenient access. Used for both GSI and LSI,
/// since the projected-item logic is identical.
///
/// A GSI key can have up to four partition key and four sort key attributes.
/// `pk_attr` and `sk_attr` name the first of each, which is the whole key for
/// an LSI and for a single-attribute GSI; `hash_attrs` and `range_attrs` list
/// every one in key-schema order.
pub struct IndexDef {
    pub index_name: String,
    pub pk_attr: String,
    pub sk_attr: Option<String>,
    pub hash_attrs: Vec<String>,
    pub range_attrs: Vec<String>,
    pub projection_type: ProjectionType,
    pub non_key_attributes: Option<Vec<String>>,
    /// The declared type of each key attribute, where an item's key values
    /// have to be checked against them before it is given an entry: the
    /// backfill of a new index, and a write made while an index is still
    /// being created, which is accepted whatever its key's type. `None`
    /// everywhere else, where a write is refused for a key of the wrong type
    /// before it gets as far as an entry.
    pub key_types: Option<HashMap<String, ScalarAttributeType>>,
}

/// Type alias retained for backward compatibility.
pub type GsiDef = IndexDef;

impl IndexDef {
    /// This index, with every key value checked against the type
    /// `attr_defs` declares for it. See [`IndexDef::key_types`].
    pub(crate) fn checking_key_types(mut self, attr_defs: &[AttributeDefinition]) -> Self {
        self.key_types = Some(
            attr_defs
                .iter()
                .filter(|def| self.is_key_attr(&def.attribute_name))
                .map(|def| (def.attribute_name.clone(), def.attribute_type.clone()))
                .collect(),
        );
        self
    }

    /// Whether `value` may be the key attribute `attr` of an entry. Always
    /// true where the key types are not being checked.
    fn is_of_key_type(&self, attr: &str, value: &AttributeValue) -> bool {
        let Some(declared) = self.key_types.as_ref().and_then(|types| types.get(attr)) else {
            return true;
        };
        matches!(
            (value, declared),
            (AttributeValue::S(_), ScalarAttributeType::S)
                | (AttributeValue::N(_), ScalarAttributeType::N)
                | (AttributeValue::B(_), ScalarAttributeType::B)
        )
    }

    /// Whether an entry in this index carries `attr`.
    ///
    /// The index keys and the base table keys are always carried, whatever the
    /// projection says, because an entry cannot point back at its item without
    /// them. `build_index_item` projects by this rule and the PartiQL read path
    /// rejects by it, so it lives here rather than in either of them.
    pub fn projects(&self, attr: &str, table_pk: &str, table_sk: Option<&str>) -> bool {
        if self.is_key_attr(attr) || attr == table_pk || table_sk == Some(attr) {
            return true;
        }
        match self.projection_type {
            ProjectionType::ALL => true,
            ProjectionType::KEYS_ONLY => false,
            ProjectionType::INCLUDE => self
                .non_key_attributes
                .as_ref()
                .is_some_and(|names| names.iter().any(|n| n == attr)),
        }
    }

    /// The attributes among `attrs` that an entry in this index does not
    /// carry, each once, in the order given.
    pub(crate) fn unprojected<'a>(
        &self,
        attrs: impl IntoIterator<Item = &'a String>,
        table_pk: &str,
        table_sk: Option<&str>,
    ) -> Vec<String> {
        let mut missing: Vec<String> = Vec::new();
        for attr in attrs {
            if !self.projects(attr, table_pk, table_sk) && !missing.contains(attr) {
                missing.push(attr.clone());
            }
        }
        missing
    }

    /// DynamoDB's refusal of a Query or Scan that asks a global secondary
    /// index, by name, for attributes it does not hold (captured eu-west-2,
    /// 2026-11-29). A local secondary index reads them from the table instead.
    pub(crate) fn unprojected_refusal(&self, missing: &[String]) -> DynoxideError {
        DynoxideError::ValidationException(format!(
            "One or more parameter values were invalid: \
             Global secondary index {} does not project [{}]",
            self.index_name,
            missing.join(", ")
        ))
    }

    /// Whether `attr` is one of this index's key attributes.
    pub fn is_key_attr(&self, attr: &str) -> bool {
        self.hash_attrs.iter().any(|a| a == attr) || self.range_attrs.iter().any(|a| a == attr)
    }

    /// The digest that orders this index's entries among those sharing a full
    /// index key, for the entry of the base item stored under the key strings
    /// `table_pk` and `table_sk`.
    ///
    /// Every read of such entries recorded from DynamoDB has them in
    /// ascending order of `MD5("Outliers" + key bytes)`, read as an unsigned
    /// big-endian number, and in the exact reverse on a descending read. The
    /// key bytes are those of the base table's key attributes that are not
    /// part of the index key, partition key first, with nothing between
    /// them. The rule reproduces every recorded read, which is not to say it
    /// is DynamoDB's own: a shorter prefix of the same digest fits the
    /// recordings equally well.
    ///
    /// What was captured on DynamoDB, all with string keys on a table with a
    /// partition key and a sort key:
    /// - a local index: the table's sort key bytes (eu-west-2 and us-east-1,
    ///   3, 5 and 12 November 2026, and a second account in eu-west-2 on
    ///   5 November);
    /// - a global index sharing no attribute with the table key: the
    ///   partition key bytes then the sort key bytes (eu-west-2 and
    ///   us-east-1, 5 and 6 November 2026, a second account in eu-west-2 on
    ///   5 November, and eu-west-2 on 15 August 2026);
    /// - a global index whose sort key is the table's: one pair of rows,
    ///   which the partition key bytes alone fit (eu-west-2 and us-east-1,
    ///   3 November 2026).
    ///
    /// Every other shape, such as a global index keyed on the table's
    /// partition key or an index on a table without a sort key, follows the
    /// same rule by extrapolation. So do number and binary keys, which take
    /// the bytes the parallel Scan digest uses for them, and string keys
    /// outside ASCII. Entries whose key bytes run together into the same
    /// bytes share a digest and keep table key order among themselves, which
    /// was not captured either.
    ///
    /// Every writer of an index entry and every reader resuming a page calls
    /// this with the stored key strings, so the two can't disagree.
    pub fn tie_hash(
        &self,
        table_pk_attr: &str,
        table_sk_attr: Option<&str>,
        table_pk: &str,
        table_sk: &str,
    ) -> String {
        tie_hash_for_index_keys(
            |attr| self.is_key_attr(attr),
            table_pk_attr,
            table_sk_attr,
            table_pk,
            table_sk,
        )
    }

    /// The digest a Scan of this index orders and places an entry by: that of
    /// the entry's partition key, whose stored key string is `index_pk` (see
    /// [`crate::storage::index_partition_hash`]).
    pub fn partition_hash(&self, index_pk: &str) -> String {
        let parts = key_string_parts(index_pk, self.hash_attrs.len());
        let parts: Vec<&str> = parts.iter().map(String::as_str).collect();
        crate::storage::index_partition_hash(&parts)
    }

    /// The `(pk, sk)` key strings for this item's index entry, or `None` if the
    /// item is excluded. Sparse-index behaviour: an item missing any key
    /// attribute, or holding a non-scalar where a key is expected, is not
    /// projected into the index. Nor, where the key types are being checked
    /// (see [`IndexDef::key_types`]), is one holding a key of another type.
    pub fn index_key_strings(&self, item: &Item) -> Option<(String, String)> {
        let values = |attrs: &[String]| -> Option<Vec<&AttributeValue>> {
            attrs
                .iter()
                .map(|a| item.get(a).filter(|value| self.is_of_key_type(a, value)))
                .collect()
        };
        let pk = composite_key_string(&values(&self.hash_attrs)?)?;
        let sk = if self.range_attrs.is_empty() {
            String::new()
        } else {
            composite_key_string(&values(&self.range_attrs)?)?
        };
        Some((pk, sk))
    }
}

/// The tie digests of one base key, for a write that fans out to several
/// indexes. Which base key attributes an index leaves out of its own key
/// decides the digest, and there are four such sets at most, so each is
/// worked out once however many indexes share it.
pub(crate) struct TieHashes<'a> {
    table_pk_attr: &'a str,
    table_sk_attr: Option<&'a str>,
    table_pk: &'a str,
    table_sk: &'a str,
    /// By whether the digest covers the partition key, then the sort key.
    worked_out: [Option<String>; 4],
}

impl<'a> TieHashes<'a> {
    pub(crate) fn new(
        table_pk_attr: &'a str,
        table_sk_attr: Option<&'a str>,
        table_pk: &'a str,
        table_sk: &'a str,
    ) -> Self {
        Self {
            table_pk_attr,
            table_sk_attr,
            table_pk,
            table_sk,
            worked_out: [None, None, None, None],
        }
    }

    /// What [`IndexDef::tie_hash`] gives for `index` and this base key.
    pub(crate) fn for_index(&mut self, index: &IndexDef) -> String {
        let covers_pk = !index.is_key_attr(self.table_pk_attr);
        let covers_sk = self
            .table_sk_attr
            .is_some_and(|attr| !index.is_key_attr(attr));
        let slot = usize::from(covers_pk) * 2 + usize::from(covers_sk);
        self.worked_out[slot]
            .get_or_insert_with(|| {
                index.tie_hash(
                    self.table_pk_attr,
                    self.table_sk_attr,
                    self.table_pk,
                    self.table_sk,
                )
            })
            .clone()
    }
}

/// [`IndexDef::tie_hash`] for a caller that holds the index's key attribute
/// names rather than its definition: `is_index_key` says whether an attribute
/// is one of them.
pub(crate) fn tie_hash_for_index_keys(
    is_index_key: impl Fn(&str) -> bool,
    table_pk_attr: &str,
    table_sk_attr: Option<&str>,
    table_pk: &str,
    table_sk: &str,
) -> String {
    let mut parts: Vec<&str> = Vec::with_capacity(2);
    if !is_index_key(table_pk_attr) {
        parts.push(table_pk);
    }
    if table_sk_attr.is_some_and(|attr| !is_index_key(attr)) {
        parts.push(table_sk);
    }
    crate::storage::index_tie_hash(&parts)
}

/// Closes each attribute's part of a multi-attribute key string. It sorts
/// below anything an escaped part can hold at the same position, so a shorter
/// value sorts ahead of a longer one it is a prefix of, as it does on its own.
pub(crate) const KEY_PART_END: &str = "\u{1}\u{1}";

/// The key string an index row is stored and compared by.
///
/// One attribute keeps the plain key string, so single-attribute indexes are
/// stored exactly as before. With more than one, each attribute's key string is
/// escaped and closed by [`KEY_PART_END`], which keeps byte order equal to
/// comparing the attributes one after another: DynamoDB sorts a multi-attribute
/// sort key by its first attribute, then its second, and so on. `None` when a
/// value has no key form.
pub fn composite_key_string(values: &[&AttributeValue]) -> Option<String> {
    if let [only] = values {
        return only.to_key_string();
    }
    let mut out = String::new();
    for value in values {
        push_key_part(&mut out, &value.to_key_string()?);
    }
    Some(out)
}

/// Append one attribute's escaped key string and its terminator.
pub(crate) fn push_key_part(out: &mut String, key_string: &str) {
    push_escaped_key(out, key_string);
    out.push_str(KEY_PART_END);
}

/// The key string of each attribute of a key of `parts` attributes, read
/// back from the string [`composite_key_string`] made of it: the string itself
/// for one attribute, and each escaped part unescaped for more.
pub(crate) fn key_string_parts(key_string: &str, parts: usize) -> Vec<String> {
    if parts <= 1 {
        return vec![key_string.to_string()];
    }
    let mut out = Vec::with_capacity(parts);
    let mut part = String::new();
    let mut chars = key_string.chars();
    while let Some(c) = chars.next() {
        if c != '\u{1}' {
            part.push(c);
            continue;
        }
        match chars.next() {
            Some('\u{2}') => part.push('\u{0}'),
            Some('\u{3}') => part.push('\u{1}'),
            _ => out.push(std::mem::take(&mut part)),
        }
    }
    if !part.is_empty() {
        out.push(part);
    }
    out
}

/// Append a key string with the two characters at or below the terminator
/// escaped. `\u{0}` and `\u{1}` become `\u{1}\u{2}` and `\u{1}\u{3}`, which
/// sort above the terminator and below every other character, so the escaped
/// form orders exactly as the original does.
pub(crate) fn push_escaped_key(out: &mut String, key_string: &str) {
    for c in key_string.chars() {
        match c {
            '\u{0}' => out.push_str("\u{1}\u{2}"),
            '\u{1}' => out.push_str("\u{1}\u{3}"),
            c => out.push(c),
        }
    }
}

/// Convert a single GlobalSecondaryIndex to a GsiDef.
pub fn gsi_to_def(gsi: &GlobalSecondaryIndex) -> Result<GsiDef> {
    let pk_attr = gsi
        .key_schema
        .iter()
        .find(|k| k.key_type == KeyType::HASH)
        .map(|k| k.attribute_name.clone())
        .ok_or_else(|| DynoxideError::InternalServerError("GSI missing HASH key".to_string()))?;

    let sk_attr = gsi
        .key_schema
        .iter()
        .find(|k| k.key_type == KeyType::RANGE)
        .map(|k| k.attribute_name.clone());
    let (hash_attrs, range_attrs) = key_attrs_by_type(&gsi.key_schema);

    Ok(GsiDef {
        index_name: gsi.index_name.clone(),
        pk_attr,
        sk_attr,
        hash_attrs,
        range_attrs,
        projection_type: gsi.projection.projection_type.clone().unwrap_or_default(),
        non_key_attributes: gsi.projection.non_key_attributes.clone(),
        key_types: None,
    })
}

/// A key schema's partition key and sort key attributes, each in key-schema
/// order.
pub fn key_attrs_by_type(
    key_schema: &[crate::types::KeySchemaElement],
) -> (Vec<String>, Vec<String>) {
    let of = |key_type: KeyType| {
        key_schema
            .iter()
            .filter(|k| k.key_type == key_type)
            .map(|k| k.attribute_name.clone())
            .collect()
    };
    (of(KeyType::HASH), of(KeyType::RANGE))
}

/// Parse GSI definitions from table metadata.
pub fn parse_gsi_defs(meta: &TableMetadata) -> Result<Vec<GsiDef>> {
    if meta.gsi_definitions.is_some() {
        crate::bench_counters::record(&crate::bench_counters::INDEX_DEFS_PARSES);
    }
    let gsis: Vec<GlobalSecondaryIndex> = match meta.gsi_definitions.as_ref() {
        Some(json) => serde_json::from_str(json)
            .map_err(|e| DynoxideError::InternalServerError(format!("Bad GSI JSON: {e}")))?,
        None => return Ok(Vec::new()),
    };

    let mut defs: Vec<GsiDef> = gsis.iter().map(gsi_to_def).collect::<Result<_>>()?;

    // A write made while an index is still being created is accepted with a
    // key of any type, so the index's entries are checked on the way in
    // rather than trusted. With nothing pending, which is nearly always, this
    // costs one read of a counter.
    let pending = super::pending_changes::on_table(meta);
    if !pending.no_index() {
        let attr_defs: Vec<AttributeDefinition> = serde_json::from_str(&meta.attribute_definitions)
            .map_err(|e| {
                DynoxideError::InternalServerError(format!("Bad attribute definitions JSON: {e}"))
            })?;
        defs = defs
            .into_iter()
            .map(|def| {
                if pending.index(&def.index_name) {
                    def.checking_key_types(&attr_defs)
                } else {
                    def
                }
            })
            .collect();
    }
    Ok(defs)
}

/// The global secondary index of this name if a read can use it, which one
/// that is still being created cannot.
///
/// DynamoDB answers a Query or Scan of an index being created as it does for
/// a name the table has never had (eu-west-2, 29 November 2026). A PartiQL
/// read is held to the same rule, in its own wording, without a capture of
/// its own.
///
/// A check that Query and Scan make before they look the index up still
/// answers first. One asking for `ConsistentRead` gets the refusal every
/// global secondary index gives to that, and a PartiQL read of an index with
/// a multi-attribute key gets the refusal for those. DynamoDB was not asked
/// which comes first during a build.
pub(crate) fn find_readable_gsi(meta: &TableMetadata, index_name: &str) -> Result<Option<GsiDef>> {
    Ok(parse_gsi_defs(meta)?
        .into_iter()
        .find(|g| g.index_name == index_name)
        .filter(|g| !super::pending_changes::on_table(meta).index(&g.index_name)))
}

/// The global secondary index of this name, for a Query or Scan of it.
fn readable_gsi(meta: &TableMetadata, index_name: &str) -> Result<GsiDef> {
    find_readable_gsi(meta, index_name)?.ok_or_else(|| {
        DynoxideError::ValidationException(format!(
            "The table does not have the specified index: {index_name}"
        ))
    })
}

/// Build the projected item_json for an index (GSI or LSI) based on projection type.
pub fn build_index_item(
    item: &Item,
    index: &IndexDef,
    table_pk: &str,
    table_sk: Option<&str>,
) -> Item {
    crate::bench_counters::record(&crate::bench_counters::INDEX_ENTRIES_BUILT);
    if index.projection_type == ProjectionType::ALL {
        return item.clone();
    }
    item.iter()
        .filter(|(name, _)| index.projects(name, table_pk, table_sk))
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect()
}

/// Update all GSI tables after an item write (put/update).
/// Handles both insert and update cases.
///
/// Returns a map of GSI name to write capacity units consumed. An index whose
/// stored view the write leaves untouched is absent from the map rather than
/// present and zeroed, so the response omits its arm entirely. `target.old_item` is the
/// item as it stood before the write, or `None` when there was no item.
///
/// `capacity_mode` is the caller's `ReturnConsumedCapacity`, forwarded rather
/// than interpreted, so a call site is right by passing a field it already
/// holds. The map comes back empty when it asks for nothing, and sizing an index
/// costs a projection of the old image per index that nothing else wants.
pub async fn maintain_gsis_after_write<S: StorageBackend>(
    storage: &S,
    meta: &TableMetadata,
    target: &IndexWrite<'_>,
    item: &Item,
) -> Result<HashMap<String, f64>> {
    let gsi_defs = parse_gsi_defs(meta)?;
    maintain_gsis_after_write_with_defs(storage, &gsi_defs, target, item).await
}

/// Defs-accepting form of [`maintain_gsis_after_write`], for callers that
/// parse the definitions once per batch (BatchWriteItem).
pub async fn maintain_gsis_after_write_with_defs<S: StorageBackend>(
    storage: &S,
    gsi_defs: &[GsiDef],
    target: &IndexWrite<'_>,
    item: &Item,
) -> Result<HashMap<String, f64>> {
    let want_capacity = crate::types::capacity_wanted(target.capacity_mode);
    let mut gsi_units: HashMap<String, f64> = HashMap::new();
    let mut ops: Vec<IndexWriteOp> = Vec::new();
    let mut tie_hashes = TieHashes::new(target.pk_attr, target.sk_attr, target.pk, target.sk);

    for gsi in gsi_defs {
        let index = target
            .meta
            .index_table(IndexKind::Gsi, &gsi.index_name)?
            .into_owned();
        // First, remove any existing GSI entry for this base table key
        ops.push(IndexWriteOp::DeleteGsi {
            index: index.clone(),
            table_pk: target.pk.to_string(),
            table_sk: target.sk.to_string(),
        });

        // Insert only when the item belongs in this index (sparse). The entry
        // is built once here and handed to the capacity calculation below,
        // which would otherwise project the same item again.
        let entry = super::index_capacity::entry_for(item, gsi, target.pk_attr, target.sk_attr);
        if let Some(ref entry) = entry {
            let (gsi_pk, gsi_sk) = entry.key.clone();
            let item_json = serde_json::to_string(&entry.projected)
                .map_err(|e| DynoxideError::InternalServerError(e.to_string()))?;

            let partition_hash = gsi.partition_hash(&gsi_pk);
            ops.push(IndexWriteOp::InsertGsi {
                index,
                gsi_pk,
                gsi_sk,
                tie_hash: tie_hashes.for_index(gsi),
                table_pk: target.pk.to_string(),
                table_sk: target.sk.to_string(),
                item_json,
                partition_hash,
            });
        }

        // Capacity is the change to what the index stores, so it is charged even
        // when the item leaves the index and no insert is queued above.
        if want_capacity
            && let Some(units) = super::index_capacity::index_write_units_for(
                target.old_item,
                entry,
                gsi,
                target.pk_attr,
                target.sk_attr,
            )
        {
            gsi_units.insert(gsi.index_name.clone(), units);
        }
    }

    // One batched fan-out call: the per-op loop crossed the wasm bridge once per
    // index operation; this hands the whole list over in a single crossing. The
    // default impl replays it per-item, so native order and behaviour are
    // unchanged.
    storage.apply_index_writes(&ops).await?;
    Ok(gsi_units)
}

/// Remove an item from all GSI tables after a delete.
///
/// Returns a map of GSI name to write capacity units consumed. Only an index the
/// deleted item was actually a member of is charged, sized on the entry it held.
/// `target.old_item` is the deleted item, or `None` when the delete removed nothing.
///
/// `capacity_mode` is the caller's `ReturnConsumedCapacity`, as on
/// [`maintain_gsis_after_write`]. A delete queues its ops from the target key
/// alone, so sizing is the only thing that projects the deleted item at all.
pub async fn maintain_gsis_after_delete<S: StorageBackend>(
    storage: &S,
    meta: &TableMetadata,
    target: &IndexWrite<'_>,
) -> Result<HashMap<String, f64>> {
    let gsi_defs = parse_gsi_defs(meta)?;
    maintain_gsis_after_delete_with_defs(storage, &gsi_defs, target).await
}

/// Defs-accepting form of [`maintain_gsis_after_delete`], for callers that
/// parse the definitions once per batch (BatchWriteItem).
pub async fn maintain_gsis_after_delete_with_defs<S: StorageBackend>(
    storage: &S,
    gsi_defs: &[GsiDef],
    target: &IndexWrite<'_>,
) -> Result<HashMap<String, f64>> {
    let want_capacity = crate::types::capacity_wanted(target.capacity_mode);
    let mut gsi_units: HashMap<String, f64> = HashMap::new();
    let mut ops: Vec<IndexWriteOp> = Vec::new();

    for gsi in gsi_defs {
        ops.push(IndexWriteOp::DeleteGsi {
            index: target
                .meta
                .index_table(IndexKind::Gsi, &gsi.index_name)?
                .into_owned(),
            table_pk: target.pk.to_string(),
            table_sk: target.sk.to_string(),
        });

        if want_capacity
            && let Some(units) = super::index_capacity::index_write_units(
                target.old_item,
                None,
                gsi,
                target.pk_attr,
                target.sk_attr,
            )
        {
            gsi_units.insert(gsi.index_name.clone(), units);
        }
    }

    storage.apply_index_writes(&ops).await?;
    Ok(gsi_units)
}

/// Every partition key and sort key attribute of a GSI, in key-schema order.
pub fn parse_gsi_key_attrs(
    meta: &TableMetadata,
    index_name: &str,
) -> Result<(Vec<String>, Vec<String>)> {
    let gsi = readable_gsi(meta, index_name)?;
    Ok((gsi.hash_attrs, gsi.range_attrs))
}

/// Rebuild every GSI whose key has more than one partition key or sort key
/// attribute from its base table, returning how many were rebuilt.
///
/// Earlier versions accepted such an index but keyed its rows on the first
/// attribute of each kind, so items sorted on the first sort key attribute
/// alone and an item missing a later key attribute was indexed. Both backends
/// run this when they open a database recorded before
/// [`MULTI_ATTRIBUTE_KEYS`](crate::storage_backend::schema::MULTI_ATTRIBUTE_KEYS),
/// through [`run_open_migrations`](super::schema_migrations::run_open_migrations).
/// Single-attribute indexes are stored the same way as before and are left
/// alone.
pub(crate) async fn rebuild_multi_attribute_gsis<S: StorageBackend>(storage: &S) -> Result<usize> {
    let mut rebuilt = 0;
    for table_name in storage.list_table_names().await? {
        // A row named like one of Dynoxide's own tables, or a name SQLite
        // keeps for itself, was left by a CreateTable before 1.8.1 that failed
        // part way, and the SQLite table of its name isn't its own. Step 13
        // gives it tables of its own.
        if crate::storage_backend::sql_builders::is_reserved_table_name(&table_name) {
            continue;
        }
        let Some(meta) = storage.get_table_metadata(&table_name).await? else {
            continue;
        };
        // Only a file below schema version 10 runs this, and such a file
        // stores every table and index under the name builds before 1.9.0
        // gave it.
        let data = DataTable::pre_19(&table_name);
        // A listed table an interrupted CreateTable or DeleteTable left
        // without its data table has no items to rebuild from.
        if !storage.data_table_exists(data).await? {
            continue;
        }
        let key_schema = super::helpers::parse_key_schema(&meta)?;
        for def in parse_gsi_defs(&meta)? {
            if def.hash_attrs.len() <= 1 && def.range_attrs.len() <= 1 {
                continue;
            }
            let index = IndexTable::pre_19(&table_name, IndexKind::Gsi, &def.index_name);
            storage.drop_gsi_table(&index).await?;
            storage.create_gsi_table(&index).await?;
            backfill_gsi_into(storage, data, &key_schema, &def, &index).await?;
            rebuilt += 1;
        }
    }
    Ok(rebuilt)
}

/// Parse key attribute names for a GSI: the first partition key and sort key
/// attribute. See [`parse_gsi_key_attrs`] for every attribute of a
/// multi-attribute key.
pub fn parse_gsi_key_schema(
    meta: &TableMetadata,
    index_name: &str,
) -> Result<(String, Option<String>)> {
    let gsi = readable_gsi(meta, index_name)?;
    Ok((gsi.pk_attr, gsi.sk_attr))
}

/// Backfill the items of the data table `from` into the GSI table `into`,
/// processing in batches.
///
/// An item missing a key attribute is passed over, and so is one whose key
/// value is of another type than the index declares when `gsi_def` checks
/// key types (see [`IndexDef::checking_key_types`]), as `UpdateTable`'s does.
/// DynamoDB leaves both out of a new index and keeps them in the table
/// (eu-west-2, 29 November 2026). The rebuild of an older database's
/// multi-attribute indexes does not check types, so opening one changes no
/// more than it did.
pub(crate) async fn backfill_gsi_into<S: StorageBackend>(
    storage: &S,
    from: DataTable<'_>,
    key_schema: &super::helpers::KeySchema,
    gsi_def: &GsiDef,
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

        let mut rows: Vec<crate::storage_backend::GsiItemRow> = Vec::new();
        for (pk, sk, item_json) in &items {
            let item: crate::types::Item = serde_json::from_str(item_json)
                .map_err(|e| DynoxideError::InternalServerError(format!("Bad item JSON: {e}")))?;

            // Backfill only the items that belong in this index (sparse).
            if let Some((gsi_pk, gsi_sk)) = gsi_def.index_key_strings(&item) {
                let projected = build_index_item(
                    &item,
                    gsi_def,
                    &key_schema.partition_key,
                    key_schema.sort_key.as_deref(),
                );
                let projected_json = serde_json::to_string(&projected)
                    .map_err(|e| DynoxideError::InternalServerError(e.to_string()))?;

                rows.push(crate::storage_backend::GsiItemRow {
                    partition_hash: gsi_def.partition_hash(&gsi_pk),
                    gsi_pk,
                    gsi_sk,
                    tie_hash: gsi_def.tie_hash(
                        &key_schema.partition_key,
                        key_schema.sort_key.as_deref(),
                        pk,
                        sk,
                    ),
                    table_pk: pk.clone(),
                    table_sk: sk.clone(),
                    item_json: projected_json,
                });
            }
        }

        storage.insert_gsi_items(into, &rows).await?;

        let last = &items[items.len() - 1];
        last_pk = Some(last.0.clone());
        last_sk = Some(last.1.clone());

        if items.len() < BATCH_SIZE {
            break;
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(parts: &[&str]) -> String {
        let values: Vec<AttributeValue> = parts
            .iter()
            .map(|p| AttributeValue::S(p.to_string()))
            .collect();
        let refs: Vec<&AttributeValue> = values.iter().collect();
        composite_key_string(&refs).unwrap()
    }

    fn index(hash: &[&str], range: &[&str]) -> IndexDef {
        IndexDef {
            index_name: "i".to_string(),
            pk_attr: hash[0].to_string(),
            sk_attr: range.first().map(|a| a.to_string()),
            hash_attrs: hash.iter().map(|a| a.to_string()).collect(),
            range_attrs: range.iter().map(|a| a.to_string()).collect(),
            projection_type: ProjectionType::ALL,
            non_key_attributes: None,
            key_types: None,
        }
    }

    fn salted_md5(bytes: &[u8]) -> String {
        format!(
            "{:x}",
            md5::compute([b"Outliers".as_slice(), bytes].concat())
        )
    }

    /// The tie digest covers the base key attributes the index key leaves
    /// out. The first two shapes are the ones captured on DynamoDB. The
    /// third, a global index whose sort key is the table's, has one captured
    /// pair of rows, which the partition key bytes alone fit and which plain
    /// table key order fits as well. The rest follow the same rule by
    /// extrapolation.
    #[test]
    fn the_tie_digest_covers_the_base_key_attributes_the_index_key_leaves_out() {
        let on_table = |def: &IndexDef| def.tie_hash("pk", Some("sk"), "S:tie", "S:row-a");

        // A local index on (pk, l): the sort key alone.
        assert_eq!(on_table(&index(&["pk"], &["l"])), salted_md5(b"row-a"));
        assert_eq!(
            index(&["pk"], &["l"]).tie_hash("pk", Some("sk"), "S:tie", "S:row-b"),
            "1d98e9f3fe40b7983dd361d8a0a4c2b1"
        );
        // A global index sharing nothing with the table key: both, with
        // nothing between them.
        assert_eq!(on_table(&index(&["g"], &["l"])), salted_md5(b"tierow-a"));
        assert_eq!(
            on_table(&index(&["g"], &["l"])),
            "7f4723d62a1b04f58191538e6438c479"
        );
        assert_eq!(on_table(&index(&["g"], &[])), salted_md5(b"tierow-a"));
        assert_eq!(
            on_table(&index(&["h1", "h2"], &[])),
            salted_md5(b"tierow-a")
        );
        // A global index whose sort key is the table's: the partition key.
        assert_eq!(on_table(&index(&["g"], &["sk"])), salted_md5(b"tie"));

        // A global index keyed on the table's partition key: the sort key.
        assert_eq!(on_table(&index(&["pk"], &["l"])), salted_md5(b"row-a"));
        assert_eq!(on_table(&index(&["l"], &["pk"])), salted_md5(b"row-a"));
        // An index key holding the whole table key leaves nothing, and no
        // two entries can share it.
        assert_eq!(on_table(&index(&["sk"], &["pk"])), salted_md5(b""));
        // A table without a sort key.
        let hash_only = index(&["g"], &[]);
        assert_eq!(
            hash_only.tie_hash("pk", None, "S:k00", ""),
            "02e7bef35cb168bccc14ad7f8dcfd0eb"
        );
        // Number and binary keys take the bytes the parallel Scan digest
        // takes: the packed number, and the raw bytes.
        let one = AttributeValue::N("1".into()).to_key_string().unwrap();
        let number = hash_only.tie_hash("pk", None, &one, "");
        assert_eq!(
            &number[..6],
            crate::storage::compute_hash_prefix(&AttributeValue::N("1".into()))
        );
        assert_ne!(number, salted_md5(b"1"));
        let binary = AttributeValue::B(vec![0, 255, 16]);
        assert_eq!(
            hash_only.tie_hash("pk", None, &binary.to_key_string().unwrap(), ""),
            salted_md5(&[0, 255, 16])
        );
    }

    #[test]
    fn a_composite_key_orders_part_by_part() {
        // Ascending by the first part, then the second. A value sorts ahead of
        // a longer one it is a prefix of, whatever comes after it, and the two
        // characters the encoding escapes keep their place among the others.
        let ascending = [
            key(&["a", "z"]),
            key(&["a\u{0}", "a"]),
            key(&["a\u{1}", "a"]),
            key(&["a\u{2}", "a"]),
            key(&["ab", "a"]),
            key(&["ab", "b"]),
            key(&["b", "a"]),
        ];
        for pair in ascending.windows(2) {
            assert!(
                pair[0] < pair[1],
                "{:?} should sort before {:?}",
                pair[0],
                pair[1]
            );
        }
    }

    #[test]
    fn a_single_attribute_key_is_stored_as_before() {
        let n = AttributeValue::N("-2.5".into());
        assert_eq!(composite_key_string(&[&n]), n.to_key_string());
    }
}
