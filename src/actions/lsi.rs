//! LSI maintenance helpers.
//!
//! Handles keeping LSI tables in sync with base table writes.

use super::gsi::IndexWrite;
use crate::errors::{DynoxideError, Result};
use crate::storage::TableMetadata;
use crate::storage_backend::{DataTable, IndexKind, IndexTable, IndexWriteOp, StorageBackend};
use crate::types::{AttributeValue, Item, KeyType, LocalSecondaryIndex};
use std::collections::HashMap;

/// Type alias: LSI definitions reuse the shared IndexDef from gsi.
pub type LsiDef = super::gsi::IndexDef;

/// Convert a single LocalSecondaryIndex to an LsiDef.
pub fn lsi_to_def(lsi: &LocalSecondaryIndex) -> Result<LsiDef> {
    let pk_attr = lsi
        .key_schema
        .iter()
        .find(|k| k.key_type == KeyType::HASH)
        .map(|k| k.attribute_name.clone())
        .ok_or_else(|| DynoxideError::InternalServerError("LSI missing HASH key".to_string()))?;

    let sk_attr = lsi
        .key_schema
        .iter()
        .find(|k| k.key_type == KeyType::RANGE)
        .map(|k| k.attribute_name.clone());

    // An LSI key is the table's partition key and one sort key attribute.
    let hash_attrs = vec![pk_attr.clone()];
    let range_attrs = sk_attr.iter().cloned().collect();
    Ok(LsiDef {
        index_name: lsi.index_name.clone(),
        pk_attr,
        sk_attr,
        hash_attrs,
        range_attrs,
        projection_type: lsi.projection.projection_type.clone().unwrap_or_default(),
        non_key_attributes: lsi.projection.non_key_attributes.clone(),
        key_types: None,
    })
}

/// Parse LSI definitions from table metadata.
pub fn parse_lsi_defs(meta: &TableMetadata) -> Result<Vec<LsiDef>> {
    if meta.lsi_definitions.is_some() {
        crate::bench_counters::record(&crate::bench_counters::INDEX_DEFS_PARSES);
    }
    let lsis: Vec<LocalSecondaryIndex> = match meta.lsi_definitions.as_ref() {
        Some(json) => serde_json::from_str(json)
            .map_err(|e| DynoxideError::InternalServerError(format!("Bad LSI JSON: {e}")))?,
        None => return Ok(Vec::new()),
    };

    lsis.iter().map(lsi_to_def).collect()
}

/// The most local secondary indexes a table can have. CreateTable refuses a
/// sixth.
pub(crate) const MAX_LOCAL_SECONDARY_INDEXES: usize = 5;

/// The bytes `item`'s entries in the local secondary indexes `lsi_defs` come
/// to, where `item_size` is [`crate::types::item_size`] of the item.
///
/// DynamoDB holds an item and its local secondary index entries to the 400KB
/// limit together, so a write adds this to the item's own size before it
/// checks the limit. An entry is what the index stores: the whole item under
/// an ALL projection, otherwise the table's keys, the index's sort key and
/// any attributes the projection includes. An item with no key value for an
/// index has no entry in it.
///
/// Worked out from the item as it stands, without building the entries, so it
/// costs a pass over the item's attributes for each index that doesn't project
/// everything and nothing for one that does. It gives the figure
/// [`super::index_capacity::entry_for`] sizes the built entry at.
pub(crate) fn lsi_entries_size(
    item: &Item,
    item_size: usize,
    lsi_defs: &[LsiDef],
    table_pk: &str,
    table_sk: Option<&str>,
) -> usize {
    // The sparse-index rule of `IndexDef::index_key_strings`, without building
    // the key strings: every key attribute present and of a type a key can be.
    let has_entry = |lsi: &LsiDef| {
        lsi.hash_attrs.iter().chain(&lsi.range_attrs).all(|attr| {
            matches!(
                item.get(attr),
                Some(AttributeValue::S(_) | AttributeValue::N(_) | AttributeValue::B(_))
            )
        })
    };
    lsi_defs
        .iter()
        .filter(|lsi| has_entry(lsi))
        .map(|lsi| match lsi.projection_type {
            crate::types::ProjectionType::ALL => item_size,
            _ => item
                .iter()
                .filter(|(name, _)| lsi.projects(name, table_pk, table_sk))
                .map(|(name, value)| name.len() + value.size())
                .sum(),
        })
        .sum()
}

/// Parse key attribute names for an LSI.
pub fn parse_lsi_key_schema(
    meta: &TableMetadata,
    index_name: &str,
) -> Result<(String, Option<String>)> {
    let lsi_defs = parse_lsi_defs(meta)?;
    let lsi = lsi_defs
        .into_iter()
        .find(|l| l.index_name == index_name)
        .ok_or_else(|| {
            DynoxideError::ValidationException(format!(
                "The table does not have the specified index: {index_name}"
            ))
        })?;
    Ok((lsi.pk_attr, lsi.sk_attr))
}

/// Backfill the items of the data table `from` into the LSI table `into`,
/// processing in batches like [`super::gsi::backfill_gsi_into`]. An LSI is
/// only ever created with its table, so the one caller is the open that gives
/// an index a table of its own. Each entry is the one a live write of the item
/// stores.
pub(crate) async fn backfill_lsi_into<S: StorageBackend>(
    storage: &S,
    from: DataTable<'_>,
    key_schema: &super::helpers::KeySchema,
    lsi_def: &LsiDef,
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
        let mut ops = Vec::new();
        for (pk, sk, item_json) in &items {
            let item: Item = serde_json::from_str(item_json)
                .map_err(|e| DynoxideError::InternalServerError(format!("Bad item JSON: {e}")))?;
            let Some(entry) = super::index_capacity::entry_for(
                &item,
                lsi_def,
                &key_schema.partition_key,
                key_schema.sort_key.as_deref(),
            ) else {
                continue;
            };
            let (lsi_pk, lsi_sk) = entry.key;
            ops.push(IndexWriteOp::InsertLsi {
                partition_hash: lsi_def.partition_hash(&lsi_pk),
                index: into.clone().into_owned(),
                pk: lsi_pk,
                sk: lsi_sk,
                tie_hash: lsi_def.tie_hash(
                    &key_schema.partition_key,
                    key_schema.sort_key.as_deref(),
                    pk,
                    sk,
                ),
                base_pk: pk.clone(),
                base_sk: sk.clone(),
                item_json: serde_json::to_string(&entry.projected)
                    .map_err(|e| DynoxideError::InternalServerError(e.to_string()))?,
            });
        }
        storage.apply_index_writes(&ops).await?;
        let last = &items[items.len() - 1];
        last_pk = Some(last.0.clone());
        last_sk = Some(last.1.clone());
        if items.len() < BATCH_SIZE {
            break;
        }
    }
    Ok(())
}

/// Update all LSI tables after an item write (put/update).
/// Handles both insert and update cases.
///
/// Returns a map of LSI name to write capacity units consumed, on the same terms
/// as the GSI fan-out: an index the write leaves untouched is absent from the map
/// rather than present and zeroed. `capacity_mode` gates the sizing on the same
/// terms too, so see [`super::gsi::maintain_gsis_after_write`].
pub async fn maintain_lsis_after_write<S: StorageBackend>(
    storage: &S,
    meta: &TableMetadata,
    target: &IndexWrite<'_>,
    item: &Item,
) -> Result<HashMap<String, f64>> {
    let lsi_defs = parse_lsi_defs(meta)?;
    maintain_lsis_after_write_with_defs(storage, &lsi_defs, target, item).await
}

/// Defs-accepting form of [`maintain_lsis_after_write`], for callers that
/// parse the definitions once per batch (BatchWriteItem).
pub async fn maintain_lsis_after_write_with_defs<S: StorageBackend>(
    storage: &S,
    lsi_defs: &[LsiDef],
    target: &IndexWrite<'_>,
    item: &Item,
) -> Result<HashMap<String, f64>> {
    let want_capacity = crate::types::capacity_wanted(target.capacity_mode);
    let mut lsi_units: HashMap<String, f64> = HashMap::new();
    let mut ops: Vec<IndexWriteOp> = Vec::new();
    let mut tie_hashes =
        super::gsi::TieHashes::new(target.pk_attr, target.sk_attr, target.pk, target.sk);

    for lsi in lsi_defs {
        let index = target
            .meta
            .index_table(IndexKind::Lsi, &lsi.index_name)?
            .into_owned();
        // First, remove any existing LSI entry for this base table key
        ops.push(IndexWriteOp::DeleteLsi {
            index: index.clone(),
            base_pk: target.pk.to_string(),
            base_sk: target.sk.to_string(),
        });

        // Insert only when the item belongs in this index (sparse): an LSI shares
        // the table partition key, so membership rests on a present, scalar sort key.
        // Built once here and handed to the capacity calculation below, which
        // would otherwise project the same item again.
        let entry = super::index_capacity::entry_for(item, lsi, target.pk_attr, target.sk_attr);
        if let Some(ref entry) = entry {
            let (lsi_pk, lsi_sk) = entry.key.clone();
            let item_json = serde_json::to_string(&entry.projected)
                .map_err(|e| DynoxideError::InternalServerError(e.to_string()))?;

            ops.push(IndexWriteOp::InsertLsi {
                partition_hash: lsi.partition_hash(&lsi_pk),
                index,
                pk: lsi_pk,
                sk: lsi_sk,
                tie_hash: tie_hashes.for_index(lsi),
                base_pk: target.pk.to_string(),
                base_sk: target.sk.to_string(),
                item_json,
            });
        }

        if want_capacity
            && let Some(units) = super::index_capacity::index_write_units_for(
                target.old_item,
                entry,
                lsi,
                target.pk_attr,
                target.sk_attr,
            )
        {
            lsi_units.insert(lsi.index_name.clone(), units);
        }
    }

    storage.apply_index_writes(&ops).await?;
    Ok(lsi_units)
}

/// Remove an item from all LSI tables after a delete.
///
/// Returns a map of LSI name to write capacity units consumed, charging only the
/// indexes the deleted item was a member of. `capacity_mode` gates the sizing as
/// it does on [`super::gsi::maintain_gsis_after_delete`].
pub async fn maintain_lsis_after_delete<S: StorageBackend>(
    storage: &S,
    meta: &TableMetadata,
    target: &IndexWrite<'_>,
) -> Result<HashMap<String, f64>> {
    let lsi_defs = parse_lsi_defs(meta)?;
    maintain_lsis_after_delete_with_defs(storage, &lsi_defs, target).await
}

/// Defs-accepting form of [`maintain_lsis_after_delete`], for callers that
/// parse the definitions once per batch (BatchWriteItem).
pub async fn maintain_lsis_after_delete_with_defs<S: StorageBackend>(
    storage: &S,
    lsi_defs: &[LsiDef],
    target: &IndexWrite<'_>,
) -> Result<HashMap<String, f64>> {
    let want_capacity = crate::types::capacity_wanted(target.capacity_mode);
    let mut lsi_units: HashMap<String, f64> = HashMap::new();
    let mut ops: Vec<IndexWriteOp> = Vec::new();

    for lsi in lsi_defs {
        ops.push(IndexWriteOp::DeleteLsi {
            index: target
                .meta
                .index_table(IndexKind::Lsi, &lsi.index_name)?
                .into_owned(),
            base_pk: target.pk.to_string(),
            base_sk: target.sk.to_string(),
        });

        if want_capacity
            && let Some(units) = super::index_capacity::index_write_units(
                target.old_item,
                None,
                lsi,
                target.pk_attr,
                target.sk_attr,
            )
        {
            lsi_units.insert(lsi.index_name.clone(), units);
        }
    }

    storage.apply_index_writes(&ops).await?;
    Ok(lsi_units)
}
