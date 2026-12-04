use crate::actions::gsi;
use crate::actions::helpers;
use crate::actions::lsi;
use crate::errors::{DynoxideError, Result};
use crate::storage_backend::BaseItemRow;
use crate::storage_backend::{IndexKind, StorageBackend};
use crate::types::billed_item_size;
use crate::{ImportOptions, ImportResult};
use web_time::SystemTime;

/// Execute a bulk import of items into a table.
///
/// All items are inserted in a single transaction. If any item fails,
/// the entire import is rolled back.
pub async fn execute<S: StorageBackend>(
    storage: &S,
    table_name: &str,
    mut items: Vec<crate::types::Item>,
    options: &ImportOptions,
) -> Result<ImportResult> {
    let mode = Mode::Whole {
        skip_gsi_deletes: false,
    };
    execute_inner(storage, table_name, &mut items, options, mode)
        .await
        .map(|(result, _)| result)
        .map_err(|failure| failure.error)
}

/// Bulk import with option to skip GSI deletes.
///
/// When `skip_gsi_deletes` is true, the DELETE-before-INSERT on GSI tables
/// is skipped entirely. The caller must guarantee there are no pre-existing
/// rows whose GSI keys could become stale (i.e., fresh database).
pub async fn execute_skip_gsi_deletes<S: StorageBackend>(
    storage: &S,
    table_name: &str,
    mut items: Vec<crate::types::Item>,
    options: &ImportOptions,
) -> Result<ImportResult> {
    let mode = Mode::Whole {
        skip_gsi_deletes: true,
    };
    execute_inner(storage, table_name, &mut items, options, mode)
        .await
        .map(|(result, _)| result)
        .map_err(|failure| failure.error)
}

/// A batch of the `import` command, which keeps the items so that a batch
/// that failed can be sent again.
///
/// With `skip_refused` false the batch is imported whole or not at all, as
/// [`execute`] imports it (with the GSI deletes skipped when `fresh`). With
/// it true, an item the import refuses is left out and the rest are
/// imported, in one transaction, with the GSI deletes made whatever `fresh`
/// says: an earlier item under the key of a refused one then keeps its index
/// entries. The refused items come back with their positions, in order.
#[cfg(feature = "import")]
pub(crate) async fn execute_batch<S: StorageBackend>(
    storage: &S,
    table_name: &str,
    items: &mut [crate::types::Item],
    fresh: bool,
    skip_refused: bool,
) -> std::result::Result<(ImportResult, Vec<(usize, DynoxideError)>), Failure> {
    let mode = if skip_refused {
        Mode::SkipRefused
    } else {
        Mode::Whole {
            skip_gsi_deletes: fresh,
        }
    };
    execute_inner(storage, table_name, items, &ImportOptions::default(), mode).await
}

/// An import that failed, with the position of the item it refused when the
/// failure was an item's.
#[derive(Debug)]
pub(crate) struct Failure {
    #[cfg_attr(not(feature = "import"), allow(dead_code))]
    pub(crate) item: Option<usize>,
    pub(crate) error: DynoxideError,
}

impl From<DynoxideError> for Failure {
    fn from(error: DynoxideError) -> Self {
        Failure { item: None, error }
    }
}

/// How an import answers an item it refuses.
#[derive(Clone, Copy)]
enum Mode {
    /// The import fails whole.
    Whole { skip_gsi_deletes: bool },
    /// The item is left out and the rest are imported.
    #[cfg_attr(not(feature = "import"), allow(dead_code))]
    SkipRefused,
}

/// Why an import refuses an item.
enum Refusal {
    /// The item is not a valid item of the table: a key missing or of the
    /// wrong type, an index key of the wrong type, or an invalid value.
    Invalid(DynoxideError),
    /// The item is over one of the limits a live write holds it to.
    OverALimit(DynoxideError),
}

/// The import's refusal of `item`, if it has one.
///
/// The limits are those a live write holds an item to, in PutItem's words:
/// 400KB for the item, with its entries in the table's local secondary
/// indexes counted towards it, and the size of a key for a secondary index
/// key value. DynamoDB was captured holding the last two in eu-west-2 on
/// 2026-11-29. An import has no DynamoDB counterpart to capture; it holds an
/// item to them so that it stores nothing a live write could not have stored.
fn refusal(
    item: &crate::types::Item,
    key_schema: &helpers::KeySchema,
    meta: &crate::storage::TableMetadata,
) -> Result<Option<Refusal>> {
    // A NULL that isn't true or a malformed number, which a PutItem's reader
    // refuses before anything else, keys included, in its enveloped words.
    // PutItem's reader is on the current layer. With two in one item, HTTP
    // reports the one first in the request's text, which an item built in
    // Rust doesn't have, so this reports the one the shared walk meets first.
    let layer = crate::validation::ValueLayer::Current;
    if let Err(e) = crate::validation::first_unreadable_in_map(item, layer) {
        let message = match e {
            DynoxideError::EnvelopedValidation(m) | DynoxideError::ValidationException(m) => m,
            other => return Err(other),
        };
        return Ok(Some(Refusal::Invalid(DynoxideError::ValidationException(
            crate::validation::envelope_message(&message),
        ))));
    }
    // The import variant keeps the classic key checks but skips the vector
    // write validation: like the UpdateTable backfill, an import
    // sparse-skips exactly the vector shapes a live write rejects, importing
    // the base item with no shadow row.
    if let Err(e) = helpers::validate_item_keys_for_import(item, key_schema, meta) {
        return Ok(Some(Refusal::Invalid(e)));
    }
    if let Err(e) = crate::validation::validate_item_attribute_values(item) {
        return Ok(Some(Refusal::Invalid(e)));
    }
    let item_size = crate::types::item_size(item);
    if item_size > crate::types::MAX_ITEM_SIZE
        || (meta.lsi_definitions.is_some()
            && helpers::over_limit_with_local_index_entries(item, item_size, meta, key_schema)?)
    {
        return Ok(Some(Refusal::OverALimit(
            DynoxideError::ValidationException(
                "Item size has exceeded the maximum allowed size".to_string(),
            ),
        )));
    }
    if let Err(refusal) = helpers::refuse_oversized_index_keys(item, meta, key_schema, None) {
        return Ok(Some(Refusal::OverALimit(refusal)));
    }
    Ok(None)
}

async fn execute_inner<S: StorageBackend>(
    storage: &S,
    table_name: &str,
    items: &mut [crate::types::Item],
    options: &ImportOptions,
    mode: Mode,
) -> std::result::Result<(ImportResult, Vec<(usize, DynoxideError)>), Failure> {
    let skip_gsi_deletes = matches!(
        mode,
        Mode::Whole {
            skip_gsi_deletes: true
        }
    );
    // 1. Require table exists. With strict timing on, an import is served
    // whatever is pending on the table, so a table still being created has
    // been served as ready and is not reported CREATING again.
    super::pending_changes::served(table_name);
    let meta = helpers::require_table(storage, table_name).await?;
    let key_schema = helpers::parse_key_schema(&meta)?;

    // 2. Empty vec: no-op
    let item_count = items.len();
    if items.is_empty() {
        return Ok((
            ImportResult {
                items_imported: 0,
                bytes_imported: 0,
            },
            Vec::new(),
        ));
    }

    // 3. Parse GSI, LSI, and vector index definitions once (outside the loop)
    let gsi_defs = gsi::parse_gsi_defs(&meta)?;
    let lsi_defs = lsi::parse_lsi_defs(&meta)?;
    let vector_defs = super::vector_index::parse_vector_defs(&meta)?;
    let attr_defs = super::vector_index::parse_attr_defs(&meta)?;
    let data = meta.data_table();
    let gsi_tables = gsi_defs
        .iter()
        .map(|def| meta.index_table(IndexKind::Gsi, &def.index_name))
        .collect::<Result<Vec<_>>>()?;
    let lsi_tables = lsi_defs
        .iter()
        .map(|def| meta.index_table(IndexKind::Lsi, &def.index_name))
        .collect::<Result<Vec<_>>>()?;

    let now = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
        .as_secs_f64();
    let cached_at_val: Option<f64> = if options.set_cached_at {
        Some(now)
    } else {
        None
    };

    // Flush accumulated base rows to one bulk insert every FLUSH_BATCH items so
    // a large import does not buffer every row's JSON in memory at once.
    const FLUSH_BATCH: usize = 1000;
    let mut total_bytes: usize = 0;

    // A fresh import skips the delete half of the index fan-out, so an
    // intra-batch duplicate key would strand the earlier occurrence's index
    // rows as ghosts (the base row is simply overwritten). Dedupe by key,
    // keeping the last occurrence: only the item that finally owns a key gets
    // an index fan-out. Items whose keys do not extract pass through here and
    // fail the per-item validation below instead.
    let last_occurrence: std::collections::HashMap<(String, String), usize> = if skip_gsi_deletes {
        items
            .iter()
            .enumerate()
            .filter_map(|(idx, item)| {
                helpers::extract_key_strings(item, &key_schema)
                    .ok()
                    .map(|key| (key, idx))
            })
            .collect()
    } else {
        std::collections::HashMap::new()
    };

    // The items refused under `Mode::SkipRefused`, and under `Mode::Whole`
    // the position of the item that failed the import.
    let mut refused: Vec<(usize, DynoxideError)> = Vec::new();
    let mut failed_at: Option<usize> = None;

    // The whole import is one transaction: any failure rolls everything back.
    let outcome = helpers::with_write_transaction(storage, async {
        // The stream the import records in, and the next sequence number, read
        // once, inside the transaction, rather than taken from table metadata
        // another process may have made stale.
        let stream = if options.record_streams {
            storage.stream_for_write(&meta).await?
        } else {
            None
        };
        let recording = stream.is_some();
        let (view_type, mut next_seq) = stream.unwrap_or_default();

        let mut base_rows: Vec<BaseItemRow> = Vec::with_capacity(item_count.min(FLUSH_BATCH));

        // The item each key held last in this import, so a stream record for a
        // key written twice carries the item it replaced. Base rows flush in
        // batches, so storage alone can miss one written earlier in the import.
        let mut imported: std::collections::HashMap<(String, String), crate::types::Item> =
            std::collections::HashMap::new();

        // The first item refused for one of the limits, when the import fails
        // whole. Nothing after it is written, the rest are still validated,
        // and the import fails with this once they have all passed: an item
        // with another fault, anywhere in the import, is still reported for
        // that fault. So data an earlier release stored past a limit cannot be
        // imported as it is.
        let mut over_a_limit: Option<(usize, DynoxideError)> = None;

        for (idx, item) in items.iter_mut().enumerate() {
            // 5. Validate the item.
            match (refusal(item, &key_schema, &meta)?, mode) {
                (Some(Refusal::Invalid(e) | Refusal::OverALimit(e)), Mode::SkipRefused) => {
                    refused.push((idx, e));
                    continue;
                }
                (Some(Refusal::Invalid(e)), Mode::Whole { .. }) => {
                    failed_at = Some(idx);
                    return Err(e);
                }
                (Some(Refusal::OverALimit(e)), Mode::Whole { .. }) => {
                    over_a_limit.get_or_insert((idx, e));
                    continue;
                }
                (None, _) if over_a_limit.is_some() => continue,
                (None, _) => {}
            }

            // Deduplicate sets (in-place, no clone needed)
            crate::validation::normalize_item_sets(item);

            // TODO: validation must precede this call -- if reaching this line, caller has already validated keys.
            let (pk, sk) = helpers::extract_key_strings(item, &key_schema)?;

            // 6. Serialize and calculate size: the billed size, which
            // TableSizeBytes sums, with a vector attribute at 4 bytes per
            // dimension.
            let item_json = serde_json::to_string(&*item).map_err(|e| {
                DynoxideError::InternalServerError(format!("JSON serialization failed: {e}"))
            })?;
            let size = billed_item_size(item, &vector_defs);
            total_bytes += size;

            // On the fresh-import path, only the last occurrence of a key
            // fans out to the indexes (see `last_occurrence` above); with
            // deletes enabled every occurrence fans out and the deletes keep
            // the index rows consistent.
            let index_fan_out =
                !skip_gsi_deletes || last_occurrence.get(&(pk.clone(), sk.clone())) == Some(&idx);

            // The tie digest of this item's key, once for each set of key
            // attributes its indexes leave out.
            let mut tie_hashes = gsi::TieHashes::new(
                &key_schema.partition_key,
                key_schema.sort_key.as_deref(),
                &pk,
                &sk,
            );

            // 8. Maintain GSI tables (sparse: skip items missing the GSI pk or sk)
            for (gsi_def, gsi_table) in gsi_defs.iter().zip(&gsi_tables).filter(|_| index_fan_out) {
                // Delete any existing GSI entry for this base table key
                // (skipped on fresh import: no stale entries to clean up)
                if !skip_gsi_deletes {
                    storage.delete_gsi_item(gsi_table, &pk, &sk).await?;
                }

                // Insert only when the item belongs in this index (sparse).
                if let Some((gsi_pk, gsi_sk)) = gsi_def.index_key_strings(item) {
                    // For ALL projection, reuse the base table JSON directly
                    // (avoids cloning the item HashMap and re-serializing)
                    let projected_json =
                        if gsi_def.projection_type == crate::types::ProjectionType::ALL {
                            item_json.clone()
                        } else {
                            let projected = gsi::build_index_item(
                                item,
                                gsi_def,
                                &key_schema.partition_key,
                                key_schema.sort_key.as_deref(),
                            );
                            serde_json::to_string(&projected).map_err(|e| {
                                DynoxideError::InternalServerError(format!(
                                    "GSI JSON serialization failed: {e}"
                                ))
                            })?
                        };

                    let tie_hash = tie_hashes.for_index(gsi_def);
                    storage
                        .insert_gsi_item(
                            gsi_table,
                            &gsi_pk,
                            &gsi_sk,
                            &tie_hash,
                            &pk,
                            &sk,
                            &projected_json,
                            &gsi_def.partition_hash(&gsi_pk),
                        )
                        .await?;
                }
            }

            // 8b. Maintain LSI tables (sparse: skip items without a scalar LSI sk)
            for (lsi_def, lsi_table) in lsi_defs.iter().zip(&lsi_tables).filter(|_| index_fan_out) {
                // Delete any existing LSI entry for this base table key
                if !skip_gsi_deletes {
                    storage.delete_lsi_item(lsi_table, &pk, &sk).await?;
                }

                // Insert only when the item belongs in this index (sparse).
                if let Some((lsi_pk, lsi_sk)) = lsi_def.index_key_strings(item) {
                    // For ALL projection, reuse the base table JSON directly
                    let projected_json =
                        if lsi_def.projection_type == crate::types::ProjectionType::ALL {
                            item_json.clone()
                        } else {
                            let projected = gsi::build_index_item(
                                item,
                                lsi_def,
                                &key_schema.partition_key,
                                key_schema.sort_key.as_deref(),
                            );
                            serde_json::to_string(&projected).map_err(|e| {
                                DynoxideError::InternalServerError(format!(
                                    "LSI JSON serialization failed: {e}"
                                ))
                            })?
                        };

                    let tie_hash = tie_hashes.for_index(lsi_def);
                    storage
                        .insert_lsi_item(
                            lsi_table,
                            &lsi_pk,
                            &lsi_sk,
                            &tie_hash,
                            &pk,
                            &sk,
                            &projected_json,
                            &lsi_def.partition_hash(&lsi_pk),
                        )
                        .await?;
                }
            }

            // 8c. Maintain vector index shadow tables through the shared
            // fan-out so this block cannot drift from the live-write
            // derivation. The row derivation sparse-skips every shape a live
            // write would reject (the backfill asymmetry), so an invalid
            // vector value imports its base item with no shadow row.
            if index_fan_out {
                let target = super::gsi::IndexWrite {
                    meta: &meta,
                    pk: &pk,
                    sk: &sk,
                    pk_attr: &key_schema.partition_key,
                    sk_attr: key_schema.sort_key.as_deref(),
                    old_item: None,
                    capacity_mode: None,
                };
                // An import reports no capacity, so the fan-out is asked for
                // none and skips deriving the old image to size it.
                let _ = super::vector_index::maintain_vector_indexes_after_write_with_defs(
                    storage,
                    &vector_defs,
                    &attr_defs,
                    &target,
                    item,
                    skip_gsi_deletes,
                )
                .await?;
            }

            // 9. Optional stream recording. An item that replaces one records a
            // MODIFY carrying the old item, as a PutItem over the key does. A
            // fresh import has nothing stored to replace.
            if recording {
                let old_item = match imported.get(&(pk.clone(), sk.clone())) {
                    Some(earlier) => Some(earlier.clone()),
                    None if skip_gsi_deletes => None,
                    None => storage
                        .get_item(data, &pk, &sk)
                        .await?
                        .map(|json| {
                            serde_json::from_str::<crate::types::Item>(&json).map_err(|e| {
                                DynoxideError::InternalServerError(format!(
                                    "Bad item JSON in storage: {e}"
                                ))
                            })
                        })
                        .transpose()?,
                };
                let seq = next_seq;
                next_seq += 1;
                let shard_id = crate::streams::shard_id(table_name);
                let keys_json = {
                    let mut keys = std::collections::HashMap::new();
                    if let Some(v) = item.get(&key_schema.partition_key) {
                        keys.insert(key_schema.partition_key.clone(), v.clone());
                    }
                    if let Some(ref sk_name) = key_schema.sort_key
                        && let Some(v) = item.get(sk_name)
                    {
                        keys.insert(sk_name.clone(), v.clone());
                    }
                    serde_json::to_string(&keys).unwrap_or_default()
                };
                let (new_image, old_image) =
                    crate::streams::stream_images(&view_type, old_item.as_ref(), Some(&*item));
                let event_name = if old_item.is_some() {
                    "MODIFY"
                } else {
                    "INSERT"
                };
                // From the storage clock, as a live write's record is.
                let now_ms = crate::storage_backend::clock::stream_record_millis(storage.clock());
                storage
                    .insert_stream_record_at_ms(
                        table_name,
                        event_name,
                        &keys_json,
                        new_image.as_deref(),
                        old_image.as_deref(),
                        &seq.to_string(),
                        &shard_id,
                        now_ms,
                        None,
                    )
                    .await?;
                imported.insert((pk.clone(), sk.clone()), item.clone());
            }

            // Collect the base row; base inserts flush in batches here (and a
            // final flush after the loop), all inside this one transaction.
            base_rows.push(BaseItemRow {
                pk,
                sk,
                item_json,
                item_size: size,
                cached_at: cached_at_val,
            });
            if base_rows.len() >= FLUSH_BATCH {
                storage.put_base_items(data, &base_rows).await?;
                base_rows.clear();
            }
        }
        // Every item has been validated; failing here rolls back what the
        // items ahead of the refused one wrote.
        if let Some((idx, refusal)) = over_a_limit {
            failed_at = Some(idx);
            return Err(refusal);
        }
        if !base_rows.is_empty() {
            storage.put_base_items(data, &base_rows).await?;
        }
        Ok(())
    })
    .await;
    if let Err(error) = outcome {
        return Err(Failure {
            item: failed_at,
            error,
        });
    }

    Ok((
        ImportResult {
            items_imported: item_count - refused.len(),
            bytes_imported: total_bytes,
        },
        refused,
    ))
}

#[cfg(test)]
mod tests {
    use crate::ImportOptions;
    use crate::actions::create_table;
    use crate::storage::Storage;
    use crate::storage_backend::StorageBackend;

    /// A failed import rolls the whole batch back: GSI entries written before
    /// the failure (and any base rows) are undone, leaving the table empty.
    #[test]
    fn import_rolls_back_when_gsi_fan_out_fails() {
        let storage = Storage::memory().unwrap();

        let create = serde_json::from_value(serde_json::json!({
            "TableName": "Orders",
            "BillingMode": "PAY_PER_REQUEST",
            "KeySchema": [{"AttributeName": "UserId", "KeyType": "HASH"}],
            "AttributeDefinitions": [
                {"AttributeName": "UserId", "AttributeType": "S"},
                {"AttributeName": "Status", "AttributeType": "S"}
            ],
            "GlobalSecondaryIndexes": [
                {"IndexName": "StatusIndex", "KeySchema": [{"AttributeName": "Status", "KeyType": "HASH"}], "Projection": {"ProjectionType": "ALL"}}
            ]
        }))
        .unwrap();
        pollster::block_on(create_table::execute(&storage, create)).unwrap();

        // Break the GSI fan-out by dropping its physical table.
        let meta = storage.get_table_metadata("Orders").unwrap().unwrap();
        storage
            .drop_gsi_table(
                &meta
                    .index_table(crate::storage_backend::IndexKind::Gsi, "StatusIndex")
                    .unwrap(),
            )
            .unwrap();

        let items: Vec<crate::types::Item> = vec![
            serde_json::from_value(
                serde_json::json!({"UserId": {"S": "u1"}, "Status": {"S": "SHIPPED"}}),
            )
            .unwrap(),
        ];
        let res = pollster::block_on(super::execute(
            &storage,
            "Orders",
            items,
            &ImportOptions::default(),
        ));
        assert!(
            res.is_err(),
            "a mid-fan-out failure must surface as an error"
        );

        // The whole import rolled back: no base rows landed.
        let count = pollster::block_on(<Storage as StorageBackend>::count_items(
            &storage,
            meta.data_table(),
        ))
        .unwrap();
        assert_eq!(
            count, 0,
            "import must roll back entirely when fan-out fails"
        );
    }
}
