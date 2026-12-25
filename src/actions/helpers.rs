use crate::errors::{DynoxideError, Result};
use crate::storage::TableMetadata;
use crate::storage_backend::{IndexKind, StorageBackend};
use crate::types::{
    AttributeDefinition, AttributeValue, KeySchemaElement, KeyType, ScalarAttributeType,
};
use crate::validation::ClassifiedValidationError;
use std::collections::{HashMap, HashSet};
use std::future::Future;

/// Run `body` inside a single backend write transaction.
///
/// Commits on success; if the commit itself fails, rolls back and surfaces the
/// failure rather than leaving the connection stuck mid-transaction (a leftover
/// open transaction makes the next `begin_transaction` fail). On any error from
/// `body`, rolls back; if that rollback also fails, surfaces a combined error.
/// A rollback that fails only because SQLite has already ended the transaction
/// itself (it rolls the whole transaction back on a full disk, among other
/// errors) adds nothing, and the error that stopped the write is returned as
/// it is.
/// A commit that fails for the same reason, after a body that got past the
/// error, is reported as a write that was not committed, naming what SQLite
/// kept and what it rolled back.
///
/// This is the single place the write-transaction lifecycle policy lives, so
/// every write path handles a failed commit or rollback identically.
pub async fn with_write_transaction<S, T, F>(storage: &S, body: F) -> Result<T>
where
    S: StorageBackend,
    F: Future<Output = Result<T>>,
{
    #[cfg(test)]
    if let Some(pause) = BEFORE_BEGIN.with(|pause| pause.borrow_mut().take()) {
        pause();
    }
    storage.begin_transaction().await?;
    match body.await {
        Ok(value) => match storage.commit().await {
            Ok(()) => Ok(value),
            // SQLite ended the transaction itself after an earlier error the
            // body got past, so there is nothing to commit or roll back.
            Err(commit_err) if found_no_transaction(&commit_err) => {
                Err(DynoxideError::InternalServerError(
                    "the write was not committed: SQLite ended its transaction after an \
                     earlier error, so what ran before that error was rolled back, and \
                     anything run after it was applied on its own"
                        .to_string(),
                ))
            }
            Err(commit_err) => match storage.rollback().await {
                Err(rb_err) if !found_no_transaction(&rb_err) => {
                    Err(DynoxideError::InternalServerError(format!(
                        "commit failed ({commit_err}) and rollback also failed ({rb_err})"
                    )))
                }
                _ => Err(commit_err.into()),
            },
        },
        Err(e) => match storage.rollback().await {
            Err(rb_err) if !found_no_transaction(&rb_err) => {
                Err(DynoxideError::InternalServerError(format!(
                    "operation failed ({e}) and rollback also failed ({rb_err})"
                )))
            }
            _ => Err(e),
        },
    }
}

#[cfg(test)]
thread_local! {
    /// Run by the next [`with_write_transaction`] on this thread, before its
    /// BEGIN: where a write has looked its table up and not yet taken the
    /// write lock, for a test to have another connection change the table.
    pub(crate) static BEFORE_BEGIN: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

/// Whether a commit or rollback failed only because no transaction was
/// active: SQLite's `cannot commit - no transaction is active` or `cannot
/// rollback - ...`, which both backends pass on in SQLite's own words.
fn found_no_transaction(err: &crate::storage_backend::BackendError) -> bool {
    matches!(
        err,
        crate::storage_backend::BackendError::Other(message)
            if message.contains("no transaction is active")
    )
}

/// Parsed key schema for convenient access.
pub struct KeySchema {
    pub partition_key: String,
    pub partition_key_type: ScalarAttributeType,
    pub sort_key: Option<String>,
    pub sort_key_type: Option<ScalarAttributeType>,
}

impl KeySchema {
    /// Whether `name` is the table's partition key or its sort key.
    pub(crate) fn is_key_attribute(&self, name: &str) -> bool {
        name == self.partition_key || self.sort_key.as_deref() == Some(name)
    }
}

/// Require that a table exists, returning its metadata.
pub async fn require_table<S: StorageBackend>(
    storage: &S,
    table_name: &str,
) -> Result<TableMetadata> {
    storage
        .get_table_metadata(table_name)
        .await?
        .ok_or_else(|| {
            DynoxideError::ResourceNotFoundException(format!(
                "Requested resource not found: Table: {table_name} not found"
            ))
        })
}

/// The row for `table_name`, read from `_tables` rather than from any cache,
/// for a write that changes the row or drops the tables it names. Run under
/// the caller's write lock, it is the row as it now is: another process
/// sharing the file can have deleted the table, created it again under other
/// names, or added or dropped an index since this process cached it. A table
/// that has gone is `ResourceNotFoundException`.
pub async fn require_current_table<S: StorageBackend>(
    storage: &S,
    table_name: &str,
) -> Result<TableMetadata> {
    storage
        .fresh_table_metadata(table_name)
        .await?
        .ok_or_else(|| {
            DynoxideError::ResourceNotFoundException(format!(
                "Requested resource not found: Table: {table_name} not found"
            ))
        })
}

/// Whether two reads of a table's row describe the same table, with the same
/// keys, indexes and stored names.
pub fn same_table_and_indexes(a: &TableMetadata, b: &TableMetadata) -> bool {
    a.table_id == b.table_id
        && a.key_schema == b.key_schema
        && a.attribute_definitions == b.attribute_definitions
        && a.gsi_definitions == b.gsi_definitions
        && a.lsi_definitions == b.lsi_definitions
        && a.vector_index_definitions == b.vector_index_definitions
        && a.physical_name == b.physical_name
        && a.index_tables == b.index_tables
}

/// The table's row read again inside an item write's transaction, before
/// anything else, when it is no longer the one `looked_up` describes.
///
/// A write looks its table up before it takes the write lock, and another
/// process sharing the file can commit an UpdateTable in between. An index
/// added then was backfilled before the item was written, so the write has to
/// give it the item's entry itself, and an index dropped then is no longer
/// there to write to. So the write works from the row this returns, checking
/// the item against it as it would had it looked the table up afterwards. A
/// table that has gone, or is now another table of the same name, is
/// `ResourceNotFoundException`, as bulk put's pinned-table check has it.
pub async fn changed_table_in_write<S: StorageBackend>(
    storage: &S,
    looked_up: &TableMetadata,
) -> Result<Option<TableMetadata>> {
    let gone =
        || DynoxideError::ResourceNotFoundException("Requested resource not found".to_string());
    let current = storage
        .fresh_table_metadata(&looked_up.table_name)
        .await?
        .ok_or_else(gone)?;
    if super::table_id_of(&current) != super::table_id_of(looked_up) {
        return Err(gone());
    }
    Ok((!same_table_and_indexes(looked_up, &current)).then_some(current))
}

/// Like `require_table`, but uses the shorter error message format that DynamoDB
/// uses for item-level operations (PutItem, GetItem, DeleteItem, UpdateItem,
/// Query, Scan, BatchGetItem, BatchWriteItem).
///
/// A table ARN for another account, which those operations leave in place
/// until here, is refused with `AccessDeniedException` instead of being looked
/// up (see `table_arn::refuse_another_account`).
///
/// With strict timing on, a table that is still being created is answered as
/// one that isn't there. DynamoDB's API reference says reads and writes can be
/// performed "only on an `ACTIVE` table" (CreateTable) and gives
/// `ResourceNotFoundException` for a table whose "status might not be
/// `ACTIVE`" (the Errors list of each item operation). The type is from that
/// documentation. The message was not captured, and is the one a missing table
/// gets.
pub async fn require_table_for_item_op<S: StorageBackend>(
    storage: &S,
    table_name: &str,
) -> Result<TableMetadata> {
    crate::table_arn::refuse_another_account(table_name)?;
    let not_found =
        || DynoxideError::ResourceNotFoundException("Requested resource not found".to_string());
    // Counted once however many items name the table, whether or not it is
    // found: this request brings anything pending on the table nearer to
    // finished.
    let found = storage.get_table_metadata(table_name).await?;
    let pending = super::pending_changes::request_about(table_name, found.as_ref());
    let meta = found.ok_or_else(not_found)?;
    if pending.creating() {
        return Err(not_found());
    }
    Ok(meta)
}

/// Parse key schema and attribute definitions from table metadata.
pub fn parse_key_schema(meta: &TableMetadata) -> Result<KeySchema> {
    crate::bench_counters::record(&crate::bench_counters::KEY_SCHEMA_PARSES);
    let key_schema: Vec<KeySchemaElement> = serde_json::from_str(&meta.key_schema)
        .map_err(|e| DynoxideError::InternalServerError(format!("Bad key schema JSON: {e}")))?;
    let attr_defs: Vec<AttributeDefinition> = serde_json::from_str(&meta.attribute_definitions)
        .map_err(|e| {
            DynoxideError::InternalServerError(format!("Bad attribute definitions JSON: {e}"))
        })?;

    let pk_elem = key_schema
        .iter()
        .find(|k| k.key_type == KeyType::HASH)
        .ok_or_else(|| DynoxideError::InternalServerError("No HASH key in schema".to_string()))?;

    let pk_type = attr_defs
        .iter()
        .find(|d| d.attribute_name == pk_elem.attribute_name)
        .map(|d| d.attribute_type.clone())
        .unwrap_or(ScalarAttributeType::S);

    let sk_elem = key_schema.iter().find(|k| k.key_type == KeyType::RANGE);

    let (sort_key, sort_key_type) = if let Some(sk) = sk_elem {
        let sk_type = attr_defs
            .iter()
            .find(|d| d.attribute_name == sk.attribute_name)
            .map(|d| d.attribute_type.clone())
            .unwrap_or(ScalarAttributeType::S);
        (Some(sk.attribute_name.clone()), Some(sk_type))
    } else {
        (None, None)
    };

    Ok(KeySchema {
        partition_key: pk_elem.attribute_name.clone(),
        partition_key_type: pk_type,
        sort_key,
        sort_key_type,
    })
}

/// Wording for a wrong-type or non-scalar *table* key. The put-shaped paths
/// (PutItem, TransactWriteItems, ImportItems, PartiQL) report the specific
/// "Type mismatch for key" message; BatchWriteItem collapses both cases to the
/// generic schema error, matching real DynamoDB (#97).
#[derive(Clone, Copy)]
enum TableKeyTypeError {
    TypeMismatch,
    SchemaMismatch,
}

/// Validate that an item has the required key attributes with correct types.
pub fn validate_item_keys(
    item: &HashMap<String, AttributeValue>,
    schema: &KeySchema,
    meta: &TableMetadata,
) -> Result<()> {
    validate_item_keys_inner(item, schema, meta, TableKeyTypeError::TypeMismatch)?;
    validate_vector_write_attributes_after_keys(item, meta)
}

/// Like [`validate_item_keys`], but a wrong-type or non-scalar table key yields
/// the generic "The provided key element does not match the schema" error
/// rather than PutItem's "Type mismatch for key" wording. BatchWriteItem put
/// requests use this: real DynamoDB collapses both cases in a batch (#97). The
/// empty-string table-key message and the index-key messages are unchanged.
pub fn validate_item_keys_for_batch(
    item: &HashMap<String, AttributeValue>,
    schema: &KeySchema,
    meta: &TableMetadata,
) -> Result<()> {
    validate_item_keys_inner(item, schema, meta, TableKeyTypeError::SchemaMismatch)?;
    validate_vector_write_attributes_after_keys(item, meta)
}

/// Like [`validate_item_keys`], but skips the vector index write validation.
/// ImportItems uses this: an import is backfill-shaped, so a vector index
/// value a live write would reject is sparse-skipped by the row derivation
/// (base item imported, no shadow row) rather than failing the import. The
/// classic table-key and GSI/LSI index-key checks are exactly those of
/// [`validate_item_keys`].
pub fn validate_item_keys_for_import(
    item: &HashMap<String, AttributeValue>,
    schema: &KeySchema,
    meta: &TableMetadata,
) -> Result<()> {
    validate_item_keys_inner(item, schema, meta, TableKeyTypeError::TypeMismatch)
}

/// Reject any present-but-invalid vector index attribute (the vector value,
/// or a SearchSchema HASH or INLINE_FILTER value). Runs after the classic
/// index-key checks; where real AWS orders the vector family relative to the
/// classic one is uncaptured, so it follows the family it borrows its shape
/// from.
fn validate_vector_write_attributes_after_keys(
    item: &HashMap<String, AttributeValue>,
    meta: &TableMetadata,
) -> Result<()> {
    super::vector_index::validate_vector_write_attributes(item, meta)
}

fn validate_item_keys_inner(
    item: &HashMap<String, AttributeValue>,
    schema: &KeySchema,
    meta: &TableMetadata,
    type_error: TableKeyTypeError,
) -> Result<()> {
    // Partition key must be present
    let pk_val = item.get(&schema.partition_key).ok_or_else(|| {
        DynoxideError::ValidationException(format!(
            "One or more parameter values were invalid: Missing the key {} in the item",
            schema.partition_key
        ))
    })?;

    validate_key_type(
        pk_val,
        &schema.partition_key,
        &schema.partition_key_type,
        type_error,
    )?;

    // Validate hash key size (max 2048 bytes)
    let pk_size = key_attribute_size(pk_val);
    if pk_size > 2048 {
        return Err(DynoxideError::ValidationException(
            HASH_KEY_TOO_LARGE.to_string(),
        ));
    }

    // Sort key must be present if table has one
    if let Some(ref sk_name) = schema.sort_key {
        let sk_val = item.get(sk_name).ok_or_else(|| {
            DynoxideError::ValidationException(format!(
                "One or more parameter values were invalid: Missing the key {sk_name} in the item"
            ))
        })?;

        if let Some(ref sk_type) = schema.sort_key_type {
            validate_key_type(sk_val, sk_name, sk_type, type_error)?;
        }

        // Validate range key size (max 1024 bytes)
        let sk_size = key_attribute_size(sk_val);
        if sk_size > 1024 {
            return Err(DynoxideError::ValidationException(
                RANGE_KEY_TOO_LARGE.to_string(),
            ));
        }
    }

    // Reject any present-but-invalid GSI/LSI key attribute. Runs after the
    // table-key checks so a bad table key is reported first. The vector
    // family's write validation is layered on by the public wrappers above,
    // so the import path can keep these classic checks while letting its row
    // derivation sparse-skip invalid vector shapes.
    validate_index_key_attributes(item, meta)?;

    Ok(())
}

/// A secondary-index key attribute, its declared scalar type and the side of
/// the index key it sits on.
struct IndexKeyEntry {
    index_name: String,
    attr: String,
    declared: ScalarAttributeType,
    /// A sort key attribute, held to 1,024 bytes where a partition key
    /// attribute is held to 2,048 (see [`refuse_oversized_index_keys`]).
    sort_key: bool,
}

/// How a present index key value is invalid for its declared type.
enum IndexKeyViolation {
    TypeMismatch {
        actual: &'static str,
        expected: ScalarAttributeType,
    },
    EmptyString,
    EmptyBinary,
}

impl IndexKeyViolation {
    /// The exact DynamoDB `ValidationException` message for this violation.
    fn message(&self, attr: &str, index: &str) -> String {
        match self {
            IndexKeyViolation::TypeMismatch { actual, expected } => format!(
                "One or more parameter values were invalid: Type mismatch for Index Key \
                 {attr} Expected: {} Actual: {actual} IndexName: {index}",
                scalar_type_str(expected)
            ),
            IndexKeyViolation::EmptyString => format!(
                "One or more parameter values are not valid. A value specified for a secondary \
                 index key is not supported. The AttributeValue for a key attribute cannot \
                 contain an empty string value. IndexName: {index}, IndexKey: {attr}"
            ),
            IndexKeyViolation::EmptyBinary => format!(
                "One or more parameter values are not valid. A value specified for a secondary \
                 index key is not supported. The AttributeValue for a key attribute cannot \
                 contain an empty binary value. IndexName: {index}, IndexKey: {attr}"
            ),
        }
    }
}

fn scalar_type_str(t: &ScalarAttributeType) -> &'static str {
    match t {
        ScalarAttributeType::S => "S",
        ScalarAttributeType::N => "N",
        ScalarAttributeType::B => "B",
    }
}

/// Every GSI/LSI key attribute with its declared scalar type. Types come from
/// `AttributeDefinitions`, joined by name like `parse_key_schema`; a missing
/// definition is an internal error (an index key is always defined).
fn index_key_entries(meta: &TableMetadata) -> Result<Vec<IndexKeyEntry>> {
    let attr_defs: Vec<AttributeDefinition> = serde_json::from_str(&meta.attribute_definitions)
        .map_err(|e| {
            DynoxideError::InternalServerError(format!("Bad attribute definitions JSON: {e}"))
        })?;
    let declared = |attr: &str| -> Result<ScalarAttributeType> {
        attr_defs
            .iter()
            .find(|d| d.attribute_name == attr)
            .map(|d| d.attribute_type.clone())
            .ok_or_else(|| {
                DynoxideError::InternalServerError(format!(
                    "Index key attribute {attr} missing from AttributeDefinitions"
                ))
            })
    };

    let mut entries = Vec::new();
    // Every attribute of a multi-attribute GSI key is checked, in key-schema
    // order, partition key attributes first.
    for gsi in super::gsi::parse_gsi_defs(meta)? {
        let hash = gsi.hash_attrs.iter().map(|attr| (attr, false));
        let range = gsi.range_attrs.iter().map(|attr| (attr, true));
        for (attr, sort_key) in hash.chain(range) {
            entries.push(IndexKeyEntry {
                declared: declared(attr)?,
                attr: attr.clone(),
                index_name: gsi.index_name.clone(),
                sort_key,
            });
        }
    }
    // An LSI shares the table partition key (validated as a table key), so only its
    // sort key is index-specific.
    for lsi in super::lsi::parse_lsi_defs(meta)? {
        if let Some(sk) = lsi.sk_attr {
            entries.push(IndexKeyEntry {
                declared: declared(&sk)?,
                attr: sk,
                index_name: lsi.index_name,
                sort_key: true,
            });
        }
    }
    Ok(entries)
}

/// Classify a present index key value against its declared type, or `None`
/// if valid. Its size is held to a limit too, by a separate check that runs
/// last: see [`refuse_oversized_index_keys`].
fn check_index_key_value(
    val: &AttributeValue,
    declared: &ScalarAttributeType,
) -> Option<IndexKeyViolation> {
    match (val, declared) {
        (AttributeValue::S(s), ScalarAttributeType::S) => {
            s.is_empty().then_some(IndexKeyViolation::EmptyString)
        }
        (AttributeValue::N(_), ScalarAttributeType::N) => None,
        (AttributeValue::B(b), ScalarAttributeType::B) => {
            b.is_empty().then_some(IndexKeyViolation::EmptyBinary)
        }
        _ => Some(IndexKeyViolation::TypeMismatch {
            actual: val.type_name(),
            expected: declared.clone(),
        }),
    }
}

/// AWS's message for an empty-string secondary-index key set by an update expression.
/// Unlike the put form, it carries no `IndexName`/`IndexKey` suffix.
const UPDATE_EMPTY_STRING_INDEX_KEY_MSG: &str = "One or more parameter values are not valid. \
     The update expression attempted to update a secondary index key to a value that is not \
     supported. The AttributeValue for a key attribute cannot contain an empty string value.";

/// AWS's message for an empty-binary secondary-index key set by an update expression.
/// The empty-binary analogue of `UPDATE_EMPTY_STRING_INDEX_KEY_MSG` (real AWS, captured).
const UPDATE_EMPTY_BINARY_INDEX_KEY_MSG: &str = "One or more parameter values are not valid. \
     The update expression attempted to update a secondary index key to a value that is not \
     supported. The AttributeValue for a key attribute cannot contain an empty binary value.";

/// DynamoDB's refusal of an update that would store an item whose index key,
/// untouched by the update, is not of the type the index declares. Such an
/// item was written before the index existed and left out of it, and it can't
/// be updated until the update itself gives the key a value of the right type
/// or removes it (eu-west-2, 29 November 2026).
///
/// What was captured is an UpdateItem `SET` of another attribute on an item
/// holding a number under a string key. The same answer is given, without a
/// capture, for a key of any other wrong type (binary, a set, NULL and the
/// rest), for the legacy `AttributeUpdates` form, for an index with two key
/// attributes of which the update fixes one and leaves the other mistyped, and
/// for a transacted Update and a PartiQL `UPDATE`.
const UPDATE_KEEPS_MISTYPED_INDEX_KEY_MSG: &str =
    "The update expression attempted to update the secondary index key to unsupported type";

/// Reject the first invalid index key present in `item`, naming the
/// alphabetically-first offending index as DynamoDB does. With `before` set, an
/// attribute the update leaves as it was is refused only for being of the
/// wrong type, and in the update's own words. `written` names the attributes
/// the update itself wrote: one of those is judged as a write even when the
/// value it was given is the value it had, so `SET gk = :n` with a number
/// under a string key gets the type mismatch a put of it would.
///
/// An index that is still being created does not hold a write to its key's
/// type: the write is accepted and the item is left out of the index (see
/// [`gsi::IndexDef::key_types`](super::gsi::IndexDef)). That rule is for the
/// wrong type only. An empty string or empty binary under the new index's key
/// is refused during the build as it is after it, which DynamoDB was not
/// asked about.
fn run_index_key_validation(
    item: &HashMap<String, AttributeValue>,
    meta: &TableMetadata,
    before: Option<&HashMap<String, AttributeValue>>,
    written: &HashSet<String>,
) -> Result<()> {
    let entries = index_key_entries(meta)?;
    let pending = super::pending_changes::on_table(meta);
    let mut violations: Vec<(String, String, IndexKeyViolation)> = Vec::new();
    let mut keeps_a_mistyped_key = false;
    for entry in &entries {
        let Some(val) = item.get(&entry.attr) else {
            continue; // absent -> sparse, not an error
        };
        let violation = check_index_key_value(val, &entry.declared);
        let mistyped = matches!(violation, Some(IndexKeyViolation::TypeMismatch { .. }));
        if mistyped && pending.index(&entry.index_name) {
            continue;
        }
        if let Some(before) = before
            && before
                .get(&entry.attr)
                .is_some_and(|old| super::index_capacity::value_unchanged(old, val))
        {
            // Unchanged by this update. Sets compare as sets: a row stored
            // before sets were sorted holds the same set in another order.
            // A mistyped key the update wrote back as it was is still a write
            // of that value, and is reported as one below. An empty value
            // written back as it was is left alone, as it was before this
            // rule.
            if !(mistyped && written.contains(&entry.attr)) {
                keeps_a_mistyped_key |= mistyped;
                continue;
            }
        }
        if let Some(violation) = violation {
            violations.push((entry.index_name.clone(), entry.attr.clone(), violation));
        }
    }
    let Some((index, attr, violation)) = violations.into_iter().min_by(|a, b| a.0.cmp(&b.0)) else {
        // What the update itself sets is reported first, above. With nothing
        // wrong there, a key it leaves at the wrong type still refuses it.
        if keeps_a_mistyped_key {
            return Err(DynoxideError::ValidationException(
                UPDATE_KEEPS_MISTYPED_INDEX_KEY_MSG.to_string(),
            ));
        }
        return Ok(());
    };
    match violation {
        // Both empty-value index keys carry the routable class so they hoist to a
        // top-level ValidationException inside a transaction (real AWS, captured),
        // and use the distinct update-path message when set by an update expression.
        IndexKeyViolation::EmptyString => {
            let msg = if before.is_some() {
                UPDATE_EMPTY_STRING_INDEX_KEY_MSG.to_string()
            } else {
                IndexKeyViolation::EmptyString.message(&attr, &index)
            };
            Err(DynoxideError::KeyEmptyValueValidation(msg))
        }
        IndexKeyViolation::EmptyBinary => {
            let msg = if before.is_some() {
                UPDATE_EMPTY_BINARY_INDEX_KEY_MSG.to_string()
            } else {
                IndexKeyViolation::EmptyBinary.message(&attr, &index)
            };
            Err(DynoxideError::KeyEmptyValueValidation(msg))
        }
        // A wrong-type index key is a plain ValidationException (a
        // ValidationError cancellation reason inside a transaction), in the
        // same words whether a put or an update set it.
        other => Err(DynoxideError::ValidationException(
            other.message(&attr, &index),
        )),
    }
}

/// Reject any present-but-invalid GSI/LSI key attribute. Absent attributes are
/// fine (sparse index). Used by the put-shaped write paths via `validate_item_keys`.
pub fn validate_index_key_attributes(
    item: &HashMap<String, AttributeValue>,
    meta: &TableMetadata,
) -> Result<()> {
    run_index_key_validation(item, meta, None, &HashSet::new())
}

/// Like [`validate_index_key_attributes`], but checks the index keys this update
/// changed against `before`, so an unrelated update never re-rejects an untouched
/// empty value. An untouched key of the wrong type does refuse it, and one the
/// update wrote, named in `written`, is refused as a write of that type. Used by
/// the update-shaped paths.
pub fn validate_updated_index_keys(
    before: &HashMap<String, AttributeValue>,
    after: &HashMap<String, AttributeValue>,
    written: &HashSet<String>,
    meta: &TableMetadata,
) -> Result<()> {
    run_index_key_validation(after, meta, Some(before), written)?;
    // The vector family gets the same changed-values-only treatment, so an
    // unrelated update never re-rejects a pre-existing invalid vector value
    // (for example an item the index backfill sparse-skipped).
    super::vector_index::validate_updated_vector_attributes(before, after, meta)
}

/// DynamoDB's one refusal of a key that does not fit its table's schema.
pub(crate) const KEY_SCHEMA_MISMATCH: &str = "The provided key element does not match the schema";

/// Refuse a write that sets a secondary index key attribute to a value longer
/// than a key of its kind can be: 2,048 bytes for a partition key attribute,
/// 1,024 for a sort key attribute.
///
/// Captured on DynamoDB in eu-west-2, 2026-11-29, for a 2,049-byte partition
/// key of a global secondary index, on BatchWriteItem and on UpdateItem, with
/// nothing else wrong in the request. Everything else here is taken from that
/// and was not captured:
///
/// - The sort key limit of 1,024 is the table sort key's, applied to an index.
/// - A table's own key attribute is left to the table's limits, whatever part
///   it plays in an index. A table partition key reused as an index sort key
///   may be 2,048 bytes long, as it always could.
/// - Each attribute of a multi-attribute index key is held to the limit on
///   its own.
/// - The item is refused even when it would not be in the index, because the
///   index's other key attribute is absent.
/// - Where this fault sits among the others a request can have. It is checked
///   last, just before the write, so a request with another fault as well
///   gets the answer it always got. Every caller places it there.
///
/// `written` says which attributes an update names as the target of a clause.
/// An update is refused for an oversized value it names, even one equal to
/// what is stored, and is not refused for one it leaves alone: a value an
/// earlier release stored, or one that was there before the index was
/// created. `None` is a write of the whole item.
///
/// Costs a pass over the item's top-level values comparing lengths on a table
/// with a secondary index, and nothing on one without. The index definitions
/// are only read for an item holding a scalar longer than 1,024 bytes.
pub(crate) fn refuse_oversized_index_keys(
    item: &HashMap<String, AttributeValue>,
    meta: &TableMetadata,
    key_schema: &KeySchema,
    written: Option<&dyn Fn(&str) -> bool>,
) -> Result<()> {
    if meta.gsi_definitions.is_none() && meta.lsi_definitions.is_none() {
        return Ok(());
    }
    if !item
        .values()
        .any(|value| key_attribute_size(value) > MAX_SORT_KEY_BYTES)
    {
        return Ok(());
    }
    // The alphabetically first index is the one named, as for a type mismatch.
    let mut refusal: Option<(String, String)> = None;
    for entry in index_key_entries(meta)? {
        if key_schema.is_key_attribute(&entry.attr) {
            continue;
        }
        let Some(value) = item.get(&entry.attr) else {
            continue;
        };
        let max = if entry.sort_key {
            MAX_SORT_KEY_BYTES
        } else {
            MAX_PARTITION_KEY_BYTES
        };
        let actual = key_attribute_size(value);
        if actual <= max || written.is_some_and(|written| !written(&entry.attr)) {
            continue;
        }
        if refusal
            .as_ref()
            .is_none_or(|(index, _)| entry.index_name < *index)
        {
            let message = format!(
                "One or more parameter values were invalid: Size limit exceeded for Index Key \
                 {} Actual Size: {actual} bytes Max Size: {max} bytes IndexName: {}",
                entry.attr, entry.index_name
            );
            refusal = Some((entry.index_name, message));
        }
    }
    match refusal {
        Some((_, message)) => Err(DynoxideError::ValidationException(message)),
        None => Ok(()),
    }
}

/// Whether an UpdateExpression names the top-level attribute `attribute` as
/// the target of a SET or ADD clause, the two that can leave a value there.
pub(crate) fn update_writes_attribute(
    expr: &crate::expressions::update::UpdateExpr,
    expression_attribute_names: &Option<HashMap<String, String>>,
    attribute: &str,
) -> bool {
    expr.set_actions
        .iter()
        .map(|action| &action.path)
        .chain(expr.add_actions.iter().map(|action| &action.path))
        .any(|path| match path.as_slice() {
            [crate::expressions::PathElement::Attribute(name)] => {
                crate::expressions::resolve_name(name, expression_attribute_names)
                    .is_ok_and(|resolved| resolved == attribute)
            }
            _ => false,
        })
}

/// The top-level attributes an update expression's actions name, with each
/// `#name` resolved. A placeholder that does not resolve is left out: the
/// expression has been refused for it before this is asked.
pub fn attributes_named_by_update(
    parsed: &crate::expressions::update::UpdateExpr,
    names: &Option<HashMap<String, String>>,
) -> HashSet<String> {
    let set = parsed.set_actions.iter().map(|action| &action.path);
    let add = parsed.add_actions.iter().map(|action| &action.path);
    let delete = parsed.delete_actions.iter().map(|action| &action.path);
    set.chain(add)
        .chain(delete)
        .chain(&parsed.remove_actions)
        .filter_map(|path| match path.first() {
            Some(crate::expressions::PathElement::Attribute(name)) => {
                crate::expressions::resolve_name(name, names).ok()
            }
            _ => None,
        })
        .collect()
}

/// Validate that a Key map has exactly the key attributes (for GetItem/DeleteItem/UpdateItem).
///
/// DynamoDB returns a single generic error for all key schema mismatches:
/// wrong attribute count, missing key, wrong type, extra attributes, etc.
pub fn validate_key_only(key: &HashMap<String, AttributeValue>, schema: &KeySchema) -> Result<()> {
    let expected_count = if schema.sort_key.is_some() { 2 } else { 1 };

    // Wrong number of key attributes
    if key.len() != expected_count {
        return Err(DynoxideError::ValidationException(
            KEY_SCHEMA_MISMATCH.to_string(),
        ));
    }

    // Partition key must be present and have correct type
    let pk_val = key
        .get(&schema.partition_key)
        .ok_or_else(|| DynoxideError::ValidationException(KEY_SCHEMA_MISMATCH.to_string()))?;
    validate_key_type_for_key_op(pk_val, &schema.partition_key, &schema.partition_key_type)?;

    // Validate hash key size (max 2048 bytes)
    let pk_size = key_attribute_size(pk_val);
    if pk_size > 2048 {
        return Err(DynoxideError::ValidationException(
            HASH_KEY_TOO_LARGE.to_string(),
        ));
    }

    // Sort key must be present and have correct type (if table has one)
    if let Some(ref sk_name) = schema.sort_key {
        let sk_val = key
            .get(sk_name)
            .ok_or_else(|| DynoxideError::ValidationException(KEY_SCHEMA_MISMATCH.to_string()))?;
        if let Some(ref sk_type) = schema.sort_key_type {
            validate_key_type_for_key_op(sk_val, sk_name, sk_type)?;
        }

        // Validate range key size (max 1024 bytes)
        let sk_size = key_attribute_size(sk_val);
        if sk_size > 1024 {
            return Err(DynoxideError::ValidationException(
                RANGE_KEY_TOO_LARGE.to_string(),
            ));
        }
    }

    Ok(())
}

/// Validate a key value matches its expected type. `type_error` selects the
/// wording for a wrong-type or non-scalar value (see [`TableKeyTypeError`]);
/// the empty-string and empty-binary messages are the same either way.
fn validate_key_type(
    val: &AttributeValue,
    attr_name: &str,
    expected: &ScalarAttributeType,
    type_error: TableKeyTypeError,
) -> Result<()> {
    let matches = match (val, expected) {
        (AttributeValue::S(s), ScalarAttributeType::S) => {
            if s.is_empty() {
                return Err(DynoxideError::KeyEmptyValueValidation(format!(
                    "One or more parameter values are not valid. The AttributeValue for a key \
                     attribute cannot contain an empty string value. Key: {attr_name}"
                )));
            }
            true
        }
        (AttributeValue::N(_), ScalarAttributeType::N) => true,
        (AttributeValue::B(b), ScalarAttributeType::B) => {
            if b.is_empty() {
                // Empty-binary is the routable empty-value class too, so it hoists to a
                // top-level ValidationException inside a transaction (real AWS, captured).
                return Err(DynoxideError::KeyEmptyValueValidation(format!(
                    "One or more parameter values are not valid. The AttributeValue for a key \
                     attribute cannot contain an empty binary value. Key: {attr_name}"
                )));
            }
            true
        }
        _ => false,
    };

    if !matches {
        return Err(match type_error {
            TableKeyTypeError::TypeMismatch => {
                let actual_type = match val {
                    AttributeValue::S(_) => "S",
                    AttributeValue::N(_) => "N",
                    AttributeValue::B(_) => "B",
                    AttributeValue::SS(_) => "SS",
                    AttributeValue::NS(_) => "NS",
                    AttributeValue::BS(_) => "BS",
                    AttributeValue::BOOL(_) => "BOOL",
                    AttributeValue::NULL(_) => "NULL",
                    AttributeValue::L(_) => "L",
                    AttributeValue::M(_) => "M",
                };
                DynoxideError::ValidationException(format!(
                    "One or more parameter values were invalid: Type mismatch for key \
                     {attr_name} expected: {expected:?} actual: {actual_type}"
                ))
            }
            TableKeyTypeError::SchemaMismatch => {
                DynoxideError::ValidationException(KEY_SCHEMA_MISMATCH.to_string())
            }
        });
    }

    Ok(())
}

/// Validate a key value matches its expected type for key-based operations
/// (GetItem, DeleteItem, UpdateItem).
///
/// Unlike `validate_key_type` (used by PutItem), this returns the generic
/// "does not match the schema" error for type mismatches. An empty-string or
/// empty-binary key value emits `KeyEmptyValueValidation` with the same
/// "are not valid." wording as `validate_key_type`, so both hoist to a
/// top-level `ValidationException` inside a transaction.
fn validate_key_type_for_key_op(
    val: &AttributeValue,
    attr_name: &str,
    expected: &ScalarAttributeType,
) -> Result<()> {
    let matches = match (val, expected) {
        (AttributeValue::S(s), ScalarAttributeType::S) => {
            if s.is_empty() {
                // Carry the routable KeyEmptyValueValidation class so the transact-write
                // loop hoists this to a top-level ValidationException (matching real AWS),
                // while single-action and batch callers surface the same top-level error
                // through the shared error mapping. Mirrors validate_key_type's item-key arm.
                return Err(DynoxideError::KeyEmptyValueValidation(format!(
                    "One or more parameter values are not valid. The AttributeValue for a key \
                     attribute cannot contain an empty string value. Key: {attr_name}"
                )));
            }
            true
        }
        (AttributeValue::N(_), ScalarAttributeType::N) => true,
        (AttributeValue::B(b), ScalarAttributeType::B) => {
            if b.is_empty() {
                // Empty-binary mirrors empty-string (real AWS, captured): the same
                // "are not valid." wording and the routable empty-value class, so it
                // hoists to a top-level ValidationException inside a transaction.
                return Err(DynoxideError::KeyEmptyValueValidation(format!(
                    "One or more parameter values are not valid. The AttributeValue for a key \
                     attribute cannot contain an empty binary value. Key: {attr_name}"
                )));
            }
            true
        }
        _ => false,
    };

    if !matches {
        return Err(DynoxideError::ValidationException(
            KEY_SCHEMA_MISMATCH.to_string(),
        ));
    }

    Ok(())
}

/// The most bytes a partition key value can hold, on a table or an index.
pub(crate) const MAX_PARTITION_KEY_BYTES: usize = 2048;

/// The most bytes a sort key value can hold, on a table or an index.
pub(crate) const MAX_SORT_KEY_BYTES: usize = 1024;

/// DynamoDB's refusal of a partition key value over 2,048 bytes, spelled as
/// it spells it (no space before the figure).
pub(crate) const HASH_KEY_TOO_LARGE: &str = "One or more parameter values were invalid: \
     Size of hashkey has exceeded the maximum size limit of2048 bytes";

/// DynamoDB's refusal of a sort key value over 1,024 bytes.
pub(crate) const RANGE_KEY_TOO_LARGE: &str = "One or more parameter values were invalid: \
     Aggregated size of all range keys has exceeded the size limit of 1024 bytes";

/// The start of DynamoDB's refusal of an update that sets or removes a key
/// attribute, which goes on to name the attribute: see
/// [`key_attribute_update_refusal`].
pub(crate) const KEY_ATTRIBUTE_UPDATE: &str =
    "One or more parameter values were invalid: Cannot update attribute ";

/// DynamoDB's refusal of an update that sets or removes the key attribute
/// `attribute`, on UpdateItem and a PartiQL UPDATE alike.
pub(crate) fn key_attribute_update_refusal(attribute: &str) -> DynoxideError {
    DynoxideError::ValidationException(format!(
        "{KEY_ATTRIBUTE_UPDATE}{attribute}. This attribute is part of the key"
    ))
}

/// Refuse an UpdateExpression with a target path that starts at a key
/// attribute: a SET, REMOVE, ADD or DELETE of the key itself or of a path into
/// it. The clauses are read in that order and the first key target is the one
/// named.
///
/// UpdateItem and the Update of a TransactWriteItems both call this once the
/// condition has been judged and before anything is applied. A transaction
/// reports it as a `ValidationError` cancellation reason in the same words
/// (captured on DynamoDB in eu-west-2, 2026-11-29, for `SET pk = :v`).
pub(crate) fn refuse_key_attribute_targets(
    expr: &crate::expressions::update::UpdateExpr,
    key_schema: &KeySchema,
    expression_attribute_names: &Option<HashMap<String, String>>,
) -> Result<()> {
    let targets = expr
        .set_actions
        .iter()
        .map(|action| &action.path)
        .chain(&expr.remove_actions)
        .chain(expr.add_actions.iter().map(|action| &action.path))
        .chain(expr.delete_actions.iter().map(|action| &action.path));
    for path in targets {
        let Some(crate::expressions::PathElement::Attribute(name)) = path.first() else {
            continue;
        };
        let resolved = crate::expressions::resolve_name(name, expression_attribute_names)
            .map_err(DynoxideError::ValidationException)?;
        if key_schema.is_key_attribute(&resolved) {
            return Err(key_attribute_update_refusal(&resolved));
        }
    }
    Ok(())
}

/// Whether `item` goes over the 400KB limit because of its entries in the
/// table's local secondary indexes: it has an entry, and the item and its
/// entries together are over the limit. An item with no entry is never over
/// it here, whatever its size, which is the caller's to check. `size` is
/// [`crate::types::item_size`] of the item, which every caller has to hand.
///
/// DynamoDB documents the limit as the item plus its local secondary index
/// entries, for the table and not for an operation. It was captured in
/// eu-west-2, 2026-11-29, on a table with one ALL-projected index: a
/// 390,000-byte item refused by PutItem, by BatchWriteItem and by an
/// UpdateItem growing an item to that size, with nothing else wrong in the
/// request. Applied here on every route that writes an item, each in the
/// words that route uses for an item over 400KB; the routes other than those
/// three are an extension of the capture. Where exactly DynamoDB draws the
/// line, and how it counts a KEYS_ONLY or INCLUDE entry or several indexes,
/// was not captured: an entry is counted at the size of what the index
/// stores.
///
/// Nor was where this fault sits among the others a request can have. Every
/// caller checks it last, just before the write, so a request with another
/// fault as well gets the answer it always got.
///
/// Costs a comparison on a table with no local secondary index, and on one
/// with them while the item is too small for five entries to matter. Only a
/// larger item pays for the index definitions to be read and its entries
/// sized, and no entry is built to size it.
pub(crate) fn over_limit_with_local_index_entries(
    item: &HashMap<String, AttributeValue>,
    size: usize,
    meta: &TableMetadata,
    key_schema: &KeySchema,
) -> Result<bool> {
    use crate::types::MAX_ITEM_SIZE;
    // An entry is never larger than its item, so an item this small fits
    // however many of the five indexes hold it.
    if meta.lsi_definitions.is_none()
        || size * (super::lsi::MAX_LOCAL_SECONDARY_INDEXES + 1) <= MAX_ITEM_SIZE
    {
        return Ok(false);
    }
    let lsi_defs = super::lsi::parse_lsi_defs(meta)?;
    let entries = super::lsi::lsi_entries_size(
        item,
        size,
        &lsi_defs,
        &key_schema.partition_key,
        key_schema.sort_key.as_deref(),
    );
    Ok(entries > 0 && size + entries > MAX_ITEM_SIZE)
}

/// The refusal for a key value larger than a key can be, if it is: over
/// 2,048 bytes for a partition key, over 1,024 for a sort key.
pub(crate) fn key_size_refusal(value: &AttributeValue, sort_key: bool) -> Option<DynoxideError> {
    let (limit, message) = if sort_key {
        (MAX_SORT_KEY_BYTES, RANGE_KEY_TOO_LARGE)
    } else {
        (MAX_PARTITION_KEY_BYTES, HASH_KEY_TOO_LARGE)
    };
    (key_attribute_size(value) > limit)
        .then(|| DynoxideError::ValidationException(message.to_string()))
}

/// Return the byte size of a key attribute value for size limit checks.
pub(crate) fn key_attribute_size(val: &AttributeValue) -> usize {
    match val {
        AttributeValue::S(s) => s.len(),
        AttributeValue::N(n) => n.len(),
        AttributeValue::B(b) => b.len(),
        _ => 0,
    }
}

// ---------------------------------------------------------------------------
// Expression parameter validation
// ---------------------------------------------------------------------------

/// Parameters describing which expression and non-expression parameters are present.
pub struct ExpressionParamContext<'a> {
    /// Names of non-expression parameters that are present (e.g. "Expected", "AttributeUpdates", "AttributesToGet")
    pub non_expression_params: Vec<&'a str>,
    /// Names of expression parameters that are present (e.g. "ConditionExpression", "UpdateExpression", "ProjectionExpression")
    pub expression_params: Vec<&'a str>,
    /// The expression parameters that can use ExpressionAttributeValues, where
    /// only some of the operation's can: without one of them, values are
    /// refused even beside another expression (a Query's or Scan's
    /// ProjectionExpression, captured eu-west-2 and us-east-1, 2026-11-11).
    /// Empty where any expression will do.
    pub value_expression_params: &'a [&'a str],
    pub expression_attribute_names: &'a Option<HashMap<String, String>>,
    pub expression_attribute_values: &'a Option<HashMap<String, AttributeValue>>,
    /// Raw JSON for ExpressionAttributeValues: when present, used for key
    /// validation and parsed with key-specific error messages.
    pub expression_attribute_values_raw: &'a Option<serde_json::Value>,
    /// The validation layer the operation runs on, which decides how a bad
    /// number or a duplicated set member in a value is worded.
    pub layer: crate::validation::ValueLayer,
    /// Whether one of the request's expressions is longer than an expression
    /// may be, which leaves the newer placeholder key checks unmade (see
    /// [`check_placeholder_key`]). Set it with [`any_oversized`].
    pub oversized_expression: bool,
}

/// Whether any of `expressions` is longer than an expression may be.
pub(crate) fn any_oversized<'e>(expressions: impl IntoIterator<Item = Option<&'e str>>) -> bool {
    expressions
        .into_iter()
        .flatten()
        .any(|expr| crate::expressions::check_expression_size(expr).is_err())
}

/// The most bytes a placeholder may have, its `#` or `:` included.
const MAX_PLACEHOLDER_BYTES: usize = 255;

/// Refuse a placeholder that is not its prefix (`#` for a name, `:` for a
/// value) followed by one or more letters, digits or underscores, or that is
/// longer than 255 bytes, before the expression is read: DynamoDB reports the
/// map's key, not the expression.
///
/// - A character outside ASCII (`:vé`, `#n€`, an emoji or a no-break space)
///   was captured on UpdateItem in eu-west-2 and us-east-1, 2026-10-09, inside
///   the request-validation envelope.
/// - A key that is only its prefix, one holding `-`, and one of 256 bytes were
///   captured on DynamoDB in eu-west-2, 2026-11-29: name keys on GetItem and
///   value keys on Scan, each in a request whose expression didn't use the
///   key and had a fault of its own that the key came ahead of. The length
///   comes first: a 258-byte key holding `-` is too long. Dynoxide read these
///   keys as it found them, so `#` alone surfaced as a syntax error in the
///   expression and a 256-byte key was accepted.
/// - A key without its prefix was captured the same day on PutItem, UpdateItem
///   and DeleteItem inside the envelope, and on GetItem bare. Dynoxide gave it
///   bare on all four. On the older layer it stays bare (PutItem, eu-west-2
///   and us-east-1, 2026-11-11), which the operation sees to when it resolves
///   the envelope for its layer.
///
/// The rest is inferred from those and was not captured: the syntax and
/// length messages on the other operations, and inside the envelope on the
/// three writes; a key the expression does use; the other characters a key
/// may not hold (`#a.b`, `#a b`, `##a`, `#a#`); and bytes as the unit of the
/// length, which matters only to a key outside ASCII. Such a key of more than
/// 255 bytes is now too long where it was a syntax error.
///
/// Nor was the key DynamoDB names when a request has more than one bad key,
/// or what it reports when a bad key sits beside another fault in either
/// map. [`validate_expression_params`] takes keys in byte order, and applies
/// what is new here only once both maps have passed the checks it already
/// made, so those requests are answered as they were. For the same reason a
/// request with an expression over 4,096 bytes is left to be refused for that,
/// as it was, without these checks: a long key the expression uses can make
/// it so. A key the older checks refuse (no prefix, or a character outside
/// ASCII) keeps their syntax error at any length.
///
/// Only GetItem, PutItem, UpdateItem, DeleteItem, Query and Scan check their
/// keys here. BatchGetItem and SearchVectors still make the older check alone
/// (a missing prefix, a character outside ASCII), and TransactWriteItems and
/// TransactGetItems check nothing about a key.
///
/// The family is enveloped like the others here, so operations that don't wrap
/// it propagate the plain message.
fn check_placeholder_key(
    map: &str,
    prefix: char,
    key: &str,
) -> std::result::Result<(), ClassifiedValidationError> {
    if key.len() > MAX_PLACEHOLDER_BYTES {
        return Err(ClassifiedValidationError::enveloped(format!(
            "{map} contains invalid key: The expression attribute map contains a key that is \
             too long; size of key: {}",
            key.len()
        )));
    }
    let well_formed = key.strip_prefix(prefix).is_some_and(|name| {
        !name.is_empty()
            && name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    });
    if well_formed {
        return Ok(());
    }
    Err(placeholder_key_syntax_error(map, key))
}

fn placeholder_key_syntax_error(map: &str, key: &str) -> ClassifiedValidationError {
    ClassifiedValidationError::enveloped(format!(
        "{map} contains invalid key: Syntax error; key: \"{key}\""
    ))
}

/// Refuse a key that breaks the rules Dynoxide has long applied to a
/// placeholder: it lacks its prefix, or holds a character outside ASCII.
/// Such a key is a syntax error however long it is, as it was before
/// [`check_placeholder_key`]'s length rule.
fn check_long_refused_key(
    map: &str,
    prefix: char,
    key: &str,
) -> std::result::Result<(), ClassifiedValidationError> {
    if !key.starts_with(prefix) || !key.is_ascii() {
        return Err(placeholder_key_syntax_error(map, key));
    }
    Ok(())
}

/// DynamoDB's refusal of a request that holds both expression and
/// non-expression parameters, naming each.
pub(crate) fn mixed_parameters_refusal(
    non_expression_params: &[&str],
    expression_params: &[&str],
) -> Option<String> {
    if non_expression_params.is_empty() || expression_params.is_empty() {
        return None;
    }
    let non_expr = non_expression_params.join(", ");
    let expr = expression_params.join(", ");
    Some(format!(
        "Can not use both expression and non-expression parameters in the same request: \
         Non-expression parameters: {{{non_expr}}} Expression parameters: {{{expr}}}"
    ))
}

/// Validate expression vs non-expression parameter conflicts and basic
/// ExpressionAttributeNames/Values key format.
///
/// This performs the pre-checks that DynamoDB runs before table existence and
/// key schema validation.
///
/// Returns the parsed `ExpressionAttributeValues` if raw JSON was provided
/// and successfully parsed, so the caller can store it on the request.
///
/// The error is classified: the families DynamoDB wraps in the
/// request-validation envelope on PutItem, UpdateItem and DeleteItem (mixing
/// expression and non-expression parameters, ExpressionAttributeValues or
/// ExpressionAttributeNames without an expression, either map empty, and empty
/// or duplicate sets inside ExpressionAttributeValues) are marked as
/// enveloped. Callers other than those three operations propagate with `?`,
/// which converts back to the plain error unchanged.
pub fn validate_expression_params(
    ctx: &ExpressionParamContext<'_>,
) -> std::result::Result<Option<HashMap<String, AttributeValue>>, ClassifiedValidationError> {
    validate_expression_params_wording(ctx, ExpressionValueRules::Shared)
}

/// [`validate_expression_params`] for PutItem and DeleteItem, which let
/// through a value nested 32 levels, one level deeper than an item may store:
/// their ConditionExpression is evaluated against it (eu-west-2 and
/// us-west-2, 30 November 2026). One nested 33 levels is still refused.
pub fn validate_write_expression_params(
    ctx: &ExpressionParamContext<'_>,
) -> std::result::Result<Option<HashMap<String, AttributeValue>>, ClassifiedValidationError> {
    validate_expression_params_wording(ctx, ExpressionValueRules::SingleItemWrite)
}

/// [`validate_expression_params`] for UpdateItem, which differs in two ways.
/// It refuses an empty set among its values in the set's own words on the
/// current layer, with no `ExpressionAttributeValues contains invalid value`
/// wrapper and no key (captured eu-west-2, 2026-11-29). And, like PutItem and
/// DeleteItem, it lets through a value nested 32 levels, whatever uses it
/// (eu-west-2 and us-west-2, 30 November 2026): a condition compares it, an
/// `if_not_exists` that keeps the stored value never writes it, and an update
/// that would store it is refused when the item is built, with the short
/// nesting message.
pub fn validate_update_expression_params(
    ctx: &ExpressionParamContext<'_>,
) -> std::result::Result<Option<HashMap<String, AttributeValue>>, ClassifiedValidationError> {
    validate_expression_params_wording(ctx, ExpressionValueRules::UpdateItem)
}

/// Whose rules a request's `ExpressionAttributeValues` are read by.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ExpressionValueRules {
    /// An empty set is refused as `ExpressionAttributeValues contains invalid
    /// value: ... for key :v`, and a value nested 32 levels is too deep.
    Shared,
    /// PutItem's and DeleteItem's: as `Shared`, except that a value nested 32
    /// levels is accepted.
    SingleItemWrite,
    /// UpdateItem's: an empty set gets its own refusal and nothing else on
    /// the current layer, and a value nested 32 levels is accepted.
    UpdateItem,
}

impl ExpressionValueRules {
    /// Whether a value nested exactly 32 levels is let through, to be
    /// compared by a condition or refused if an update would store it.
    fn accepts_32_levels(self) -> bool {
        self != Self::Shared
    }
}

fn validate_expression_params_wording(
    ctx: &ExpressionParamContext<'_>,
    rules: ExpressionValueRules,
) -> std::result::Result<Option<HashMap<String, AttributeValue>>, ClassifiedValidationError> {
    let has_expressions = !ctx.expression_params.is_empty();
    let has_names = ctx.expression_attribute_names.is_some();
    // EAV is present if either parsed or raw is Some
    let has_values =
        ctx.expression_attribute_values.is_some() || ctx.expression_attribute_values_raw.is_some();

    // Check expression/non-expression conflict
    if let Some(message) =
        mixed_parameters_refusal(&ctx.non_expression_params, &ctx.expression_params)
    {
        return Err(ClassifiedValidationError::enveloped(message));
    }

    // ExpressionAttributeNames without any expression
    if has_names && !has_expressions {
        return Err(ClassifiedValidationError::enveloped(
            "ExpressionAttributeNames can only be specified when using expressions",
        ));
    }

    // ExpressionAttributeValues without an expression that can use them. The
    // message is the same on every operation, with nothing after it (Query and
    // Scan captured eu-west-2 and us-east-1, 2026-11-11).
    let can_use_values = if ctx.value_expression_params.is_empty() {
        has_expressions
    } else {
        ctx.expression_params
            .iter()
            .any(|p| ctx.value_expression_params.contains(p))
    };
    if has_values && !can_use_values {
        return Err(ClassifiedValidationError::enveloped(
            "ExpressionAttributeValues can only be specified when using expressions",
        ));
    }

    // Every key is taken in byte order, so a request with more than one fault
    // gets the same answer each time. Which key DynamoDB names was not
    // captured.
    fn in_byte_order<'k>(keys: impl Iterator<Item = &'k String>) -> Vec<&'k String> {
        let mut keys: Vec<&String> = keys.collect();
        keys.sort_unstable();
        keys
    }
    let mut name_keys = Vec::new();
    let mut value_keys = Vec::new();

    // Empty ExpressionAttributeNames
    if let Some(names) = ctx.expression_attribute_names {
        if names.is_empty() {
            return Err(ClassifiedValidationError::enveloped(
                "ExpressionAttributeNames must not be empty",
            ));
        }
        name_keys = in_byte_order(names.keys());
        for key in &name_keys {
            check_long_refused_key("ExpressionAttributeNames", '#', key)?;
        }
        // An empty name, or one given as null, is refused here on the older
        // layer, which doesn't check it ahead of everything else (see
        // `empty_names::names_checked_early`).
        if let Some(placeholder) = crate::empty_names::empty_placeholder(Some(names)) {
            return Err(ClassifiedValidationError::enveloped(
                crate::empty_names::placeholder_message(placeholder),
            ));
        }
    }

    // ExpressionAttributeValues: prefer raw JSON if available (for key-specific errors)
    let mut parsed_values = None;
    if let Some(raw_val) = ctx.expression_attribute_values_raw {
        if let Some(obj) = raw_val.as_object() {
            if obj.is_empty() {
                return Err(ClassifiedValidationError::enveloped(
                    "ExpressionAttributeValues must not be empty",
                ));
            }
            value_keys = in_byte_order(obj.keys());
            for key in &value_keys {
                check_long_refused_key("ExpressionAttributeValues", ':', key)?;
            }
            // Parse and validate values with key context
            let parsed =
                parse_expression_attribute_values_raw(raw_val, ctx.layer).map_err(|e| match e {
                    DynoxideError::EnvelopedValidation(msg) => {
                        ClassifiedValidationError::enveloped(msg)
                    }
                    other => other.into(),
                })?;
            // Validate parsed values (NULL:false, empty sets, duplicates, numbers)
            for key in &value_keys {
                if let Some(value) = parsed.get(key.as_str()) {
                    validate_expression_attribute_value(key, value, ctx.layer, rules)?;
                }
            }
            parsed_values = Some(parsed);
        }
    } else if let Some(values) = ctx.expression_attribute_values {
        // Pre-parsed EAV (e.g. from MCP/library usage)
        if values.is_empty() {
            return Err(ClassifiedValidationError::enveloped(
                "ExpressionAttributeValues must not be empty",
            ));
        }
        value_keys = in_byte_order(values.keys());
        for key in &value_keys {
            check_long_refused_key("ExpressionAttributeValues", ':', key)?;
        }
        for key in &value_keys {
            validate_expression_attribute_value(key, &values[key.as_str()], ctx.layer, rules)?;
        }
    }

    // The rest of what a key must be (see `check_placeholder_key`), once both
    // maps have passed every older check, unless an expression is too long.
    if ctx.oversized_expression {
        return Ok(parsed_values);
    }
    for key in &name_keys {
        check_placeholder_key("ExpressionAttributeNames", '#', key)?;
    }
    for key in &value_keys {
        check_placeholder_key("ExpressionAttributeValues", ':', key)?;
    }

    Ok(parsed_values)
}

/// Validate a single ExpressionAttributeValues entry.
///
/// On the current layer a duplicated set member or a number it can't store is
/// refused in that layer's words with no `ExpressionAttributeValues contains
/// invalid value` wrapper, marked for the envelope; the older layer keeps the
/// wrapper naming the key (eu-west-2, us-east-1, eu-west-1 and us-west-2,
/// 2026-10-09).
fn validate_expression_attribute_value(
    key: &str,
    value: &AttributeValue,
    layer: crate::validation::ValueLayer,
    rules: ExpressionValueRules,
) -> std::result::Result<(), ClassifiedValidationError> {
    use crate::validation::ValueLayer;
    // An empty set, in the envelope: named by its key, or in the set's own
    // words alone where the operation refuses it that way.
    let empty_set = |refusal: &str| {
        let refusal = format!("One or more parameter values were invalid: {refusal}");
        if rules == ExpressionValueRules::UpdateItem && layer == ValueLayer::Current {
            ClassifiedValidationError::enveloped(refusal)
        } else {
            ClassifiedValidationError::enveloped(crate::serde_errors::named_value_refusal(
                &refusal, key,
            ))
        }
    };
    // Over-deep expression values are rejected up front, before evaluation, with the
    // nesting message real DynamoDB uses (no "contains invalid value" wrapper).
    // PutItem, UpdateItem and DeleteItem wrap it in the envelope (us-east-1 and
    // eu-west-2, 2026-10-09); the reads send it bare.
    // From 63 levels a second check refuses the value naming its key, bare
    // (us-east-1 and eu-west-2, 2026-10-09).
    // PutItem, DeleteItem and UpdateItem let through a value nested exactly
    // 32 levels, one more than an item may store, and refuse one nested 33 in
    // the envelope (eu-west-2 and us-west-2, 30 November 2026). The reads are
    // unchanged.
    if crate::validation::validate_nesting_depth(value).is_err() {
        let depth = crate::validation::nesting_depth(value);
        if depth > crate::validation::SECOND_NESTING_LIMIT {
            return Err(ClassifiedValidationError::bare(format!(
                "ExpressionAttributeValues contains invalid value: {} for key {key}",
                crate::validation::NESTING_LIMIT_MESSAGE
            )));
        }
        let let_through =
            depth == crate::validation::MAX_NESTING_DEPTH && rules.accepts_32_levels();
        if !let_through {
            return Err(ClassifiedValidationError::enveloped(
                crate::validation::NESTING_LIMIT_MESSAGE,
            ));
        }
    }
    // Check for empty/unsupported datatypes
    match value {
        // Unreachable from PutItem and UpdateItem, whose execute paths reject
        // NULL(false) first with the captured message (no per-key wrapper),
        // tagged for the envelope; this arm serves the other operations'
        // pre-parsed in-process EAV paths.
        AttributeValue::NULL(b) if !b => {
            return Err(ClassifiedValidationError::bare(
                crate::serde_errors::named_value_refusal(crate::serde_errors::NULL_NOT_TRUE, key),
            ));
        }
        AttributeValue::SS(set) if set.is_empty() => {
            return Err(empty_set("An string set  may not be empty"));
        }
        AttributeValue::NS(set) if set.is_empty() => {
            return Err(empty_set("An number set  may not be empty"));
        }
        AttributeValue::BS(set) if set.is_empty() => {
            return Err(empty_set("Binary sets should not be empty"));
        }
        AttributeValue::SS(_) | AttributeValue::BS(_) => {
            if let Some(message) = crate::validation::duplicate_set_message(value, layer) {
                return Err(ClassifiedValidationError::enveloped(match layer {
                    ValueLayer::Current => message,
                    ValueLayer::Older => format!(
                        "ExpressionAttributeValues contains invalid value: {message} for key {key}"
                    ),
                }));
            }
        }
        AttributeValue::N(_) | AttributeValue::NS(_) => {
            let numbers: Vec<&String> = match value {
                AttributeValue::N(n) => vec![n],
                AttributeValue::NS(set) => set.iter().collect(),
                _ => Vec::new(),
            };
            for n in numbers {
                layer.check_number(n).map_err(|e| match layer {
                    ValueLayer::Current => layer.classify_number_error(e),
                    ValueLayer::Older => {
                        let inner = match &e {
                            DynoxideError::ValidationException(m) => m.clone(),
                            _ => e.to_string(),
                        };
                        ClassifiedValidationError::bare(format!(
                            "ExpressionAttributeValues contains invalid value: {inner} for key {key}"
                        ))
                    }
                })?;
            }
            if let Some(message) = crate::validation::duplicate_set_message(value, layer) {
                return Err(ClassifiedValidationError::enveloped(match layer {
                    ValueLayer::Current => message,
                    ValueLayer::Older => format!(
                        "ExpressionAttributeValues contains invalid value: {message} for key {key}"
                    ),
                }));
            }
        }
        _ => {}
    }
    Ok(())
}

/// Reject `{NULL: false}` anywhere in an attribute-value map, recursing
/// through lists and maps.
///
/// Matches the request-deserialisation rejection so the in-process API agrees
/// with HTTP; confirmed against real DynamoDB (eu-west-2). PutItem and
/// UpdateItem call this, for the captured positions (item body, Key,
/// ExpressionAttributeValues and AttributeUpdates), and an import calls it
/// for each item before its other checks, answering as PutItem does.
/// TransactWriteItems and BatchWriteItem refuse one in their own walk over
/// the request, [`crate::validation::first_unreadable_in_map`], which takes
/// it and a malformed number in the order the reader meets them. The error
/// carries the wire-invisible envelope tag, unwrapped at the operation
/// boundary.
pub fn validate_no_null_false(values: &HashMap<String, AttributeValue>) -> Result<()> {
    for value in values.values() {
        validate_no_null_false_value(value)?;
    }
    Ok(())
}

/// Single-value form of [`validate_no_null_false`], for callers holding a bare
/// `AttributeValue` rather than a map (the legacy AttributeUpdates entries).
pub(crate) fn validate_no_null_false_value(value: &AttributeValue) -> Result<()> {
    match value {
        AttributeValue::NULL(b) if !b => Err(DynoxideError::EnvelopedValidation(
            crate::serde_errors::NULL_NOT_TRUE.to_string(),
        )),
        AttributeValue::L(list) => {
            for v in list {
                validate_no_null_false_value(v)?;
            }
            Ok(())
        }
        AttributeValue::M(map) => {
            for v in map.values() {
                validate_no_null_false_value(v)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

/// Parse raw EAV JSON into a `HashMap<String, AttributeValue>` with key-specific
/// error messages.
///
/// This function handles the case where individual attribute values may have
/// validation errors (invalid numbers, multiple datatypes, unsupported types)
/// and wraps them with the `ExpressionAttributeValues contains invalid value: ... for key :x`
/// format that DynamoDB uses.
pub fn parse_expression_attribute_values_raw(
    raw: &serde_json::Value,
    layer: crate::validation::ValueLayer,
) -> Result<HashMap<String, AttributeValue>> {
    let obj = raw.as_object().ok_or_else(|| {
        DynoxideError::SerializationException(
            "Start of structure or map found where not expected".to_string(),
        )
    })?;

    let mut result = HashMap::new();
    for (key, value) in obj {
        match crate::types::with_value_layer(layer, || {
            serde_json::from_value::<AttributeValue>(value.clone())
        }) {
            Ok(av) => {
                result.insert(key.clone(), av);
            }
            Err(e) => {
                use crate::serde_errors::{
                    EMPTY_VALUE, MORE_THAN_ONE_TYPE, ValueRefusal, named_value_refusal,
                    value_refusal,
                };
                let msg = e.to_string();
                // A malformed value fails the request as it is read, before
                // any key is named.
                if let Some(error) = crate::serde_errors::marked_serialization_error(&msg) {
                    return Err(error);
                }
                return Err(match value_refusal(&msg) {
                    // A JSON null is named by key on every operation (captured
                    // eu-west-2 and us-east-1, 2026-11-11).
                    ValueRefusal::Null(inner) => {
                        DynoxideError::ValidationException(named_value_refusal(inner, key))
                    }
                    ValueRefusal::Empty => {
                        DynoxideError::ValidationException(named_value_refusal(EMPTY_VALUE, key))
                    }
                    ValueRefusal::MoreThanOneType => DynoxideError::ValidationException(
                        named_value_refusal(MORE_THAN_ONE_TYPE, key),
                    ),
                    // Only a value with more than one member is refused for an
                    // empty set as it is read, on the older layer, which names
                    // the key (captured eu-west-2 and us-east-1, 2026-10-10).
                    ValueRefusal::EmptySet(inner) => {
                        DynoxideError::ValidationException(named_value_refusal(inner, key))
                    }
                    // The current layer refuses it with no wrapper, in the
                    // envelope on DeleteItem; the older layer names the key.
                    ValueRefusal::Number(inner) => match layer {
                        crate::validation::ValueLayer::Current => {
                            DynoxideError::EnvelopedValidation(inner.to_string())
                        }
                        crate::validation::ValueLayer::Older => {
                            DynoxideError::ValidationException(named_value_refusal(inner, key))
                        }
                    },
                    // A NULL refused as it was parsed (a string that reads as
                    // false, or false beside another member) is named by key,
                    // as an empty value is (captured eu-west-2 and us-east-1,
                    // 2026-10-10, on UpdateItem, DeleteItem and Query).
                    ValueRefusal::ParsedNull(inner) => {
                        DynoxideError::ValidationException(named_value_refusal(inner, key))
                    }
                    // A rejected {"NULL": false} is refused with the bare
                    // validation message, without the per-key wrapper DynamoDB
                    // uses for empty or malformed values (eu-west-2). It is the
                    // request-validation family DeleteItem wraps in the
                    // envelope (eu-west-2 and us-east-1, 2026-10-09), so it is
                    // tagged; a read that reports it bare strips the tag.
                    ValueRefusal::RequestNull(inner) => {
                        DynoxideError::EnvelopedValidation(inner.to_string())
                    }
                    ValueRefusal::Other => DynoxideError::SerializationException(msg),
                });
            }
        }
    }
    Ok(result)
}

/// Read the legacy `Expected` map of PutItem, UpdateItem or DeleteItem.
///
/// A value in it that DynamoDB refuses (`{"NULL": false}`, a number it can't
/// read or store) is refused here, tagged for the request-validation envelope,
/// as DynamoDB refuses it (eu-west-2 and us-east-1, 2026-10-09). A map that
/// doesn't read as conditions is refused too, classified as a request body
/// would be, and never dropped: dropping it ran the write with no condition
/// at all. An empty attribute value gets DynamoDB's bare "Supplied
/// AttributeValue is empty" (eu-west-2 and us-east-1, 2026-10-10).
pub(crate) fn read_expected(
    expected: &serde_json::Value,
) -> Result<Option<HashMap<String, ExpectedCondition>>> {
    // A null given for a whole condition is refused in words of its own
    // (captured eu-west-2 and us-east-1, 2026-11-11).
    if let Some(name) = expected.as_object().and_then(|conditions| {
        conditions
            .iter()
            .find_map(|(name, condition)| condition.is_null().then_some(name))
    }) {
        return Err(DynoxideError::ValidationException(format!(
            "One or more parameter values were invalid: \
             ExpectedAttributeValue must not be null for Attribute: {name}"
        )));
    }
    match serde_json::from_value::<HashMap<String, ExpectedCondition>>(expected.clone()) {
        Ok(map) => {
            // Each value is checked as an item's would be: empty and duplicated
            // sets and numbers, in the envelope (eu-west-2, us-east-1,
            // eu-west-1 and us-west-2, 2026-10-09).
            let mut names: Vec<&String> = map.keys().collect();
            names.sort();
            for name in names {
                let condition = &map[name];
                let values = condition
                    .value
                    .iter()
                    .chain(condition.attribute_value_list.iter().flatten());
                for value in values {
                    crate::validation::validate_value_classified(
                        value,
                        crate::validation::ValueLayer::Current,
                    )
                    .map_err(ClassifiedValidationError::into_tagged)?;
                }
            }
            Ok(Some(map))
        }
        Err(e) => {
            let msg = e.to_string();
            let marked = msg.starts_with(crate::serde_errors::REQUEST_VALIDATION_MARKER)
                || msg.starts_with(crate::serde_errors::VALIDATION_MARKER);
            if marked {
                Err(DynoxideError::EnvelopedValidation(
                    crate::serde_errors::clean_serde_message(&msg).to_string(),
                ))
            } else {
                // Classified as the request body's own errors are, in every
                // build, so a library caller gets the same words as the wire.
                let refused =
                    crate::serde_errors::deserialize::<HashMap<String, ExpectedCondition>>(
                        &expected.to_string(),
                    )
                    .err()
                    .unwrap_or_else(|| {
                        DynoxideError::ValidationException(
                            crate::serde_errors::clean_serde_message(&msg).to_string(),
                        )
                    });
                Err(refused)
            }
        }
    }
}

/// Validate that AttributesToGet has no duplicate values.
pub fn validate_attributes_to_get_no_duplicates(attrs: &[String]) -> Result<()> {
    let mut seen = HashSet::new();
    for attr in attrs {
        if !seen.insert(attr) {
            return Err(DynoxideError::ValidationException(format!(
                "One or more parameter values were invalid: \
                 Duplicate value in attribute name: {attr}"
            )));
        }
    }
    Ok(())
}

/// DynamoDB's answer to a tag operation on a stream ARN that names a real
/// table and no stream of it (eu-west-2, 29 November 2026).
pub(crate) fn stream_arn_not_found(arn: &str) -> DynoxideError {
    DynoxideError::ResourceNotFoundException(format!(
        "Requested resource not found: ResourceArn: {arn} not found"
    ))
}

/// Parse a table name from a DynamoDB ARN.
///
/// Expects format: `arn:aws:dynamodb:<region>:<account>:table/<TableName>`
pub fn parse_table_name_from_arn(arn: &str) -> Result<&str> {
    // Empty ARN = missing parameter
    if arn.is_empty() {
        return Err(DynoxideError::ValidationException(
            "Invalid TableArn".to_string(),
        ));
    }

    let remainder = match arn.strip_prefix("arn:aws:dynamodb:") {
        Some(r) => r,
        None => {
            return Err(DynoxideError::ValidationException(format!(
                "Invalid TableArn: Invalid ResourceArn provided as input {}",
                arn
            )));
        }
    };

    // Validate region:account:table/ structure
    let parts: Vec<&str> = remainder.splitn(3, ':').collect();
    if parts.len() < 3 {
        return Err(DynoxideError::ValidationException(format!(
            "Invalid TableArn: Invalid ResourceArn provided as input {}",
            arn
        )));
    }

    let resource = parts[2];
    let table_name = match resource
        .strip_prefix("table/")
        .and_then(|s| s.split('/').next())
    {
        Some(name) if !name.is_empty() => name,
        _ => {
            return Err(DynoxideError::ValidationException(format!(
                "Invalid TableArn: Invalid ResourceArn provided as input {}",
                arn
            )));
        }
    };

    // Validate table name (3-255 chars, alphanumeric + _.-)
    if table_name.len() < 3
        || table_name.len() > 255
        || !table_name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-' || c == '.')
    {
        return Err(DynoxideError::ValidationException(format!(
            "Invalid TableArn: Invalid ResourceArn provided as input {}",
            arn
        )));
    }

    Ok(table_name)
}

/// Build `ItemCollectionMetrics` if requested and the table has LSIs.
///
/// Returns `None` if the request did not ask for SIZE, or if the table has no LSIs.
pub async fn build_item_collection_metrics<S: StorageBackend>(
    storage: &S,
    meta: &TableMetadata,
    pk_str: &str,
    pk_attr: &str,
    pk_value: &AttributeValue,
    return_item_collection_metrics: &Option<String>,
) -> Result<Option<crate::types::ItemCollectionMetrics>> {
    let requested = matches!(return_item_collection_metrics.as_deref(), Some("SIZE"));
    if !requested || meta.lsi_definitions.is_none() {
        return Ok(None);
    }

    let mut partition_bytes = storage
        .get_partition_size(meta.data_table(), pk_str)
        .await?;

    // Include LSI table sizes - DynamoDB's 10GB item collection limit applies
    // to the aggregate across base table and all LSIs.
    if let Some(ref lsi_json) = meta.lsi_definitions
        && let Ok(lsis) = serde_json::from_str::<Vec<crate::types::LocalSecondaryIndex>>(lsi_json)
    {
        for lsi in &lsis {
            let index = meta.index_table(IndexKind::Lsi, &lsi.index_name)?;
            let lsi_size = storage.get_lsi_partition_size(&index, pk_str).await?;
            partition_bytes += lsi_size;
        }
    }

    let mut key_map = HashMap::new();
    key_map.insert(pk_attr.to_string(), pk_value.clone());

    Ok(Some(crate::types::ItemCollectionMetrics {
        item_collection_key: key_map,
        size_estimate_range_gb: size_estimate_range_gb(partition_bytes),
    }))
}

/// The `SizeEstimateRangeGB` DynamoDB reports for an item collection of
/// `bytes`: a lower and an upper bound in whole gigabytes, the size rounded
/// down and one more. A small collection reads `[0.0, 1.0]` (captured
/// eu-west-2 and us-east-1, 2026-10-09).
fn size_estimate_range_gb(bytes: i64) -> Vec<f64> {
    let lower = (bytes as f64 / (1024.0 * 1024.0 * 1024.0)).floor();
    vec![lower, lower + 1.0]
}

/// Convert legacy `AttributesToGet` list to a `ProjectionExpr`.
///
/// Each attribute name becomes a single-element path.
pub fn attributes_to_get_to_projection(
    attrs: &[String],
) -> crate::expressions::projection::ProjectionExpr {
    let paths = attrs
        .iter()
        .map(|name| vec![crate::expressions::PathElement::Attribute(name.clone())])
        .collect();
    crate::expressions::projection::ProjectionExpr { paths }
}

/// The top-level attributes a read asks for by name: the attribute each
/// `ProjectionExpression` path starts at, a `#name` read as the attribute it
/// stands for, or failing an expression the legacy `AttributesToGet` names as
/// written. Empty for a read that names none.
///
/// An index read is judged on these, since an entry holds an attribute whole
/// or not at all.
pub(crate) fn named_attributes(
    projection: Option<&crate::expressions::projection::ProjectionExpr>,
    attributes_to_get: Option<&Vec<String>>,
    names: &Option<HashMap<String, String>>,
) -> Vec<String> {
    match projection {
        Some(projection) => projection
            .paths
            .iter()
            .filter_map(|path| match path.first() {
                Some(crate::expressions::PathElement::Attribute(name)) => {
                    crate::expressions::resolve_name(name, names).ok()
                }
                _ => None,
            })
            .collect(),
        None => attributes_to_get.cloned().unwrap_or_default(),
    }
}

/// Convert legacy `Expected` parameter to a `ConditionExpression` string
/// with the `ExpressionAttributeNames` and `ExpressionAttributeValues` it
/// uses. Each attribute is named through a placeholder by its position,
/// `#expected_0`, never by its own name, which may hold a character the
/// expression reader stops at (`-`, `.`, anything outside ASCII).
pub fn convert_expected_to_condition(
    expected: &HashMap<String, ExpectedCondition>,
    conditional_operator: Option<&str>,
) -> Result<ConvertedCondition> {
    let joiner = match conditional_operator {
        Some(op) if op.eq_ignore_ascii_case("OR") => " OR ",
        _ => " AND ",
    };
    let mut parts = Vec::new();
    let mut values = HashMap::new();
    let mut names = HashMap::new();
    let mut val_idx = 0u32;

    // In name order, so the placeholders and the expression are the same
    // for the same request.
    let mut ordered: Vec<(&String, &ExpectedCondition)> = expected.iter().collect();
    ordered.sort_by(|a, b| a.0.cmp(b.0));
    for (index, (attr_name, cond)) in ordered.into_iter().enumerate() {
        let name_ref = format!("#expected_{index}");
        names.insert(name_ref.clone(), attr_name.clone());
        // Validate conflicting options
        if cond.exists.is_some() && cond.comparison_operator.is_some() {
            return Err(DynoxideError::ValidationException(format!(
                "One or more parameter values were invalid: Exists and ComparisonOperator cannot be used together for Attribute: {attr_name}"
            )));
        }

        if let Some(ref comp_op) = cond.comparison_operator {
            let comp_upper = comp_op.to_uppercase();

            // Helper: get the single comparison value from either AttributeValueList
            // (first element) or Value. DynamoDB allows both with ComparisonOperator.
            let single_val = || -> Option<crate::types::AttributeValue> {
                if let Some(ref avl) = cond.attribute_value_list
                    && avl.len() == 1
                {
                    return Some(avl[0].clone());
                }
                cond.value.clone()
            };

            match comp_upper.as_str() {
                "NULL" => {
                    parts.push(format!("attribute_not_exists({name_ref})"));
                }
                "NOT_NULL" => {
                    parts.push(format!("attribute_exists({name_ref})"));
                }
                "EQ" => {
                    if let Some(val) = single_val() {
                        let val_name = format!(":expected_v{val_idx}");
                        val_idx += 1;
                        parts.push(format!("{name_ref} = {val_name}"));
                        values.insert(val_name, val);
                    } else {
                        return Err(DynoxideError::ValidationException(format!(
                            "One or more parameter values were invalid: Value or AttributeValueList must be used with ComparisonOperator: EQ for Attribute: {attr_name}"
                        )));
                    }
                }
                "NE" => {
                    if let Some(val) = single_val() {
                        let val_name = format!(":expected_v{val_idx}");
                        val_idx += 1;
                        parts.push(format!("{name_ref} <> {val_name}"));
                        values.insert(val_name, val);
                    } else {
                        return Err(DynoxideError::ValidationException(format!(
                            "One or more parameter values were invalid: Value or AttributeValueList must be used with ComparisonOperator: NE for Attribute: {attr_name}"
                        )));
                    }
                }
                "LE" => {
                    if let Some(val) = single_val() {
                        let val_name = format!(":expected_v{val_idx}");
                        val_idx += 1;
                        parts.push(format!("{name_ref} <= {val_name}"));
                        values.insert(val_name, val);
                    } else {
                        return Err(DynoxideError::ValidationException(format!(
                            "One or more parameter values were invalid: Value or AttributeValueList must be used with ComparisonOperator: LE for Attribute: {attr_name}"
                        )));
                    }
                }
                "LT" => {
                    if let Some(val) = single_val() {
                        let val_name = format!(":expected_v{val_idx}");
                        val_idx += 1;
                        parts.push(format!("{name_ref} < {val_name}"));
                        values.insert(val_name, val);
                    } else {
                        return Err(DynoxideError::ValidationException(format!(
                            "One or more parameter values were invalid: Value or AttributeValueList must be used with ComparisonOperator: LT for Attribute: {attr_name}"
                        )));
                    }
                }
                "GE" => {
                    if let Some(val) = single_val() {
                        let val_name = format!(":expected_v{val_idx}");
                        val_idx += 1;
                        parts.push(format!("{name_ref} >= {val_name}"));
                        values.insert(val_name, val);
                    } else {
                        return Err(DynoxideError::ValidationException(format!(
                            "One or more parameter values were invalid: Value or AttributeValueList must be used with ComparisonOperator: GE for Attribute: {attr_name}"
                        )));
                    }
                }
                "GT" => {
                    if let Some(val) = single_val() {
                        let val_name = format!(":expected_v{val_idx}");
                        val_idx += 1;
                        parts.push(format!("{name_ref} > {val_name}"));
                        values.insert(val_name, val);
                    } else {
                        return Err(DynoxideError::ValidationException(format!(
                            "One or more parameter values were invalid: Value or AttributeValueList must be used with ComparisonOperator: GT for Attribute: {attr_name}"
                        )));
                    }
                }
                "BETWEEN" => {
                    let avl = cond.attribute_value_list.as_ref().filter(|l| l.len() == 2);
                    if let Some(list) = avl {
                        let v1 = format!(":expected_v{val_idx}");
                        val_idx += 1;
                        let v2 = format!(":expected_v{val_idx}");
                        val_idx += 1;
                        parts.push(format!("{name_ref} BETWEEN {v1} AND {v2}"));
                        values.insert(v1, list[0].clone());
                        values.insert(v2, list[1].clone());
                    } else {
                        return Err(DynoxideError::ValidationException(format!(
                            "One or more parameter values were invalid: Value or AttributeValueList must be used with ComparisonOperator: BETWEEN for Attribute: {attr_name}"
                        )));
                    }
                }
                "BEGINS_WITH" => {
                    if let Some(val) = single_val() {
                        let val_name = format!(":expected_v{val_idx}");
                        val_idx += 1;
                        parts.push(format!("begins_with({name_ref}, {val_name})"));
                        values.insert(val_name, val);
                    } else {
                        return Err(DynoxideError::ValidationException(format!(
                            "One or more parameter values were invalid: Value or AttributeValueList must be used with ComparisonOperator: BEGINS_WITH for Attribute: {attr_name}"
                        )));
                    }
                }
                "CONTAINS" => {
                    if let Some(val) = single_val() {
                        let val_name = format!(":expected_v{val_idx}");
                        val_idx += 1;
                        parts.push(format!("contains({name_ref}, {val_name})"));
                        values.insert(val_name, val);
                    } else {
                        return Err(DynoxideError::ValidationException(format!(
                            "One or more parameter values were invalid: Value or AttributeValueList must be used with ComparisonOperator: CONTAINS for Attribute: {attr_name}"
                        )));
                    }
                }
                "NOT_CONTAINS" => {
                    if let Some(val) = single_val() {
                        let val_name = format!(":expected_v{val_idx}");
                        val_idx += 1;
                        // Not the negation of CONTAINS: it needs an attribute
                        // to look in, so a missing one fails it, with or
                        // without an item (captured on PutItem, UpdateItem and
                        // DeleteItem in eu-west-2 and us-west-2, 2026-11-30).
                        // Bracketed so an OR between conditions joins it whole.
                        parts.push(format!(
                            "(attribute_exists({name_ref}) AND NOT contains({name_ref}, {val_name}))"
                        ));
                        values.insert(val_name, val);
                    } else {
                        return Err(DynoxideError::ValidationException(format!(
                            "One or more parameter values were invalid: Value or AttributeValueList must be used with ComparisonOperator: NOT_CONTAINS for Attribute: {attr_name}"
                        )));
                    }
                }
                "IN" => {
                    let avl = cond.attribute_value_list.as_ref().filter(|l| !l.is_empty());
                    if let Some(list) = avl {
                        let val_names: Vec<String> = list
                            .iter()
                            .map(|v| {
                                let name = format!(":expected_v{val_idx}");
                                val_idx += 1;
                                values.insert(name.clone(), v.clone());
                                name
                            })
                            .collect();
                        parts.push(format!("{name_ref} IN ({})", val_names.join(", ")));
                    } else {
                        return Err(DynoxideError::ValidationException(format!(
                            "One or more parameter values were invalid: Value or AttributeValueList must be used with ComparisonOperator: IN for Attribute: {attr_name}"
                        )));
                    }
                }
                _ => {
                    return Err(DynoxideError::ValidationException(format!(
                        "One or more parameter values were invalid: Value or AttributeValueList must be used with ComparisonOperator: {comp_upper} for Attribute: {attr_name}"
                    )));
                }
            }
        } else if let Some(false) = cond.exists {
            // { Exists: false } => attribute_not_exists
            parts.push(format!("attribute_not_exists({name_ref})"));
        } else if let Some(ref value) = cond.value {
            // { Value: ... } (with Exists: true or Exists omitted) => attr = value
            let val_name = format!(":expected_v{val_idx}");
            val_idx += 1;
            parts.push(format!("{name_ref} = {val_name}"));
            values.insert(val_name, value.clone());
        } else {
            // { Exists: true } without Value => attribute_exists
            parts.push(format!("attribute_exists({name_ref})"));
        }
    }

    Ok(ConvertedCondition {
        expression: join_legacy_conditions(&parts, joiner),
        attribute_values: values,
        attribute_names: names,
    })
}

/// Legacy `Expected` condition for a single attribute.
#[derive(Debug, Clone, Default, serde::Deserialize)]
pub struct ExpectedCondition {
    #[serde(rename = "Value", default)]
    pub value: Option<crate::types::AttributeValue>,
    #[serde(
        rename = "Exists",
        default,
        deserialize_with = "crate::types::deserialize_lenient_flag"
    )]
    pub exists: Option<bool>,
    #[serde(rename = "ComparisonOperator", default)]
    pub comparison_operator: Option<String>,
    #[serde(rename = "AttributeValueList", default)]
    pub attribute_value_list: Option<Vec<crate::types::AttributeValue>>,
}

/// Validate `Expected` conditions without converting them.
///
/// Checks for structural issues like conflicting parameters (ComparisonOperator + Exists,
/// AttributeValueList + Value, etc.) which DynamoDB validates BEFORE checking table existence.
pub fn validate_expected_conditions(expected: &HashMap<String, ExpectedCondition>) -> Result<()> {
    for (attr_name, cond) in expected {
        let has_value = cond.value.is_some();
        let has_exists = cond.exists.is_some();
        let has_comp_op = cond.comparison_operator.is_some();
        let has_avl = cond.attribute_value_list.is_some();

        // Exists and ComparisonOperator cannot be used together
        if has_exists && has_comp_op {
            return Err(DynoxideError::ValidationException(format!(
                "One or more parameter values were invalid: \
                 Exists and ComparisonOperator cannot be used together for Attribute: {attr_name}"
            )));
        }

        // Value and AttributeValueList cannot be used together
        // (checked before AVL-without-ComparisonOperator, matching DynamoDB ordering)
        if has_value && has_avl {
            return Err(DynoxideError::ValidationException(format!(
                "One or more parameter values were invalid: \
                 Value and AttributeValueList cannot be used together for Attribute: {attr_name}"
            )));
        }

        // AttributeValueList can only be used with ComparisonOperator
        if has_avl && !has_comp_op {
            return Err(DynoxideError::ValidationException(format!(
                "One or more parameter values were invalid: \
                 AttributeValueList can only be used with a ComparisonOperator for Attribute: {attr_name}"
            )));
        }

        // ComparisonOperator argument count validation
        if has_comp_op {
            let op = cond.comparison_operator.as_deref().unwrap_or("");
            let arg_count = if has_avl {
                cond.attribute_value_list.as_ref().map_or(0, |l| l.len())
            } else if has_value {
                1
            } else {
                0
            };

            match op {
                "NULL" | "NOT_NULL" => {
                    if arg_count > 0 {
                        return Err(DynoxideError::ValidationException(format!(
                            "One or more parameter values were invalid: \
                             Invalid number of argument(s) for the {op} ComparisonOperator"
                        )));
                    }
                }
                "EQ" | "NE" | "LE" | "LT" | "GE" | "GT" | "CONTAINS" | "NOT_CONTAINS"
                | "BEGINS_WITH" => {
                    if arg_count != 1 {
                        // An AttributeValueList that is there but empty is a
                        // wrong count, not a missing value (EQ captured
                        // eu-west-2 and us-east-1, 2026-10-10).
                        if arg_count == 0 && !has_avl {
                            return Err(DynoxideError::ValidationException(format!(
                                "One or more parameter values were invalid: \
                                 Value or AttributeValueList must be used with ComparisonOperator: {op} for Attribute: {attr_name}"
                            )));
                        }
                        return Err(DynoxideError::ValidationException(format!(
                            "One or more parameter values were invalid: \
                             Invalid number of argument(s) for the {op} ComparisonOperator"
                        )));
                    }
                }
                "BETWEEN" => {
                    if arg_count != 2 {
                        if arg_count == 0 && !has_value {
                            return Err(DynoxideError::ValidationException(format!(
                                "One or more parameter values were invalid: \
                                 Value or AttributeValueList must be used with ComparisonOperator: {op} for Attribute: {attr_name}"
                            )));
                        }
                        return Err(DynoxideError::ValidationException(format!(
                            "One or more parameter values were invalid: \
                             Invalid number of argument(s) for the {op} ComparisonOperator"
                        )));
                    }
                }
                "IN" => {
                    if arg_count == 0 && !has_value {
                        return Err(DynoxideError::ValidationException(format!(
                            "One or more parameter values were invalid: \
                             Value or AttributeValueList must be used with ComparisonOperator: {op} for Attribute: {attr_name}"
                        )));
                    }
                }
                _ => {
                    // An operator DynamoDB doesn't have is refused as such,
                    // ahead of its arguments (captured eu-west-2 and
                    // us-east-1, 2026-10-10).
                    return Err(DynoxideError::ValidationException(
                        INVALID_COMPARISON_OPERATOR.to_string(),
                    ));
                }
            }

            // IN takes only a string, number or binary value, and names the
            // first value in its list of any other type, ahead of the list's
            // types disagreeing (captured eu-west-2 and us-east-1, 2026-10-10).
            if op == "IN"
                && let Some(ref avl) = cond.attribute_value_list
            {
                for value in avl {
                    validate_comparison_type_compat(op, value.type_name())?;
                }
            }

            // AttributeValueList values must be of the same type
            if let Some(ref avl) = cond.attribute_value_list
                && avl.len() > 1
            {
                let first_type = std::mem::discriminant(&avl[0]);
                if avl
                    .iter()
                    .skip(1)
                    .any(|v| std::mem::discriminant(v) != first_type)
                {
                    return Err(DynoxideError::ValidationException(
                        "One or more parameter values were invalid: \
                             AttributeValues inside AttributeValueList must be of same type"
                            .to_string(),
                    ));
                }
            }

            // BETWEEN order validation
            if op == "BETWEEN"
                && arg_count == 2
                && let Some(ref avl) = cond.attribute_value_list
                && compare_attribute_values_for_between(&avl[0], &avl[1])
                    == std::cmp::Ordering::Greater
            {
                return Err(DynoxideError::ValidationException(
                            "The BETWEEN condition was provided a range where the lower bound is greater than the upper bound"
                                .to_string(),
                        ));
            }
        }

        // Exists=true requires Value
        if has_exists && cond.exists == Some(true) && !has_value {
            return Err(DynoxideError::ValidationException(format!(
                "One or more parameter values were invalid: \
                 Value must be provided when Exists is true for Attribute: {attr_name}"
            )));
        }

        // Exists=false cannot have Value
        if has_exists && cond.exists == Some(false) && has_value {
            return Err(DynoxideError::ValidationException(format!(
                "One or more parameter values were invalid: \
                 Value cannot be used when Exists is false for Attribute: {attr_name}"
            )));
        }

        // No value and no exists
        if !has_value && !has_exists && !has_comp_op && !has_avl {
            return Err(DynoxideError::ValidationException(format!(
                "One or more parameter values were invalid: \
                 Value must be provided when Exists is null for Attribute: {attr_name}"
            )));
        }
    }
    Ok(())
}

/// Compare two attribute values for BETWEEN order validation.
/// Returns Ordering::Greater if `lower` > `upper`.
fn compare_attribute_values_for_between(
    lower: &crate::types::AttributeValue,
    upper: &crate::types::AttributeValue,
) -> std::cmp::Ordering {
    use crate::types::AttributeValue;
    match (lower, upper) {
        (AttributeValue::S(a), AttributeValue::S(b)) => a.cmp(b),
        (AttributeValue::N(a), AttributeValue::N(b)) => {
            // Compare numbers as f64 for ordering
            let a_f = a.parse::<f64>().unwrap_or(0.0);
            let b_f = b.parse::<f64>().unwrap_or(0.0);
            a_f.partial_cmp(&b_f).unwrap_or(std::cmp::Ordering::Equal)
        }
        (AttributeValue::B(a), AttributeValue::B(b)) => a.cmp(b),
        _ => std::cmp::Ordering::Equal,
    }
}

/// Result of converting a legacy condition parameter to expression form.
pub struct ConvertedCondition {
    pub expression: String,
    pub attribute_values: HashMap<String, crate::types::AttributeValue>,
    pub attribute_names: HashMap<String, String>,
}

/// The expressions a read carries: Query, Scan, GetItem and BatchGetItem.
#[derive(Default, Clone, Copy)]
pub(crate) struct ReadExpressions<'a> {
    pub filter: Option<&'a str>,
    /// The filter is text written from a legacy `ScanFilter`, not the
    /// caller's expression.
    pub generated_filter: bool,
    pub key_condition: Option<&'a str>,
    pub projection: Option<&'a str>,
}

/// The checks a read makes on its expressions and their attributes before the
/// table is looked up, in DynamoDB's order: a value the FilterExpression uses
/// but nobody defined, then one the KeyConditionExpression uses, then the
/// ProjectionExpression (its syntax, a name nobody defined in written order,
/// overlapping paths), and only then a name and then a value no expression
/// uses (captured eu-west-2 and us-east-1, 2026-11-11). The FilterExpression's
/// and KeyConditionExpression's syntax and names are checked by the caller
/// before this, so a fault there is not reported again. Returns the parsed
/// ProjectionExpression for the read to apply.
pub(crate) fn validate_read_expressions(
    names: &Option<HashMap<String, String>>,
    values: &Option<HashMap<String, AttributeValue>>,
    expressions: ReadExpressions<'_>,
) -> Result<Option<crate::expressions::projection::ProjectionExpr>> {
    use crate::expressions::{condition, key_condition, projection};
    let tracker = crate::expressions::TrackedExpressionAttributes::new(names, values);
    let undefined_value = |expression: &str| {
        tracker.first_undefined_value().map(|value| {
            DynoxideError::ValidationException(format!(
                "Invalid {expression}: An expression attribute value used in expression \
                 is not defined; attribute value: {value}"
            ))
        })
    };
    if let Some(Ok(filter)) = expressions
        .filter
        .filter(|fe| !fe.is_empty())
        .map(|fe| condition::parse_text(fe, expressions.generated_filter))
    {
        tracker.track_condition_expr(&filter);
        if let Some(err) = undefined_value("FilterExpression") {
            return Err(err);
        }
    }
    if let Some(Ok(key_condition)) = expressions
        .key_condition
        .filter(|kce| !kce.is_empty())
        .map(|kce| key_condition::parse(kce, &tracker))
    {
        tracker.track_key_condition(&key_condition);
        if let Some(err) = undefined_value("KeyConditionExpression") {
            return Err(err);
        }
    }
    let projection = match expressions.projection.filter(|pe| !pe.is_empty()) {
        Some(expr) => {
            let parsed = projection::parse(expr).map_err(DynoxideError::ValidationException)?;
            tracker.track_projection_expr(&parsed);
            projection::validate(&parsed, &tracker).map_err(DynoxideError::ValidationException)?;
            Some(parsed)
        }
        None => None,
    };
    tracker.check_unused()?;
    Ok(projection)
}

/// The checks a Query or Scan makes on the operands of the caller's own
/// FilterExpression: BETWEEN's bounds, then the operand rules added with
/// them. A read makes them once, at the point where it is about to run the
/// filter over the items, and makes them whether or not there are any.
///
/// Both are newer than every check a read makes ahead of that point, the
/// table's existence, the index and the starting key among them. DynamoDB was
/// asked about each of these faults alone, so nothing says which it reports
/// when a request has another fault besides, and the one a read already
/// reported is still the one it reports.
pub(crate) fn validate_filter_operands(
    text: &str,
    filter: &crate::expressions::condition::ConditionExpr,
    names: &Option<HashMap<String, String>>,
    values: &Option<HashMap<String, AttributeValue>>,
) -> Result<()> {
    use crate::expressions::condition;
    condition::validate_static(filter, values)
        .and_then(|()| condition::validate_operand_rules(text, filter, names, values))
        .map_err(|e| DynoxideError::ValidationException(format!("Invalid FilterExpression: {e}")))
}

/// The request's own `ExpressionAttributeNames` and `ExpressionAttributeValues`,
/// which a legacy condition's generated placeholders are merged into and so
/// must never share a key with.
#[derive(Clone, Copy)]
pub struct CallerPlaceholders<'a> {
    pub names: Option<&'a HashMap<String, String>>,
    pub values: Option<&'a HashMap<String, AttributeValue>>,
}

impl CallerPlaceholders<'_> {
    /// A prefix for generated placeholders, `#<prefix>_<n>` and
    /// `:<prefix>_v<n>`, that none of the caller's keys starts with, so no
    /// generated key can be one of them: `base`, or `base` followed by the
    /// first number that is free.
    fn free_prefix(&self, base: &str) -> String {
        let taken = |prefix: &str| {
            let name_start = format!("#{prefix}_");
            let value_start = format!(":{prefix}_");
            self.names
                .is_some_and(|names| names.keys().any(|k| k.starts_with(&name_start)))
                || self
                    .values
                    .is_some_and(|values| values.keys().any(|k| k.starts_with(&value_start)))
        };
        if !taken(base) {
            return base.to_string();
        }
        (1u32..)
            .map(|n| format!("{base}{n}"))
            .find(|prefix| !taken(prefix))
            .expect("a finite set of keys leaves some prefix free")
    }
}

/// Convert legacy `KeyConditions` to a KeyConditionExpression + ExpressionAttributeValues.
///
/// If `partition_key_name` is provided, the partition key condition is placed
/// first in the expression so that the key condition parser identifies it
/// correctly (important when both hash and range use EQ). The generated
/// placeholders never share a key with `caller`'s, which a FilterExpression or
/// ProjectionExpression beside the conditions may use.
pub fn convert_key_conditions(
    key_conditions: &HashMap<String, KeyCondition>,
    partition_key_name: Option<&str>,
    caller: CallerPlaceholders<'_>,
) -> Result<ConvertedCondition> {
    let prefix = caller.free_prefix("kc");
    let mut parts = Vec::new();
    let mut values = HashMap::new();
    let mut names = HashMap::new();
    let mut val_idx = 0u32;

    // Ensure deterministic ordering: partition key first, then remaining keys sorted.
    let mut ordered_keys: Vec<&String> = key_conditions.keys().collect();
    ordered_keys.sort();
    if let Some(pk) = partition_key_name
        && let Some(pos) = ordered_keys.iter().position(|k| k.as_str() == pk)
    {
        let removed = ordered_keys.remove(pos);
        ordered_keys.insert(0, removed);
    }

    // Each attribute is named through a placeholder by its position, never by
    // its own name, which may hold a character the expression reader stops at
    // (`-`, `.`, anything outside ASCII).
    for (index, attr_name) in ordered_keys.into_iter().enumerate() {
        let cond = &key_conditions[attr_name];
        let name_ref = format!("#{prefix}_{index}");
        names.insert(name_ref.clone(), attr_name.clone());

        // Operators are matched as written: DynamoDB refuses `eq`.
        let op = cond.comparison_operator.as_str();
        let count = match op {
            "EQ" | "LE" | "LT" | "GE" | "GT" | "BEGINS_WITH" => 1,
            "BETWEEN" => 2,
            // Captured for NE, CONTAINS and NULL on a table's sort key on
            // DynamoDB in eu-west-2, 2026-11-29. The other three operators
            // are refused the same way by inference, and so is any of the
            // six on a partition key, on an index's keys or on an attribute
            // that is no key.
            "NE" | "IN" | "NULL" | "NOT_NULL" | "CONTAINS" | "NOT_CONTAINS" => {
                return Err(DynoxideError::ValidationException(
                    "One or more parameter values were invalid: Attempted conditional \
                     constraint is not an indexable operation"
                        .to_string(),
                ));
            }
            _ => {
                return Err(DynoxideError::ValidationException(
                    INVALID_COMPARISON_OPERATOR.to_string(),
                ));
            }
        };
        let refs = legacy_value_refs(
            cond.attribute_value_list.as_deref(),
            op,
            count..=count,
            &prefix,
            &mut val_idx,
            &mut values,
        )?;
        parts.push(legacy_condition_text(op, &name_ref, &refs));
    }

    Ok(ConvertedCondition {
        expression: parts.join(" AND "),
        attribute_values: values,
        attribute_names: names,
    })
}

/// Legacy `KeyConditions` entry.
#[derive(Debug, Clone, Default, serde::Deserialize)]
pub struct KeyCondition {
    #[serde(rename = "ComparisonOperator", default)]
    pub comparison_operator: String,
    #[serde(rename = "AttributeValueList", default)]
    pub attribute_value_list: Option<Vec<crate::types::AttributeValue>>,
}

/// Legacy `QueryFilter` / `ScanFilter` condition entry.
#[derive(Debug, Clone, Default, serde::Deserialize)]
pub struct FilterCondition {
    #[serde(rename = "ComparisonOperator", default)]
    pub comparison_operator: String,
    #[serde(rename = "AttributeValueList", default)]
    pub attribute_value_list: Option<Vec<crate::types::AttributeValue>>,
}

/// Convert legacy `QueryFilter` / `ScanFilter` to a FilterExpression + values + names.
/// The generated placeholders never share a key with `caller`'s.
pub fn convert_filter_conditions(
    conditions: &HashMap<String, FilterCondition>,
    conditional_operator: Option<&str>,
    caller: CallerPlaceholders<'_>,
) -> Result<ConvertedCondition> {
    let prefix = caller.free_prefix("qf");
    let joiner = match conditional_operator {
        Some(op) if op.eq_ignore_ascii_case("OR") => " OR ",
        _ => " AND ",
    };
    let mut parts = Vec::new();
    let mut values = HashMap::new();
    let mut names = HashMap::new();
    let mut val_idx = 0u32;

    // In name order, each attribute named through a placeholder by its
    // position, never by its own name, which may hold a character the
    // expression reader stops at (`-`, `.`, anything outside ASCII).
    let mut ordered: Vec<(&String, &FilterCondition)> = conditions.iter().collect();
    ordered.sort_by(|a, b| a.0.cmp(b.0));
    for (index, (attr_name, cond)) in ordered.into_iter().enumerate() {
        let name_ref = format!("#{prefix}_{index}");
        names.insert(name_ref.clone(), attr_name.clone());

        // Operators are matched as written: DynamoDB refuses `eq`. An unknown
        // one is refused rather than skipped, which ran the read without it.
        let op = cond.comparison_operator.as_str();
        let counts = match op {
            "NULL" | "NOT_NULL" => 0..=0,
            "EQ" | "NE" | "LE" | "LT" | "GE" | "GT" | "BEGINS_WITH" | "CONTAINS"
            | "NOT_CONTAINS" => 1..=1,
            "BETWEEN" => 2..=2,
            "IN" => 1..=usize::MAX,
            _ => {
                return Err(DynoxideError::ValidationException(
                    INVALID_COMPARISON_OPERATOR.to_string(),
                ));
            }
        };
        let refs = legacy_value_refs(
            cond.attribute_value_list.as_deref(),
            op,
            counts,
            &prefix,
            &mut val_idx,
            &mut values,
        )?;
        // Bounds the wrong way round are refused. Dynoxide ran the filter,
        // which then matched nothing. Captured for a ScanFilter of one
        // condition with binary bounds on DynamoDB in eu-west-2, 2026-11-29;
        // bounds that are strings or numbers, a QueryFilter and a filter of
        // several conditions joined by AND or OR are inferred from it.
        if op == "BETWEEN"
            && let Some([lower, upper]) = cond.attribute_value_list.as_deref()
            && crate::expressions::condition::compare_values(
                lower,
                &crate::expressions::condition::CompOp::Gt,
                upper,
            )
        {
            return Err(DynoxideError::ValidationException(
                "One or more parameter values were invalid: The BETWEEN condition was provided \
                 a range where the lower bound is greater than the upper bound"
                    .to_string(),
            ));
        }
        parts.push(legacy_condition_text(op, &name_ref, &refs));
    }

    Ok(ConvertedCondition {
        expression: join_legacy_conditions(&parts, joiner),
        attribute_values: values,
        attribute_names: names,
    })
}

/// The conditions of a legacy filter joined into one expression.
///
/// A plain `a AND b AND c ...` is read as a chain as deep as it is long, and
/// a legacy filter may name thousands of attributes, so past a few conditions
/// the two halves are grouped: the expression is then only as deep as the
/// logarithm of its length, whatever the request holds.
fn join_legacy_conditions(parts: &[String], joiner: &str) -> String {
    const PLAIN: usize = 16;
    if parts.len() <= PLAIN {
        return parts.join(joiner);
    }
    let (left, right) = parts.split_at(parts.len() / 2);
    format!(
        "({}){joiner}({})",
        join_legacy_conditions(left, joiner),
        join_legacy_conditions(right, joiner)
    )
}

/// Name each value of a legacy condition as an expression value,
/// `:<prefix>_v<n>`, adding it to `values`. A list the operator can't take is
/// refused with the argument count message, never dropped; the request's
/// validation has already refused it, so this only guards against a caller
/// that skipped it.
fn legacy_value_refs(
    list: Option<&[crate::types::AttributeValue]>,
    op: &str,
    counts: std::ops::RangeInclusive<usize>,
    prefix: &str,
    val_idx: &mut u32,
    values: &mut HashMap<String, crate::types::AttributeValue>,
) -> Result<Vec<String>> {
    let list = list.unwrap_or_default();
    if !counts.contains(&list.len()) {
        return Err(DynoxideError::ValidationException(format!(
            "One or more parameter values were invalid: Invalid number of argument(s) for the {op} ComparisonOperator"
        )));
    }
    Ok(list
        .iter()
        .map(|value| {
            let name = format!(":{prefix}_v{val_idx}");
            *val_idx += 1;
            values.insert(name.clone(), value.clone());
            name
        })
        .collect())
}

/// A legacy condition as expression text over `name` and its value names,
/// for an operator already checked to be one DynamoDB has.
fn legacy_condition_text(op: &str, name: &str, refs: &[String]) -> String {
    let comparison = |symbol: &str| format!("{name} {symbol} {}", refs[0]);
    match op {
        "NULL" => format!("attribute_not_exists({name})"),
        "NOT_NULL" => format!("attribute_exists({name})"),
        "EQ" => comparison("="),
        "NE" => comparison("<>"),
        "LE" => comparison("<="),
        "LT" => comparison("<"),
        "GE" => comparison(">="),
        "GT" => comparison(">"),
        "BETWEEN" => format!("{name} BETWEEN {} AND {}", refs[0], refs[1]),
        "BEGINS_WITH" => format!("begins_with({name}, {})", refs[0]),
        "CONTAINS" => format!("contains({name}, {})", refs[0]),
        // An item without the attribute does not match, unlike
        // `NOT contains(...)` written as an expression, which holds for it
        // (captured for a ScanFilter on DynamoDB in eu-west-2, 2026-11-29;
        // a QueryFilter is read the same way by inference).
        "NOT_CONTAINS" => format!(
            "(attribute_exists({name}) AND NOT contains({name}, {}))",
            refs[0]
        ),
        // IN, the only operator left.
        _ => format!("{name} IN ({})", refs.join(", ")),
    }
}

/// Extract pk and sk strings from an item's key attributes.
pub fn extract_key_strings(
    item: &HashMap<String, AttributeValue>,
    schema: &KeySchema,
) -> Result<(String, String)> {
    let pk_val = item
        .get(&schema.partition_key)
        .ok_or_else(|| DynoxideError::InternalServerError("Missing partition key".to_string()))?;

    let pk = pk_val.to_key_string().ok_or_else(|| {
        DynoxideError::InternalServerError("Cannot convert partition key to string".to_string())
    })?;

    let sk = if let Some(ref sk_name) = schema.sort_key {
        let sk_val = item
            .get(sk_name)
            .ok_or_else(|| DynoxideError::InternalServerError("Missing sort key".to_string()))?;
        sk_val.to_key_string().ok_or_else(|| {
            DynoxideError::InternalServerError("Cannot convert sort key to string".to_string())
        })?
    } else {
        String::new()
    };

    Ok((pk, sk))
}

/// Read a Query's or Scan's `ExpressionAttributeValues` with `read`, after
/// its starting key. DynamoDB checks `ExclusiveStartKey` ahead of the
/// expression values, whichever is written first (captured eu-west-2 and
/// us-east-1, 2026-11-11, on Query; Scan is taken to read them the same way),
/// so when a value is refused, the starting key's own fault, read as
/// `read_start_key` reads it, is answered instead. Otherwise the starting key
/// is read later, after the request's other checks. The error is a raw serde
/// message, marker and all.
pub(crate) fn read_values_after_start_key(
    values: Option<crate::types::HeldValues>,
    read: impl FnOnce(
        Vec<(String, crate::types::Written)>,
    ) -> std::result::Result<HashMap<String, AttributeValue>, String>,
    start_key: Option<&serde_json::Value>,
    read_start_key: impl FnOnce(&serde_json::Value) -> Result<HashMap<String, AttributeValue>>,
) -> std::result::Result<Option<HashMap<String, AttributeValue>>, String> {
    let Some(values) = values else {
        return Ok(None);
    };
    match values.read(read) {
        Ok(values) => Ok(Some(values)),
        Err(refusal) => match start_key.map(read_start_key) {
            Some(Err(error)) => Err(crate::serde_errors::marked_message(&error).unwrap_or(refusal)),
            _ => Err(refusal),
        },
    }
}

/// Whether a Query's or Scan's `ExclusiveStartKey` holds a JSON null where a
/// value belongs, which hands the request to the older validation layer:
/// beside a `Limit` of 0 it answers `Value '0' at 'limit'`, where a starting
/// key without one, or with a bad number, answers `Value at 'Limit'`
/// (captured eu-west-2 and us-east-1, 2026-11-11). A null type member, as in
/// `{"S": null}`, is such a null too, as it is wherever the request's layer
/// is decided (captured eu-west-2 and us-east-1, 2026-11-12).
pub(crate) fn start_key_holds_null(start_key: Option<&serde_json::Value>) -> bool {
    start_key.is_some_and(crate::types::attribute_map_holds_null)
}

/// Parse an `ExclusiveStartKey` from a raw `serde_json::Value`.
///
/// Validation errors are formatted to match DynamoDB's exact error messages:
/// - Empty/unsupported AV and multi-type: prefixed with "The provided starting key is invalid: "
/// - NULL:false, empty SS, empty BS: prefixed with "The provided starting key is invalid: One or more..."
/// - Empty NS, duplicate SS, duplicate BS: "One or more parameter values were invalid: ..." (no ESK prefix)
/// - Number errors: raw error (no prefix)
pub fn parse_exclusive_start_key(
    value: &serde_json::Value,
    layer: crate::validation::ValueLayer,
) -> Result<HashMap<String, AttributeValue>> {
    // A null among the key's values puts the request on the older layer, so
    // the key's other values are read by that layer's rules, as an item's
    // are beside a null.
    let layer = if start_key_holds_null(Some(value)) {
        crate::validation::ValueLayer::Older
    } else {
        layer
    };
    // First, try to deserialise: this catches multi-type and number errors
    let parsed = match crate::types::with_value_layer(layer, || {
        serde_json::from_value::<crate::types::AttributeMap>(value.clone())
    }) {
        Ok(map) => map.0,
        Err(e) => {
            let msg = e.to_string();
            // A malformed value fails the request as it is read, as it does
            // in an expression value (not captured for a starting key).
            if let Some(error) = crate::serde_errors::marked_serialization_error(&msg) {
                return Err(error);
            }
            // Strip the serde position suffix and any internal marker
            let inner = crate::serde_errors::clean_serde_message(&msg);

            if inner.starts_with(crate::serde_errors::NULL_VALUE) {
                // A null member is named, inside the starting-key prefix
                // (captured eu-west-2 and us-east-1, 2026-11-11).
                return Err(DynoxideError::ValidationException(format!(
                    "The provided starting key is invalid: {inner}"
                )));
            } else if inner.contains("empty AttributeValue")
                || (inner.contains("Supplied AttributeValue") && inner.contains("empty"))
            {
                return Err(DynoxideError::ValidationException(
                    "The provided starting key is invalid: \
                     Supplied AttributeValue is empty, must contain exactly one of the supported datatypes"
                        .to_string(),
                ));
            } else if inner.contains("more than one datatypes") {
                return Err(DynoxideError::ValidationException(
                    "The provided starting key is invalid: \
                     Supplied AttributeValue has more than one datatypes set, \
                     must contain exactly one of the supported datatypes"
                        .to_string(),
                ));
            } else if inner.contains("cannot be converted to a numeric value")
                || inner.contains("significant digits")
                || inner.contains("Number overflow")
                || inner.contains("Number underflow")
            {
                // Number errors: raw message, no prefix
                return Err(DynoxideError::ValidationException(inner.to_string()));
            } else {
                return Err(DynoxideError::ValidationException(format!(
                    "The provided starting key is invalid: {inner}"
                )));
            }
        }
    };

    // Post-parse validation for invalid values
    for av in parsed.values() {
        match av {
            // These get "The provided starting key is invalid: One or more..." prefix
            AttributeValue::NULL(b) if !b => {
                return Err(DynoxideError::ValidationException(format!(
                    "The provided starting key is invalid: {}",
                    crate::serde_errors::NULL_NOT_TRUE
                )));
            }
            AttributeValue::SS(set) if set.is_empty() => {
                return Err(DynoxideError::ValidationException(
                    "The provided starting key is invalid: \
                     One or more parameter values were invalid: \
                     An string set  may not be empty"
                        .to_string(),
                ));
            }
            AttributeValue::BS(set) if set.is_empty() => {
                return Err(DynoxideError::ValidationException(
                    "The provided starting key is invalid: \
                     One or more parameter values were invalid: \
                     Binary sets should not be empty"
                        .to_string(),
                ));
            }
            // These do NOT get the "provided starting key" prefix
            AttributeValue::NS(set) if set.is_empty() => {
                return Err(DynoxideError::ValidationException(
                    "One or more parameter values were invalid: \
                     An number set  may not be empty"
                        .to_string(),
                ));
            }
            AttributeValue::SS(_) | AttributeValue::BS(_) => {
                if let Some(message) = crate::validation::duplicate_set_message(av, layer) {
                    return Err(DynoxideError::ValidationException(message));
                }
            }
            AttributeValue::N(n) => {
                layer.check_number(n)?;
            }
            AttributeValue::NS(set) => {
                for n in set {
                    layer.check_number(n)?;
                }
                if let Some(message) = crate::validation::duplicate_set_message(av, layer) {
                    return Err(DynoxideError::ValidationException(message));
                }
            }
            _ => {}
        }
    }

    Ok(parsed)
}

/// Validate ESK count and index key types (stages 1 and 2 of ESK validation).
///
/// Stage 1: Count check - error uses `count_mismatch_msg`.
/// Stage 2: Index key type check (if index) - missing attr returns
/// "The provided starting key is invalid", wrong type returns
/// "The provided key element does not match the schema".
///
/// Call `validate_esk_table_keys` separately afterward.
pub fn validate_esk_count_and_index_keys(
    esk: &HashMap<String, AttributeValue>,
    meta: &TableMetadata,
    index_name: Option<&str>,
    count_mismatch_msg: &str,
    name_index_on_type_mismatch: bool,
) -> Result<()> {
    let table_key_schema: Vec<KeySchemaElement> = serde_json::from_str(&meta.key_schema)
        .map_err(|e| DynoxideError::InternalServerError(format!("Bad key schema JSON: {e}")))?;
    let attr_defs: Vec<AttributeDefinition> = serde_json::from_str(&meta.attribute_definitions)
        .map_err(|e| {
            DynoxideError::InternalServerError(format!("Bad attribute definitions JSON: {e}"))
        })?;

    // Build expected key name list: table keys + index keys (deduplicated)
    let mut expected_names: Vec<String> = table_key_schema
        .iter()
        .map(|k| k.attribute_name.clone())
        .collect();

    let index_key_schema = if let Some(idx) = index_name {
        get_index_key_schema(meta, idx)?
    } else {
        Vec::new()
    };

    for k in &index_key_schema {
        if !expected_names.contains(&k.attribute_name) {
            expected_names.push(k.attribute_name.clone());
        }
    }

    // A Scan on the newer validation layer checks every starting key attribute
    // against the attribute definitions ahead of the count, and on a table
    // with indexes reports a mismatch as an index key's, naming the index
    // asked for or else the first the table has (captured eu-west-2 and
    // eu-central-1, 20 October 2026). A table with no index answers in the
    // short form from the table key check.
    if name_index_on_type_mismatch {
        let index = match index_name {
            Some(index) => Some(index.to_string()),
            None => super::gsi::parse_gsi_defs(meta)?
                .into_iter()
                .chain(super::lsi::parse_lsi_defs(meta)?)
                .next()
                .map(|def| def.index_name),
        };
        if let Some(index) = index {
            for def in &attr_defs {
                if let Some(val) = esk.get(&def.attribute_name)
                    && !attr_value_matches_scalar_type(val, &def.attribute_type)
                {
                    return Err(DynoxideError::ValidationException(format!(
                        "One or more parameter values were invalid: Type mismatch for Index \
                         Key {} Expected: {:?} Actual: {} IndexName: {index}",
                        def.attribute_name,
                        def.attribute_type,
                        val.type_name()
                    )));
                }
            }
        }
    }

    // Stage 1: count check
    if esk.len() != expected_names.len() {
        return Err(DynoxideError::ValidationException(
            count_mismatch_msg.to_string(),
        ));
    }

    // Stage 2: index key check (only for index queries/scans)
    if index_name.is_some() {
        for key_elem in &index_key_schema {
            let attr = &key_elem.attribute_name;
            let val = match esk.get(attr) {
                Some(v) => v,
                None => {
                    return Err(DynoxideError::ValidationException(
                        "The provided starting key is invalid".to_string(),
                    ));
                }
            };
            if let Some(def) = attr_defs.iter().find(|d| d.attribute_name == *attr)
                && !attr_value_matches_scalar_type(val, &def.attribute_type)
            {
                return Err(DynoxideError::ValidationException(
                    KEY_SCHEMA_MISMATCH.to_string(),
                ));
            }
        }
    }

    Ok(())
}

/// Validate ESK table key types (stage 3 of ESK validation).
///
/// Extracts the table key attributes from the ESK and validates their count
/// and types. Errors are prefixed with "The provided starting key is invalid: ".
pub fn validate_esk_table_keys(
    esk: &HashMap<String, AttributeValue>,
    meta: &TableMetadata,
) -> Result<()> {
    let table_key_schema: Vec<KeySchemaElement> = serde_json::from_str(&meta.key_schema)
        .map_err(|e| DynoxideError::InternalServerError(format!("Bad key schema JSON: {e}")))?;
    let attr_defs: Vec<AttributeDefinition> = serde_json::from_str(&meta.attribute_definitions)
        .map_err(|e| {
            DynoxideError::InternalServerError(format!("Bad attribute definitions JSON: {e}"))
        })?;

    let table_key_count = table_key_schema.len();
    let mut table_key_subset: HashMap<String, &AttributeValue> = HashMap::new();
    for key_elem in &table_key_schema {
        if let Some(v) = esk.get(&key_elem.attribute_name) {
            table_key_subset.insert(key_elem.attribute_name.clone(), v);
        }
    }

    // Check count of table key subset
    if table_key_subset.len() != table_key_count {
        return Err(DynoxideError::ValidationException(
            "The provided starting key is invalid: \
             The provided key element does not match the schema"
                .to_string(),
        ));
    }

    // Check types of table key attributes
    for key_elem in &table_key_schema {
        if let Some(val) = table_key_subset.get(&key_elem.attribute_name)
            && let Some(def) = attr_defs
                .iter()
                .find(|d| d.attribute_name == key_elem.attribute_name)
            && !attr_value_matches_scalar_type(val, &def.attribute_type)
        {
            return Err(DynoxideError::ValidationException(
                "The provided starting key is invalid: \
                         The provided key element does not match the schema"
                    .to_string(),
            ));
        }
    }

    Ok(())
}

/// Get the key schema elements for a GSI or LSI by index name.
fn get_index_key_schema(meta: &TableMetadata, index_name: &str) -> Result<Vec<KeySchemaElement>> {
    // Check LSIs first
    if let Some(ref lsi_json) = meta.lsi_definitions
        && let Ok(lsis) = serde_json::from_str::<Vec<crate::types::LocalSecondaryIndex>>(lsi_json)
    {
        for lsi in &lsis {
            if lsi.index_name == index_name {
                return Ok(lsi.key_schema.clone());
            }
        }
    }
    // Check GSIs
    if let Some(ref gsi_json) = meta.gsi_definitions
        && let Ok(gsis) = serde_json::from_str::<Vec<crate::types::GlobalSecondaryIndex>>(gsi_json)
    {
        for gsi in &gsis {
            if gsi.index_name == index_name {
                return Ok(gsi.key_schema.clone());
            }
        }
    }
    // Index not found: the caller should already have validated this
    Ok(Vec::new())
}

/// Check whether an `AttributeValue` matches a `ScalarAttributeType`.
pub(crate) fn attr_value_matches_scalar_type(
    val: &AttributeValue,
    expected: &ScalarAttributeType,
) -> bool {
    matches!(
        (val, expected),
        (AttributeValue::S(_), ScalarAttributeType::S)
            | (AttributeValue::N(_), ScalarAttributeType::N)
            | (AttributeValue::B(_), ScalarAttributeType::B)
    )
}

/// DynamoDB's refusal of a legacy condition's `ComparisonOperator` that isn't
/// one of its own. Operators are case-sensitive, so `eq` is refused too.
/// Captured on ScanFilter and QueryFilter in eu-west-2, ap-southeast-2 and
/// eu-central-1 (2026-10-10), and on Expected in eu-west-2 and us-east-1.
/// us-east-1 answers a ScanFilter's with the member's enum constraint instead,
/// `1 validation error detected: Value 'FOO' at
/// 'scanFilter.a.member.comparisonOperator' failed to satisfy constraint:
/// Member must satisfy enum value set: [IN, NULL, BETWEEN, ...]`; the majority
/// is followed.
pub(crate) const INVALID_COMPARISON_OPERATOR: &str =
    "One or more parameter values were invalid: Invalid comparison operator";

/// The member error for every condition in a legacy `QueryFilter`,
/// `ScanFilter` or `KeyConditions` map with no `ComparisonOperator`, or a
/// JSON null one, under `member` (`scanFilter`, `queryFilter`,
/// `keyConditions`): `Value null at 'scanFilter.a.member.comparisonOperator'
/// failed to satisfy constraint: Member must not be null` (ScanFilter captured
/// in four regions, 2026-10-10; the other two inferred). An operator of
/// another JSON type is left to the request's reader, which refuses it.
pub(crate) fn missing_comparison_operators(
    conditions: Option<&serde_json::Value>,
    member: &str,
) -> Vec<String> {
    let Some(conditions) = conditions.and_then(|v| v.as_object()) else {
        return Vec::new();
    };
    conditions
        .iter()
        .filter(|(_, condition)| {
            condition.as_object().is_some_and(|condition| {
                condition
                    .get("ComparisonOperator")
                    .is_none_or(serde_json::Value::is_null)
            })
        })
        .map(|(name, _)| {
            format!(
                "Value null at '{member}.{name}.member.comparisonOperator' failed to satisfy \
                 constraint: Member must not be null"
            )
        })
        .collect()
}

/// Validate argument counts and type compatibility for each `ComparisonOperator`
/// in a raw `QueryFilter`, `ScanFilter`, or `KeyConditions` JSON map, named by
/// `member` as its errors name it (`scanFilter`, `queryFilter`,
/// `keyConditions`).
///
/// A missing operator is a member error the request's reader reports with the
/// request's others; it is refused here too for a request built in code. An
/// operator DynamoDB doesn't have is refused, never skipped: skipping it ran
/// the read without that condition.
///
/// DynamoDB validates these BEFORE ExclusiveStartKey and expression syntax.
pub fn validate_filter_condition_args(
    value: Option<&serde_json::Value>,
    member: &str,
) -> Result<()> {
    if let Some(message) =
        crate::validation::format_validation_errors(&missing_comparison_operators(value, member))
    {
        return Err(DynoxideError::ValidationException(message));
    }
    let val = match value {
        Some(v) if v.is_object() => v,
        _ => return Ok(()),
    };

    let obj = val.as_object().unwrap();
    for (_attr_name, cond_val) in obj {
        let cond_obj = match cond_val.as_object() {
            Some(o) => o,
            None => continue,
        };

        // Not a string: the request's reader refuses it.
        let comp_op = match cond_obj.get("ComparisonOperator").and_then(|v| v.as_str()) {
            Some(op) => op,
            None => continue,
        };

        let avl = cond_obj
            .get("AttributeValueList")
            .and_then(|v| v.as_array());
        let avl_len = avl.map_or(0, |a| a.len());

        // Check argument count
        let (min, max) = match comp_op {
            "NULL" | "NOT_NULL" => (0, 0),
            "EQ" | "NE" | "LE" | "LT" | "GE" | "GT" | "CONTAINS" | "NOT_CONTAINS"
            | "BEGINS_WITH" => (1, 1),
            "BETWEEN" => (2, 2),
            "IN" => (1, usize::MAX),
            _ => {
                return Err(DynoxideError::ValidationException(
                    INVALID_COMPARISON_OPERATOR.to_string(),
                ));
            }
        };

        if avl_len < min || avl_len > max {
            return Err(DynoxideError::ValidationException(format!(
                "One or more parameter values were invalid: Invalid number of argument(s) for the {} ComparisonOperator",
                comp_op
            )));
        }

        // Type compatibility validation. IN checks every value in its list,
        // naming the first whose type it can't take (captured eu-west-2 and
        // us-east-1, 2026-10-10); the other operators check their first.
        if let Some(arr) = avl
            && !arr.is_empty()
        {
            let checked = if comp_op == "IN" { &arr[..] } else { &arr[..1] };
            for value in checked {
                if let Some(type_name) = attr_value_type_name_from_json(value) {
                    validate_comparison_type_compat(comp_op, type_name)?;
                }
            }
        }
    }

    Ok(())
}

/// Extract the DynamoDB type name (S, N, B, BOOL, NULL, SS, NS, BS, M, L)
/// from a raw JSON AttributeValue object. A member set to JSON null counts as
/// absent, as it does when the value is read.
fn attr_value_type_name_from_json(val: &serde_json::Value) -> Option<&str> {
    val.as_object().and_then(|obj| {
        ["S", "N", "B", "BOOL", "NULL", "SS", "NS", "BS", "M", "L"]
            .into_iter()
            .find(|key| obj.get(*key).is_some_and(|member| !member.is_null()))
    })
}

/// Validate that a ComparisonOperator is compatible with the given AttributeValue type.
fn validate_comparison_type_compat(comp_op: &str, type_name: &str) -> Result<()> {
    let valid = match comp_op {
        "LT" | "LE" | "GT" | "GE" | "IN" => matches!(type_name, "S" | "N" | "B"),
        "BETWEEN" => matches!(type_name, "S" | "N" | "B"),
        "BEGINS_WITH" => matches!(type_name, "S" | "B"),
        "CONTAINS" | "NOT_CONTAINS" => matches!(type_name, "S" | "N" | "B" | "BOOL" | "NULL"),
        // EQ, NE, NULL, NOT_NULL accept all types
        _ => true,
    };

    if !valid {
        return Err(DynoxideError::ValidationException(format!(
            "One or more parameter values were invalid: ComparisonOperator {} is not valid for {} AttributeValue type",
            comp_op, type_name
        )));
    }

    Ok(())
}

/// Validate the attribute values inside a raw `QueryFilter`, `ScanFilter`, or
/// `KeyConditions` JSON value *before* converting to expressions.
///
/// This catches empty AttributeValues, invalid numbers, duplicate sets, etc.
/// inside the filter condition's `AttributeValueList`, matching DynamoDB's
/// validation order (filters are validated before ExclusiveStartKey).
pub fn validate_filter_conditions_raw(
    value: Option<&serde_json::Value>,
    _param_name: &str,

    layer: crate::validation::ValueLayer,
) -> Result<()> {
    let val = match value {
        Some(v) if v.is_object() => v,
        _ => return Ok(()),
    };

    let obj = val.as_object().unwrap();
    // A KeyConditions, QueryFilter or ScanFilter entry given as null is
    // refused before the table is looked up (captured eu-west-2 and
    // us-east-1, 2026-11-11).
    if let Some(name) = obj
        .iter()
        .find_map(|(name, condition)| condition.is_null().then_some(name))
    {
        return Err(DynoxideError::ValidationException(format!(
            "The filter condition for an attribute cannot be null: {name}"
        )));
    }
    for (_attr_name, cond_val) in obj {
        let cond_obj = match cond_val.as_object() {
            Some(o) => o,
            None => continue,
        };

        // Validate AttributeValueList entries
        if let Some(avl) = cond_obj.get("AttributeValueList")
            && let Some(arr) = avl.as_array()
        {
            for av_val in arr {
                // Try to deserialize each AttributeValue to trigger validation
                match crate::types::with_value_layer(layer, || {
                    serde_json::from_value::<AttributeValue>(av_val.clone())
                }) {
                    // A value that doesn't read is refused, never skipped:
                    // skipping it dropped the condition and ran the read
                    // without it.
                    Err(e) => return Err(legacy_value_refusal(&e.to_string(), av_val, layer)),
                    Ok(av) => {
                        // Validate parsed value (NULL:false, empty sets, duplicates, numbers)
                        validate_filter_attribute_value(&av, layer)?;
                    }
                }
            }
        }
    }

    Ok(())
}

/// The error a value in a legacy condition that doesn't read is refused with,
/// bare, as DynamoDB refuses it in a QueryFilter, ScanFilter or KeyConditions:
/// a BOOL or NULL that doesn't read as a boolean fails the whole request as
/// malformed, and a NULL that reads as false is refused ahead of the
/// condition's operator checks (captured eu-west-2 and us-east-1, 2026-10-10).
/// Anything else is classified as the request body's own values are.
fn legacy_value_refusal(
    msg: &str,
    value: &serde_json::Value,
    layer: crate::validation::ValueLayer,
) -> DynoxideError {
    use crate::serde_errors::{EMPTY_VALUE, MORE_THAN_ONE_TYPE, ValueRefusal, value_refusal};
    if let Some(error) = crate::serde_errors::marked_serialization_error(msg) {
        return error;
    }
    let refusal = |message: &str| DynoxideError::ValidationException(message.to_string());
    match value_refusal(msg) {
        ValueRefusal::Empty => refusal(EMPTY_VALUE),
        ValueRefusal::MoreThanOneType => refusal(MORE_THAN_ONE_TYPE),
        ValueRefusal::Null(inner)
        | ValueRefusal::EmptySet(inner)
        | ValueRefusal::Number(inner)
        | ValueRefusal::ParsedNull(inner)
        | ValueRefusal::RequestNull(inner) => refusal(inner),
        ValueRefusal::Other => match crate::types::with_value_layer(layer, || {
            crate::serde_errors::deserialize::<AttributeValue>(&value.to_string())
        }) {
            Err(DynoxideError::EnvelopedValidation(message)) => {
                DynoxideError::ValidationException(message)
            }
            Err(error) => error,
            Ok(_) => refusal(crate::serde_errors::clean_serde_message(msg)),
        },
    }
}

/// Read a legacy condition map (`QueryFilter`, `ScanFilter`, `KeyConditions`)
/// into its conditions, refusing one that doesn't read in the words the
/// request body's own errors take. It is never dropped: dropping it ran the
/// read with no condition at all.
pub(crate) fn read_legacy_conditions<T: serde::de::DeserializeOwned>(
    conditions: &serde_json::Value,
    layer: crate::validation::ValueLayer,
) -> Result<T> {
    crate::types::with_value_layer(layer, || {
        crate::serde_errors::deserialize::<T>(&conditions.to_string())
    })
    .map_err(|e| match e {
        DynoxideError::EnvelopedValidation(message) => DynoxideError::ValidationException(message),
        other => other,
    })
}

/// Validate a single attribute value inside a filter condition (QueryFilter,
/// ScanFilter, KeyConditions). Error messages use the
/// "One or more parameter values were invalid: " prefix.
fn validate_filter_attribute_value(
    value: &AttributeValue,
    layer: crate::validation::ValueLayer,
) -> Result<()> {
    match value {
        AttributeValue::NULL(b) if !b => Err(DynoxideError::ValidationException(
            crate::serde_errors::NULL_NOT_TRUE.to_string(),
        )),
        AttributeValue::SS(set) if set.is_empty() => Err(DynoxideError::ValidationException(
            "One or more parameter values were invalid: An string set  may not be empty"
                .to_string(),
        )),
        AttributeValue::NS(set) if set.is_empty() => Err(DynoxideError::ValidationException(
            "One or more parameter values were invalid: An number set  may not be empty"
                .to_string(),
        )),
        AttributeValue::BS(set) if set.is_empty() => Err(DynoxideError::ValidationException(
            "One or more parameter values were invalid: Binary sets should not be empty"
                .to_string(),
        )),
        AttributeValue::SS(_) | AttributeValue::BS(_) => {
            match crate::validation::duplicate_set_message(value, layer) {
                Some(message) => Err(DynoxideError::ValidationException(message)),
                None => Ok(()),
            }
        }
        AttributeValue::N(n) => layer.check_number(n),
        AttributeValue::NS(set) => {
            for n in set {
                layer.check_number(n)?;
            }
            match crate::validation::duplicate_set_message(value, layer) {
                Some(message) => Err(DynoxideError::ValidationException(message)),
                None => Ok(()),
            }
        }
        _ => Ok(()),
    }
}

/// An integer member as DynamoDB reads it: a 32-bit signed integer that
/// saturates at either end, truncating a fraction. A value that saturated, was
/// written with a fraction or exponent, or was a token JSON doesn't allow (see
/// `number_tokens::read_integer`) is flagged, because the member is
/// then checked by the older layer, which reports the value as read (captured
/// eu-west-2 and eu-central-1, 20 October 2026). `0.0` is flagged though it
/// loses nothing: Query reports it as read, as it does `0.5` (captured
/// eu-west-2 and us-east-1, 6 November 2026).
#[derive(Debug, Clone, Copy)]
pub(crate) struct Int32 {
    pub(crate) value: i64,
    pub(crate) coerced: bool,
}

pub(crate) fn deserialize_int32<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<Int32>, D::Error> {
    use serde::de::Error as _;
    // Read as text first: serde_json refuses a number past f64's range, such
    // as `1e400`, which DynamoDB reads and saturates (captured eu-west-2 and
    // us-east-1, 6 November 2026).
    let Some(raw) = <Option<Box<serde_json::value::RawValue>> as serde::Deserialize>::deserialize(
        deserializer,
    )?
    else {
        return Ok(None);
    };
    // A malformed token is read by DynamoDB's integer rule or refused as
    // `Bad number format` (see `number_tokens::integer_text`).
    let crate::number_tokens::Integer {
        value: wide,
        lenient,
    } = match crate::number_tokens::read_integer(raw.get()) {
        Ok(integer) => integer,
        Err(crate::number_tokens::IntegerFault::BadNumber) => {
            return Err(crate::number_tokens::bad_number());
        }
        // Anything other than a number keeps serde's own wording, which
        // the caller maps as it did when the member was read as a number.
        Err(crate::number_tokens::IntegerFault::NotANumber(e)) => {
            return Err(D::Error::custom(e));
        }
    };
    let clamped = wide.clamp(i128::from(i32::MIN), i128::from(i32::MAX));
    Ok(Some(Int32 {
        value: clamped as i64,
        coerced: lenient || clamped != wide,
    }))
}

/// Select against the projection members and the index, as Query and Scan
/// both check it on the newer validation layer, in the
/// `1 validation error detected:` envelope: `SPECIFIC_ATTRIBUTES` needs
/// `AttributesToGet` or `ProjectionExpression`, any other value refuses both,
/// and `ALL_PROJECTED_ATTRIBUTES` needs an index (captured eu-west-2,
/// eu-central-1 and us-east-1 for Query, eu-west-2 and eu-central-1 for Scan,
/// 20 October 2026). The message keeps "Querying" on a Scan too.
pub(crate) fn select_projection_rejection(
    select: Option<&str>,
    attributes_to_get: bool,
    projection_expression: bool,
    index: bool,
) -> Option<String> {
    let select = select?;
    let projected = if attributes_to_get {
        Some("AttributesToGet")
    } else if projection_expression {
        Some("ProjectionExpression")
    } else {
        None
    };
    let msg = match (select, projected) {
        ("SPECIFIC_ATTRIBUTES", None) => "Must specify the AttributesToGet or \
             ProjectionExpression when choosing to get SPECIFIC_ATTRIBUTES"
            .to_string(),
        ("SPECIFIC_ATTRIBUTES", Some(_)) => return None,
        (select, Some(member)) => {
            // COUNT is phrased "only the Count"; other values use the literal.
            let target = if select == "COUNT" {
                "only the Count"
            } else {
                select
            };
            format!("Cannot specify the {member} when choosing to get {target}")
        }
        ("ALL_PROJECTED_ATTRIBUTES", None) if !index => {
            "ALL_PROJECTED_ATTRIBUTES can be used only when Querying using an IndexName".to_string()
        }
        (_, None) => return None,
    };
    Some(crate::validation::envelope_message(&msg))
}

/// A batch request's `RequestItems` as read: each table's entry in the order
/// it was written. A table written twice fails the read as a malformed
/// request once the whole map has been read. A body read from text has had
/// its answer decided before it gets here, where a fault that stops the read
/// can't be weighed against a repeat written later (see
/// `serialization_checks`); this refusal covers a body decoded any other way.
pub(crate) struct WrittenTables<V>(pub(crate) Vec<(String, V)>);

impl<V> WrittenTables<V> {
    /// The table names in the order DynamoDB walks the map for its null
    /// members: a Java hash map sized to its entries, names sharing a bucket
    /// in written order (two, three and eleven tables with no `Keys`, two of
    /// them with names of the same hash written in both orders, captured
    /// eu-west-2 and us-east-1, 11 and 13 November 2026).
    pub(crate) fn walk_order(&self) -> Vec<(&str, &V)> {
        let names: Vec<&str> = self.0.iter().map(|(name, _)| name.as_str()).collect();
        let entries: HashMap<&str, &V> = self
            .0
            .iter()
            .map(|(name, entry)| (name.as_str(), entry))
            .collect();
        crate::validation::java_hash_order(&names, true)
            .into_iter()
            .map(|name| (name, entries[name]))
            .collect()
    }
}

/// Table names in the order eu-west-2 lists a batch request's per-table
/// length faults: each name's `RequestItems.<name>` path in the buckets of a
/// default Java hash table (sixteen buckets, doubling once more than three
/// quarters full), names sharing a bucket in order of name. This fits every
/// captured request of two and three tables, two with names of the same hash
/// written in both orders (eu-west-2, 13 November 2026). With eleven and
/// twelve tables eu-west-2 listed them in no order this or any other rule
/// found reproduces, and us-east-1 in another, so the order is pinned only
/// for a few tables.
pub(crate) fn length_fault_order<'a>(names: impl Iterator<Item = &'a str>) -> Vec<&'a str> {
    let mut names: Vec<&str> = names.collect();
    names.sort_unstable();
    let paths: Vec<String> = names
        .iter()
        .map(|name| format!("RequestItems.{name}"))
        .collect();
    let path_refs: Vec<&str> = paths.iter().map(String::as_str).collect();
    let by_path: HashMap<&str, &str> = path_refs
        .iter()
        .copied()
        .zip(names.iter().copied())
        .collect();
    crate::validation::java_hash_order(&path_refs, false)
        .into_iter()
        .map(|path| by_path[path])
        .collect()
}

impl<'de, V: serde::Deserialize<'de>> serde::Deserialize<'de> for WrittenTables<V> {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        struct Tables<V>(std::marker::PhantomData<V>);

        impl<'de, V: serde::Deserialize<'de>> serde::de::Visitor<'de> for Tables<V> {
            type Value = WrittenTables<V>;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                // The wording a `HashMap` gives, which `serde_errors` maps.
                f.write_str("a map")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<WrittenTables<V>, A::Error> {
                // DynamoDB reads the whole map before it refuses a repeated
                // name, so every entry is read, both copies included
                // (captured eu-west-2 and us-east-1, 13 November 2026).
                let mut tables: Vec<(String, V)> = Vec::new();
                let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
                let mut repeated = false;
                while let Some((name, entry)) = map.next_entry::<String, V>()? {
                    if seen.insert(name.clone()) {
                        tables.push((name, entry));
                    } else {
                        repeated = true;
                    }
                }
                if repeated {
                    return Err(serde::de::Error::custom(format!(
                        "{}{}",
                        crate::serde_errors::SERIALIZATION_MARKER,
                        crate::types::DUPLICATE_MEMBER
                    )));
                }
                Ok(WrittenTables(tables))
            }
        }

        deserializer.deserialize_map(Tables(std::marker::PhantomData))
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_commit_or_rollback_that_found_no_transaction_is_told_apart() {
        use crate::storage_backend::BackendError;
        let found_none =
            |message: &str| super::found_no_transaction(&BackendError::Other(message.to_string()));
        // As the native backend and the wasm one pass SQLite's message on.
        assert!(found_none("cannot rollback - no transaction is active"));
        assert!(found_none(
            "sqlite-wasm: SQLITE_ERROR: sqlite3 result code 1: cannot rollback - no transaction is active"
        ));
        assert!(found_none("cannot commit - no transaction is active"));
        assert!(!found_none("disk I/O error"));
        assert!(!super::found_no_transaction(&BackendError::Locked));
    }

    /// SQLite ends a transaction itself after some errors (a full disk, an
    /// I/O error). A write that carries on regardless reaches a commit with no
    /// transaction to commit, and says so rather than passing on SQLite's
    /// bare commit error.
    #[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
    #[test]
    fn a_commit_sqlite_had_already_ended_is_named() {
        let storage = crate::storage::Storage::memory().unwrap();
        storage
            .conn()
            .execute_batch("CREATE TABLE w (x TEXT)")
            .unwrap();
        let result = pollster::block_on(super::with_write_transaction(&storage, async {
            let conn = storage.conn();
            conn.execute_batch(
                "INSERT INTO w VALUES ('before'); ROLLBACK; INSERT INTO w VALUES ('after');",
            )
            .unwrap();
            Ok(())
        }));
        match result {
            Err(crate::DynoxideError::InternalServerError(message)) => assert_eq!(
                message,
                "the write was not committed: SQLite ended its transaction after an earlier \
                 error, so what ran before that error was rolled back, and anything run after \
                 it was applied on its own"
            ),
            other => panic!("expected the ended-transaction error, got {other:?}"),
        }
        let rows: Vec<String> = {
            let mut stmt = storage.conn().prepare("SELECT x FROM w").unwrap();
            stmt.query_map([], |r| r.get(0))
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap()
        };
        // The statement after the transaction ended ran on its own.
        assert_eq!(rows, ["after"]);
    }

    #[test]
    fn size_estimate_range_is_whole_gigabytes_around_the_size() {
        const GB: i64 = 1024 * 1024 * 1024;
        assert_eq!(super::size_estimate_range_gb(0), vec![0.0, 1.0]);
        assert_eq!(super::size_estimate_range_gb(1_000), vec![0.0, 1.0]);
        assert_eq!(super::size_estimate_range_gb(GB - 1), vec![0.0, 1.0]);
        assert_eq!(super::size_estimate_range_gb(GB), vec![1.0, 2.0]);
        assert_eq!(super::size_estimate_range_gb(GB * 3 / 2), vec![1.0, 2.0]);
        assert_eq!(super::size_estimate_range_gb(10 * GB), vec![10.0, 11.0]);
    }

    /// A legacy `Expected` that doesn't read as conditions is refused in
    /// DynamoDB's words in every build, a library-only one included: the
    /// classification no longer depends on the server features.
    #[test]
    fn an_unreadable_expected_is_refused_in_dynamodbs_words() {
        let err = super::read_expected(&serde_json::json!({"guard": {"Value": {}}})).unwrap_err();
        match err {
            crate::DynoxideError::ValidationException(message) => assert_eq!(
                message,
                "Supplied AttributeValue is empty, must contain exactly one of the supported datatypes"
            ),
            other => panic!("expected a ValidationException, got {other:?}"),
        }
    }

    /// A database written by a release that did not count local secondary
    /// index entries can hold an item that is over 400KB with them. Such an
    /// item can be deleted, taken out of the index or shrunk until it fits,
    /// and any other write to it is refused. Not captured: DynamoDB has never
    /// stored such an item.
    #[cfg(any(feature = "native-sqlite", feature = "_has-encryption"))]
    #[test]
    fn an_item_stored_over_the_limit_with_its_index_entry_can_only_shrink_or_go() {
        use crate::actions::{create_table, delete_item, put_item, update_item};
        use crate::storage_backend::StorageBackend;
        use serde_json::{Value, json};

        const PUT_REFUSAL: &str = "Item size has exceeded the maximum allowed size";
        const UPDATE_REFUSAL: &str = "Item size to update has exceeded the maximum allowed size";
        fn from<T: serde::de::DeserializeOwned>(value: Value) -> T {
            serde_json::from_value(value).unwrap()
        }
        let item = json!({
            "pk": {"S": "p"}, "sk": {"N": "1"}, "li": {"S": "idx"},
            "keep": {"S": "k"}, "data": {"S": "x".repeat(300_000)}
        });
        // The table, holding the item as the earlier release stored it: the
        // row written without the check.
        let stored_by_an_earlier_release = || {
            let storage = crate::storage::Storage::memory().unwrap();
            let create = from(json!({
                "TableName": "Earlier",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "sk", "KeyType": "RANGE"}
                ],
                "AttributeDefinitions": [
                    {"AttributeName": "pk", "AttributeType": "S"},
                    {"AttributeName": "sk", "AttributeType": "N"},
                    {"AttributeName": "li", "AttributeType": "S"}
                ],
                "LocalSecondaryIndexes": [{
                    "IndexName": "lsi1",
                    "KeySchema": [
                        {"AttributeName": "pk", "KeyType": "HASH"},
                        {"AttributeName": "li", "KeyType": "RANGE"}
                    ],
                    "Projection": {"ProjectionType": "ALL"}
                }],
                "BillingMode": "PAY_PER_REQUEST"
            }));
            pollster::block_on(create_table::execute(&storage, create)).unwrap();
            let meta = pollster::block_on(super::require_table(&storage, "Earlier")).unwrap();
            let key_schema = super::parse_key_schema(&meta).unwrap();
            let typed: crate::types::Item = from(item.clone());
            let (pk, sk) = super::extract_key_strings(&typed, &key_schema).unwrap();
            pollster::block_on(StorageBackend::put_item(
                &storage,
                meta.data_table(),
                &pk,
                &sk,
                &item.to_string(),
                crate::types::item_size(&typed),
            ))
            .unwrap();
            storage
        };
        let key = json!({"pk": {"S": "p"}, "sk": {"N": "1"}});
        let update = |storage: &crate::storage::Storage, rest: Value| {
            let mut request = json!({"TableName": "Earlier", "Key": key});
            for (name, value) in rest.as_object().unwrap() {
                request[name] = value.clone();
            }
            pollster::block_on(update_item::execute(storage, from(request)))
                .map(|_| ())
                .map_err(|e| e.to_string())
        };
        let shrink_to = |bytes: usize| {
            json!({
                "UpdateExpression": "SET #d = :v",
                "ExpressionAttributeNames": {"#d": "data"},
                "ExpressionAttributeValues": {":v": {"S": "y".repeat(bytes)}}
            })
        };

        let storage = stored_by_an_earlier_release();
        let refused = [
            json!({
                "UpdateExpression": "SET extra = :v",
                "ExpressionAttributeValues": {":v": {"S": "e"}}
            }),
            json!({"UpdateExpression": "REMOVE keep"}),
            json!({
                "UpdateExpression": "ADD hits :one",
                "ExpressionAttributeValues": {":one": {"N": "1"}}
            }),
            // Smaller, and still over the limit with its entry.
            shrink_to(250_000),
        ];
        for request in refused {
            assert_eq!(
                update(&storage, request.clone()).unwrap_err(),
                UPDATE_REFUSAL,
                "{}",
                request["UpdateExpression"]
            );
        }
        let put = pollster::block_on(put_item::execute(
            &storage,
            from(json!({"TableName": "Earlier", "Item": item})),
        ));
        assert_eq!(put.unwrap_err().to_string(), PUT_REFUSAL);

        // Shrunk until it fits beside its entry, it is an item like any other.
        update(&storage, shrink_to(100_000)).unwrap();
        update(
            &storage,
            json!({
                "UpdateExpression": "SET extra = :v",
                "ExpressionAttributeValues": {":v": {"S": "e"}}
            }),
        )
        .unwrap();

        // Taken out of the index, it has no entry to count.
        let storage = stored_by_an_earlier_release();
        update(&storage, json!({"UpdateExpression": "REMOVE li"})).unwrap();
        update(&storage, json!({"UpdateExpression": "REMOVE keep"})).unwrap();

        let storage = stored_by_an_earlier_release();
        pollster::block_on(delete_item::execute(
            &storage,
            from(json!({"TableName": "Earlier", "Key": key})),
        ))
        .unwrap();
        let meta = pollster::block_on(super::require_table(&storage, "Earlier")).unwrap();
        let left =
            pollster::block_on(StorageBackend::count_items(&storage, meta.data_table())).unwrap();
        assert_eq!(left, 0);
    }
}
