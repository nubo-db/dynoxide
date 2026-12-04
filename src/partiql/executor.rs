//! PartiQL statement executor.
//!
//! Maps parsed PartiQL statements to internal DynamoDB operations.

use crate::actions::index_capacity::WriteCapacity;
use crate::errors::{DynoxideError, Result};
use crate::expressions::condition::compare_values;
use crate::expressions::key_condition::{
    ResolvedSortKeyCondition, SortKeyBound, sk_condition_groups_to_sql,
};
use crate::partiql::parser::{
    CompOp, Operand, OrderByTerm, ParseError, ParseFailure, PartiqlValue, Refused,
    ReturningVariant, Search, SetSign, SetTerm, SetValue, Statement, SumTerm, WhereClause,
    WhereCondition, WrittenClause,
};
use crate::partiql::{PathSegment, names_attribute, split_path_segments};
use crate::storage_backend::{DataTable, IndexKind, IndexTable, StorageBackend};
use crate::types::{AttributeValue, Item, ScalarAttributeType};
use std::collections::HashMap;
use std::sync::Arc;

/// One page of a statement's result.
///
/// Only a `SELECT` paginates. Every other statement returns the whole result
/// and no continuation token.
#[derive(Debug, Default)]
pub struct StatementPage {
    /// The rows this page carries: `Some` for a SELECT (possibly empty) and
    /// for an UPDATE or DELETE with a `RETURNING` clause (the deleted item or
    /// the requested projection), `None` for a write without one.
    pub items: Option<Vec<Item>>,
    /// Total item bytes touched. A batch or a transaction charges a `SELECT`
    /// on it, since each reads a single key and the per-branch charge of
    /// `read_units` comes to the same.
    pub size: usize,
    /// What a `SELECT` costs in strongly consistent read units, per sort-key
    /// branch for a keyed read of branches. 0 for a write.
    pub read_units: f64,
    /// What a write statement contributed to `ConsumedCapacity`: the images
    /// either side and the per-index units. `None` for a `SELECT`, which is
    /// charged `read_units` instead.
    pub capacity: Option<WriteCapacity>,
    /// Where to resume, when more rows matched than this page returned.
    pub next_token: Option<String>,
    /// The index a `SELECT` was served from. `None` for a base table read and
    /// for every write. Capacity lands on this index's arm rather than on the
    /// table's, which the caller cannot work out from the statement alone.
    pub read_index: Option<ReadIndex>,
    /// What an LSI reach-back cost on the base table, in read units, for the
    /// attributes the index does not project. Charged to the table arm, which is
    /// why an index read can report a non-zero one.
    ///
    /// Units rather than a row count, because each base read is charged on its
    /// own bytes at the request's consistency and the sizes are only known here.
    pub base_read_units: f64,
}

/// The index a `SELECT` was served from.
#[derive(Debug, Clone)]
pub struct ReadIndex {
    pub name: String,
    /// LSIs and GSIs land on different arms of `ConsumedCapacity`.
    pub is_lsi: bool,
}

/// The WHERE clause a statement carries, if any. `INSERT` never has one.
fn statement_where_clause(stmt: &Statement) -> Option<&WhereClause> {
    match stmt {
        Statement::Select { where_clause, .. }
        | Statement::Update { where_clause, .. }
        | Statement::Delete { where_clause, .. }
        | Statement::Exists { where_clause, .. } => where_clause.as_ref(),
        Statement::Insert { .. } => None,
    }
}

/// A key value as stored, or DynamoDB's refusal of a value that can't be a key:
/// `Key value must be of type S, N, or B. Key name: pk, Key type: M` (captured
/// eu-west-2, 2026-10-09, for a map; other types are named the same way).
fn key_string(value: &AttributeValue, key_name: &str) -> Result<String> {
    value.to_key_string().ok_or_else(|| {
        DynoxideError::ValidationException(format!(
            "Key value must be of type S, N, or B. Key name: {key_name}, Key type: {}",
            value.type_name()
        ))
    })
}

/// Why a key value can't be used, in DynamoDB's words (captured eu-west-2 and
/// us-east-1, 2026-10-09).
#[derive(Debug)]
pub(crate) enum KeyFault {
    /// A type no key can have: a map, a list, a boolean, null or a set.
    NotAKeyType(String),
    /// A key type, but not the one the table declares for this key.
    WrongType(String),
}

impl From<KeyFault> for DynoxideError {
    fn from(fault: KeyFault) -> Self {
        match fault {
            KeyFault::NotAKeyType(message) | KeyFault::WrongType(message) => {
                DynoxideError::ValidationException(message)
            }
        }
    }
}

/// A key value as stored, checked against the type declared for the key: one
/// no key can have is `Key value must be of type S, N, or B. Key name: pk, Key
/// type: M`, and one of another key type is `Key attribute's data type should
/// match its data type in table's schema: Key pk`. With no declared type to
/// hand, only the first is checked.
fn typed_key(
    value: &AttributeValue,
    key_name: &str,
    declared: Option<&ScalarAttributeType>,
) -> std::result::Result<String, KeyFault> {
    let Some(stored) = value.to_key_string() else {
        return Err(KeyFault::NotAKeyType(format!(
            "Key value must be of type S, N, or B. Key name: {key_name}, Key type: {}",
            value.type_name()
        )));
    };
    let matches = match declared {
        None => true,
        Some(ScalarAttributeType::S) => matches!(value, AttributeValue::S(_)),
        Some(ScalarAttributeType::N) => matches!(value, AttributeValue::N(_)),
        Some(ScalarAttributeType::B) => matches!(value, AttributeValue::B(_)),
    };
    if !matches {
        return Err(KeyFault::WrongType(format!(
            "Key attribute's data type should match its data type in table's schema: Key {key_name}"
        )));
    }
    Ok(stored)
}

/// The type `AttributeDefinitions` declares for an attribute.
fn declared_attribute_type(
    meta: &crate::storage::TableMetadata,
    attr: &str,
) -> Option<ScalarAttributeType> {
    let defs: Vec<crate::types::AttributeDefinition> =
        serde_json::from_str(&meta.attribute_definitions).ok()?;
    defs.into_iter()
        .find(|d| d.attribute_name == attr)
        .map(|d| d.attribute_type)
}

/// One condition a branch of a WHERE clause puts on a key attribute: what it
/// does and the values it names, resolved. `=` and `IN` are one kind, so
/// `pk = 1` and `pk IN [1]` are the same condition.
struct KeyCondition {
    op: &'static str,
    values: Vec<AttributeValue>,
}

impl PartialEq for KeyCondition {
    fn eq(&self, other: &Self) -> bool {
        self.op == other.op
            && if self.op == "=" {
                self.values.len() == other.values.len()
                    && self.values.iter().all(|v| other.values.contains(v))
            } else {
                self.values == other.values
            }
    }
}

/// The distinct conditions a branch puts on one key attribute, in the order
/// written; the same condition written twice counts once. A partition key is
/// read by `=` and `IN`, a sort key by those, the ordering comparisons,
/// `BETWEEN` and `begins_with`. `None` when a value can't be resolved, which is
/// reported elsewhere.
fn key_conditions(
    group: &[Arc<WhereCondition>],
    key: &str,
    sort_key: bool,
    parameters: &[AttributeValue],
) -> Option<Vec<KeyCondition>> {
    let resolve = |values: &[&PartiqlValue]| -> Option<Vec<AttributeValue>> {
        values
            .iter()
            .map(|v| resolve_value(v, parameters).ok())
            .collect()
    };
    let mut found: Vec<KeyCondition> = Vec::new();
    for cond in group {
        let (op, values): (&'static str, Vec<&PartiqlValue>) = match &**cond {
            WhereCondition::Comparison(c) if names_attribute(&c.path, key) => match c.op {
                CompOp::Eq => ("=", vec![&c.value]),
                CompOp::Lt if sort_key => ("<", vec![&c.value]),
                CompOp::Le if sort_key => ("<=", vec![&c.value]),
                CompOp::Gt if sort_key => (">", vec![&c.value]),
                CompOp::Ge if sort_key => (">=", vec![&c.value]),
                _ => continue,
            },
            WhereCondition::In(path, values) if names_attribute(path, key) => {
                ("=", values.iter().collect())
            }
            WhereCondition::Between(path, lo, hi) if sort_key && names_attribute(path, key) => {
                ("BETWEEN", vec![lo, hi])
            }
            WhereCondition::BeginsWith(path, prefix) if sort_key && names_attribute(path, key) => {
                ("begins_with", vec![prefix])
            }
            _ => continue,
        };
        let mut resolved = resolve(&values)?;
        if op == "=" {
            resolved = first_of_each(resolved, |value| {
                let mut key = Vec::new();
                encode_scalar(value, &mut key).then_some(key)
            });
        }
        found.push(KeyCondition {
            op,
            values: resolved,
        });
    }
    Some(first_of_each(found, |condition| {
        let mut encoded = Vec::with_capacity(condition.values.len());
        for value in &condition.values {
            let mut one = Vec::new();
            if !encode_scalar(value, &mut one) {
                return None;
            }
            encoded.push(one);
        }
        // An equality's values (an `IN` list) are a set, so the same list in
        // another order is the same condition; BETWEEN's two are not.
        if condition.op == "=" {
            encoded.sort_unstable();
        }
        let mut key = condition.op.as_bytes().to_vec();
        for one in encoded {
            key.extend_from_slice(&one);
        }
        Some(key)
    }))
}

/// Keep the first of each repeated item, in the order given. Items `key` can
/// encode are found through a hash set; any it can't (a non-scalar value,
/// which no key condition can use) are compared among themselves as before.
fn first_of_each<T: PartialEq>(
    items: impl IntoIterator<Item = T>,
    key: impl Fn(&T) -> Option<Vec<u8>>,
) -> Vec<T> {
    let mut seen = std::collections::HashSet::new();
    let mut out: Vec<T> = Vec::new();
    let mut unkeyed: Vec<usize> = Vec::new();
    for item in items {
        let fresh = match key(&item) {
            Some(k) => seen.insert(k),
            None => !unkeyed.iter().any(|&i| out[i] == item),
        };
        if fresh {
            if key(&item).is_none() {
                unkeyed.push(out.len());
            }
            out.push(item);
        }
    }
    out
}

/// Append an S, N or B value to `key` as a tag and its length-prefixed bytes,
/// so two encodings match exactly when the values are equal. A number is
/// encoded by value, as its stored key is, so `1` and `1.0` are one condition
/// and the same partition `pk_in_every_group` reads (captured eu-west-2 and
/// us-east-1, 2026-11-03: `pk = 1 AND pk = 1.0` reads that key on a number
/// key and is refused for its type on a string key). `false` for any other
/// type.
fn encode_scalar(value: &AttributeValue, key: &mut Vec<u8>) -> bool {
    let number;
    let (tag, bytes) = match value {
        AttributeValue::S(s) => (b'S', s.as_bytes()),
        AttributeValue::N(n) => {
            number = crate::types::normalize_number_for_sort(n);
            (b'N', number.as_bytes())
        }
        AttributeValue::B(b) => (b'B', b.as_slice()),
        _ => return false,
    };
    key.push(tag);
    key.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
    key.extend_from_slice(bytes);
    true
}

/// Refuse the filter DynamoDB refuses on a SELECT that reads one partition: a
/// `NOT` written over a condition on a key attribute of the read target, inside
/// a group with a branch naming no key attribute. A group is an OR, or an AND
/// under a `NOT`, which De Morgan makes an OR. Any `NOT` counts, two as much as
/// one, and so does a form spelt with one: `NOT IN`, `NOT BETWEEN`, `IS NOT
/// MISSING` or `IS NOT <type>`. `attribute_not_exists` and `<>` are not a
/// `NOT`. A `NOT` alone or under AND runs, as does a group whose branches all
/// name a key attribute. On an index the keys are the index's, so the table's
/// sort key is any other attribute there. A clause with no partition-key
/// equality beside the group is a scan, and runs (captured eu-west-2 and
/// us-east-1, 5 and 6 November 2026).
fn reject_negated_key_filters(
    where_clause: Option<&WhereClause>,
    read_pk: &str,
    read_sk: Option<&str>,
) -> Result<()> {
    let Some(wc) = where_clause else {
        return Ok(());
    };
    if !partition_key_given(wc, read_pk) {
        return Ok(());
    }
    // A filter on any part of a key attribute, `sk.x` too, is a filter on
    // the key, so the root attribute is what is compared.
    let key_named = |cond: &WhereCondition| {
        condition_paths(cond)
            .into_iter()
            .map(root_attribute)
            .find(|root| root == read_pk || Some(root.as_ref()) == read_sk)
            .map(|root| root.into_owned())
    };

    // The groups joined to the rest of the clause by AND: each OR, and each
    // AND under a `NOT`, with whether a `NOT` is written above it. Like the
    // other walks of a clause here, it keeps what is still to be read in a
    // list rather than in one call per level.
    fn groups(clause: &WrittenClause) -> Vec<(&[WrittenClause], bool)> {
        let mut out = Vec::new();
        // The clauses still to be read, the next one last.
        let mut todo = vec![(clause, false)];
        while let Some((clause, under_not)) = todo.pop() {
            match clause {
                WrittenClause::And(terms) if !under_not => {
                    todo.extend(terms.iter().rev().map(|term| (term, false)))
                }
                WrittenClause::And(branches) | WrittenClause::Or(branches) => {
                    out.push((branches.as_slice(), under_not))
                }
                WrittenClause::Not(inner) => todo.push((inner, true)),
                WrittenClause::Leaf(_) | WrittenClause::Operand(_) => {}
            }
        }
        out
    }
    // Each condition in a clause, with whether a `NOT` is written over it or
    // in it.
    fn leaves<'a>(
        clause: &'a WrittenClause,
        under_not: bool,
        out: &mut Vec<(&'a WhereCondition, bool)>,
    ) {
        let mut todo = vec![(clause, under_not)];
        while let Some((clause, under_not)) = todo.pop() {
            match clause {
                WrittenClause::Leaf(cond) => {
                    let spelt_with_not = matches!(
                        **cond,
                        WhereCondition::NotComparison(_)
                            | WhereCondition::NotBeginsWith(..)
                            | WhereCondition::NotBetween(..)
                            | WhereCondition::NotContains(..)
                            | WhereCondition::IsNotMissing(_)
                            | WhereCondition::IsNotType(..)
                            | WhereCondition::Not(_)
                    );
                    out.push((cond, under_not || spelt_with_not));
                }
                WrittenClause::And(terms) | WrittenClause::Or(terms) => {
                    todo.extend(terms.iter().rev().map(|term| (term, under_not)))
                }
                WrittenClause::Not(inner) => todo.push((inner, true)),
                // Only a clause refused before it runs holds one.
                WrittenClause::Operand(_) => {}
            }
        }
    }

    for (branches, negated) in groups(&wc.written) {
        let branch_leaves: Vec<Vec<(&WhereCondition, bool)>> = branches
            .iter()
            .map(|branch| {
                let mut out = Vec::new();
                leaves(branch, negated, &mut out);
                out
            })
            .collect();
        let has_non_key_branch = branch_leaves
            .iter()
            .any(|conds| conds.iter().all(|(cond, _)| key_named(cond).is_none()));
        if !has_non_key_branch {
            continue;
        }
        if let Some(key) = branch_leaves
            .iter()
            .flatten()
            .filter(|(_, negated)| *negated)
            .find_map(|(cond, _)| key_named(cond))
        {
            return Err(key_filter_refusal(&key));
        }
    }
    Ok(())
}

/// DynamoDB's refusal of a filter on a key attribute of the read target.
fn key_filter_refusal(key: &str) -> DynoxideError {
    DynoxideError::ValidationException(format!(
        "Filter Expression can only contain non-primary key attributes: Primary key \
         attribute: {key}"
    ))
}

/// Whether a SELECT is read by key: the clause gives the read target's
/// partition key by an equality, in either order (`pk = 'a'`, `'a' = pk`),
/// joined to the rest of the clause by AND alone. A key condition names the
/// key attribute itself, so the path is compared exactly here; the filter
/// checks compare a condition's root attribute instead, since a filter on
/// `sk.x` is a filter on the key.
fn partition_key_given(wc: &WhereClause, read_pk: &str) -> bool {
    wc.top_level_equalities
        .iter()
        .any(|c| names_attribute(&c.path, read_pk))
}

/// The conditions joined to the rest of a clause as written by AND alone,
/// outside any OR or NOT. Brackets leave no node, so they don't matter.
fn top_level_conditions(written: &WrittenClause) -> Vec<&Arc<WhereCondition>> {
    let mut out = Vec::new();
    // The clauses still to be read, the next one last.
    let mut todo = vec![written];
    while let Some(written) = todo.pop() {
        match written {
            WrittenClause::Leaf(condition) => out.push(condition),
            WrittenClause::And(terms) => todo.extend(terms.iter().rev()),
            WrittenClause::Or(_) | WrittenClause::Not(_) | WrittenClause::Operand(_) => {}
        }
    }
    out
}

/// Whether a read is planned on the partition key as the clause is written:
/// the conditions joined to the rest by AND alone name the partition key only
/// by `=` or `IN`, and those name one key condition between them, as
/// [`key_conditions`] counts them. `pk = 'a'`, `pk IN ['a']`, `pk IN ['a',
/// 'z']` and `pk = 'a' AND pk IN ['a']` are read by key. Two different key
/// conditions (`pk IN ['a'] AND pk IN ['z']`), any other condition on the
/// partition key (`pk <> 'z'`), or a key condition under a NOT, even two
/// (`NOT NOT pk = 'a'`), leave the read a scan with the clause as its filter
/// (captured eu-west-2, 12 November 2026). An equality with a path on the
/// other side names no key condition and leaves the plan as it is.
fn partition_key_read(wc: &WhereClause, read_pk: &str, parameters: &[AttributeValue]) -> bool {
    let mut keyed = Vec::new();
    for condition in top_level_conditions(&wc.written) {
        match &**condition {
            WhereCondition::Comparison(c) if names_attribute(&c.path, read_pk) => {
                if c.op != CompOp::Eq {
                    return false;
                }
                keyed.push(Arc::clone(condition));
            }
            WhereCondition::In(path, _) if names_attribute(path, read_pk) => {
                keyed.push(Arc::clone(condition));
            }
            WhereCondition::Compare(left, CompOp::Eq, right)
                if matches!((left, right), (Operand::Path(_), Operand::Path(_))) => {}
            other => {
                if condition_paths(other)
                    .into_iter()
                    .any(|path| names_attribute(path, read_pk))
                {
                    return false;
                }
            }
        }
    }
    key_conditions(&keyed, read_pk, false, parameters).is_some_and(|found| found.len() == 1)
}

/// Whether a read is planned on the partition key for the overlap check and
/// ORDER BY: as [`partition_key_read`] decides it when a condition joined to
/// the rest by AND alone names the partition key, and otherwise when an OR
/// outside any NOT names it, so `pk = 'a' OR pk = 'b'` is still read by key,
/// branch by branch. A partition key named only under a NOT leaves the read a
/// scan (captured eu-west-2, 12 November 2026: `NOT NOT pk = 'a' AND (sk = t
/// OR n = 5)` runs, and `NOT NOT pk = 'a' ORDER BY sk` is refused for having no
/// partition key condition).
fn read_planned_by_key(wc: &WhereClause, read_pk: &str, parameters: &[AttributeValue]) -> bool {
    fn names_key(written: &WrittenClause, read_pk: &str) -> bool {
        // The clauses still to be read, the next one last, with whether an
        // OR is written above each.
        let mut todo = vec![(written, false)];
        while let Some((written, in_or)) = todo.pop() {
            match written {
                WrittenClause::Leaf(condition) => {
                    if in_or
                        && condition_paths(condition)
                            .into_iter()
                            .any(|path| names_attribute(path, read_pk))
                    {
                        return true;
                    }
                }
                WrittenClause::And(terms) => todo.extend(terms.iter().rev().map(|t| (t, in_or))),
                WrittenClause::Or(terms) => todo.extend(terms.iter().rev().map(|t| (t, true))),
                WrittenClause::Not(_) | WrittenClause::Operand(_) => {}
            }
        }
        false
    }
    let at_top = top_level_conditions(&wc.written)
        .into_iter()
        .any(|condition| {
            condition_paths(condition)
                .into_iter()
                .any(|path| names_attribute(path, read_pk))
        });
    if at_top {
        partition_key_read(wc, read_pk, parameters)
    } else {
        names_key(&wc.written, read_pk)
    }
}

/// Refuse a path set against a key attribute, on a read by key, in a
/// condition DynamoDB would otherwise take as a key condition. A read is by
/// key as [`partition_key_read`] decides it. On the sort
/// key that is `begins_with` with the key either side, an ordering comparison
/// or `=`, or `BETWEEN` with a path for a bound; on the partition key, `=`. A
/// path can't be a key condition's value, so the condition is left a filter on
/// the key, which DynamoDB refuses, even when an equality also pins the sort
/// key, naming the sort key when the condition names both. Under NOT or OR, in
/// an IN list, and for `contains`, the statement runs (captured eu-west-2, 12
/// November 2026). On an index the keys are the index's.
fn reject_key_path_operand(
    where_clause: Option<&WhereClause>,
    parameters: &[AttributeValue],
    read_pk: &str,
    read_sk: Option<&str>,
) -> Result<()> {
    let Some(wc) = where_clause else {
        return Ok(());
    };
    if !partition_key_read(wc, read_pk, parameters) {
        return Ok(());
    }
    let key = |operand: &Operand, key: Option<&str>| matches!((operand, key), (Operand::Path(p), Some(key)) if names_attribute(p, key));
    let path = |operand: &Operand| matches!(operand, Operand::Path(_));
    let against = |left: &Operand, right: &Operand, name: Option<&str>| {
        (key(left, name) && path(right)) || (path(left) && key(right, name))
    };
    for condition in top_level_conditions(&wc.written) {
        let refused = match &**condition {
            WhereCondition::Search(Search::BeginsWith, left, right)
            | WhereCondition::Compare(
                left,
                CompOp::Lt | CompOp::Le | CompOp::Gt | CompOp::Ge,
                right,
            ) if against(left, right, read_sk) => read_sk,
            WhereCondition::Compare(left, CompOp::Eq, right) => {
                if against(left, right, read_sk) {
                    read_sk
                } else if against(left, right, Some(read_pk)) {
                    Some(read_pk)
                } else {
                    None
                }
            }
            WhereCondition::CompareBetween(operand, low, high)
                if key(operand, read_sk) && (path(low) || path(high)) =>
            {
                read_sk
            }
            _ => None,
        };
        if let Some(name) = refused {
            return Err(key_filter_refusal(name));
        }
    }
    Ok(())
}

/// Refuse a SELECT key value DynamoDB can't read the key by, as
/// [`typed_key`] words it (captured eu-west-2 and us-east-1, 2026-10-09).
///
/// The OR branches are checked in the order written. A branch that names the
/// partition key with one `=` or `IN` has its values checked, then the sort
/// key's, whatever the condition on it. A branch that doesn't name the
/// partition key, or names it or the sort key two different ways, ends the
/// checking there, its own values unchecked, and what is left just filters:
/// `pk = true AND pk = 'x'` returns nothing, and `a = 1 OR pk = true` returns
/// nothing where `pk = true OR a = 1` is refused. `pk = 1 AND pk IN [1]` is one
/// condition, as is the same one written twice.
fn check_read_key_types(
    where_clause: Option<&WhereClause>,
    parameters: &[AttributeValue],
    read_pk: &str,
    read_sk: Option<&str>,
    declared: &dyn Fn(&str) -> Option<ScalarAttributeType>,
) -> Result<()> {
    let Some(wc) = where_clause else {
        return Ok(());
    };
    // Planning may keep only common predicates. Validation must still see
    // every key alternative, without distributing unrelated filter ORs.
    let projected;
    let groups = if wc.fully_expanded {
        &wc.groups
    } else {
        // A clause too wide to expand is reported by
        // [`reject_overlapping_key_conditions`], after the filter refusal:
        // nine ANDed `(NOT sk = 's0' OR x = 0)` pairs are refused for the
        // filter (captured eu-west-2 and us-east-1, 3 November 2026).
        let Ok(groups) = key_groups(wc, read_pk, read_sk) else {
            return Ok(());
        };
        projected = groups;
        &projected
    };
    for group in groups {
        let Some(pk) = key_conditions(group, read_pk, false, parameters) else {
            return Ok(());
        };
        let pk = match pk.as_slice() {
            [one] => one,
            _ => return Ok(()),
        };
        let sk = match read_sk {
            Some(sk_name) => {
                let Some(conditions) = key_conditions(group, sk_name, true, parameters) else {
                    return Ok(());
                };
                if conditions.len() > 1 {
                    return Ok(());
                }
                conditions.into_iter().next().map(|c| (sk_name, c.values))
            }
            None => None,
        };
        for (name, values) in std::iter::once((read_pk, pk.values.clone())).chain(sk) {
            let declared = declared(name);
            for value in &values {
                typed_key(value, name, declared.as_ref())?;
            }
        }
    }
    Ok(())
}

/// What a batch or a transaction makes of a SELECT. Both serve it as a
/// GetItem, so its WHERE clause may name each key attribute with `=` and
/// nothing else (captured eu-west-2, 2026-10-09: `WHERE pk = 'a' AND data = ?`
/// is refused by both, where ExecuteStatement runs it).
pub(crate) enum KeyedSelect {
    /// It names exactly the primary key.
    ByPrimaryKey,
    /// It names something else as well, or not the whole key.
    NotByPrimaryKey,
    /// It names the key, with a value of a type no key can have; the message
    /// is the one ExecuteStatement gives.
    KeyType(String),
}

pub(crate) fn keyed_select(
    stmt: &Statement,
    parameters: &[AttributeValue],
    resolved: &ResolvedTable,
) -> KeyedSelect {
    let Statement::Select {
        where_clause: Some(wc),
        ..
    } = stmt
    else {
        return KeyedSelect::NotByPrimaryKey;
    };
    if !wc.fully_expanded {
        return KeyedSelect::NotByPrimaryKey;
    }
    let [group] = wc.groups.as_slice() else {
        return KeyedSelect::NotByPrimaryKey;
    };
    let schema = &resolved.key_schema;
    let keys: Vec<(&str, Option<&ScalarAttributeType>)> = std::iter::once((
        schema.partition_key.as_str(),
        Some(&schema.partition_key_type),
    ))
    .chain(
        schema
            .sort_key
            .as_deref()
            .map(|sk| (sk, schema.sort_key_type.as_ref())),
    )
    .collect();
    // Each condition has to be an `=`, or an `IN` with one value, on a key
    // attribute; the same one written twice is still one (captured eu-west-2
    // and us-east-1, 2026-10-09).
    let names_a_key = |path: &str| keys.iter().any(|(name, _)| names_attribute(path, name));
    let single = group.iter().all(|cond| match &**cond {
        WhereCondition::Comparison(c) => c.op == CompOp::Eq && names_a_key(&c.path),
        WhereCondition::In(path, values) => values.len() == 1 && names_a_key(path),
        _ => false,
    });
    if !single {
        return KeyedSelect::NotByPrimaryKey;
    }
    let mut values = Vec::with_capacity(keys.len());
    for (name, declared) in &keys {
        let Some(conditions) = key_conditions(group, name, false, parameters) else {
            return KeyedSelect::NotByPrimaryKey;
        };
        // `pk = 'a' AND pk IN ['a']` names one value (captured eu-west-2 and
        // us-east-1, 2026-10-09).
        let [KeyCondition { values: named, .. }] = conditions.as_slice() else {
            return KeyedSelect::NotByPrimaryKey;
        };
        let [value] = named.as_slice() else {
            return KeyedSelect::NotByPrimaryKey;
        };
        values.push((*name, *declared, value.clone()));
    }
    for (name, declared, value) in values {
        if let Err(KeyFault::NotAKeyType(message) | KeyFault::WrongType(message)) =
            typed_key(&value, name, declared)
        {
            return KeyedSelect::KeyType(message);
        }
    }
    KeyedSelect::ByPrimaryKey
}

/// Refuse a SELECT in a batch or a transaction whose key conditions overlap,
/// which DynamoDB checks before it checks that the SELECT names one item
/// (captured eu-west-2 and us-east-1, 2026-10-09: `pk IN ['a', 'a'] AND sk =
/// 1` is refused for overlapping).
pub(crate) fn reject_overlapping_select(
    stmt: &Statement,
    parameters: &[AttributeValue],
    resolved: &ResolvedTable,
) -> Result<()> {
    let Statement::Select { where_clause, .. } = stmt else {
        return Ok(());
    };
    reject_overlapping_key_conditions(
        where_clause.as_ref(),
        parameters,
        &resolved.key_schema.partition_key,
        resolved.key_schema.sort_key.as_deref(),
    )
}

/// Refuse the key value of an UPDATE or DELETE that DynamoDB refuses, as
/// [`typed_key`] words it: what a transaction checks of a write's key before
/// it runs anything. An EXISTS names its item the same way and is taken to
/// be checked the same way; that is not captured.
pub(crate) fn write_key_fault(
    stmt: &Statement,
    parameters: &[AttributeValue],
    resolved: &ResolvedTable,
) -> Option<KeyFault> {
    let (Statement::Update {
        where_clause: Some(wc),
        ..
    }
    | Statement::Delete {
        where_clause: Some(wc),
        ..
    }
    | Statement::Exists {
        where_clause: Some(wc),
        ..
    }) = stmt
    else {
        return None;
    };
    let schema = &resolved.key_schema;
    let keys = std::iter::once((&schema.partition_key, Some(&schema.partition_key_type))).chain(
        schema
            .sort_key
            .as_ref()
            .map(|sk| (sk, schema.sort_key_type.as_ref())),
    );
    let keys: Vec<_> = keys.collect();
    for group in &wc.groups {
        for (name, declared) in &keys {
            let Some(cond) = find_comparison(group, name) else {
                continue;
            };
            let Ok(value) = resolve_value(&cond.value, parameters) else {
                continue;
            };
            if let Err(fault) = typed_key(&value, name, *declared) {
                return Some(fault);
            }
        }
    }
    None
}

/// Check an INSERT's key the way a transaction does, with PutItem's messages:
/// a key of the wrong type is `One or more parameter values were invalid: Type
/// mismatch for key pk expected: N actual: M`, where ExecuteStatement and
/// BatchExecuteStatement give `Key attribute's data type should match its data
/// type in table's schema` (captured eu-west-2 and us-east-1, 2026-10-09).
pub(crate) fn check_transaction_insert_keys(
    stmt: &Statement,
    parameters: &[AttributeValue],
    resolved: &ResolvedTable,
) -> Result<()> {
    let Statement::Insert { item, .. } = stmt else {
        return Ok(());
    };
    let item = resolve_insert_item(item, parameters)?;
    crate::actions::helpers::validate_item_keys(&item, &resolved.key_schema, &resolved.meta)
}

/// Whether a DELETE's WHERE clause asks anything of the item beyond naming its
/// key. A transaction that is cancelled reports such a DELETE of a missing
/// item as a failed condition, where one naming only the key reports `None`
/// (captured eu-west-2 and us-east-1, 2026-10-10, for `v = 1` beside the key;
/// any other condition is inferred to count the same).
pub(crate) fn delete_has_condition(stmt: &Statement, resolved: &ResolvedTable) -> bool {
    let Statement::Delete {
        where_clause: Some(wc),
        ..
    } = stmt
    else {
        return false;
    };
    asks_more_than_the_key(wc, resolved)
}

/// DynamoDB's refusal of an `EXISTS(SELECT ...)` that is not a check of one
/// item: one naming the key and nothing more (captured eu-west-2, us-east-1,
/// eu-west-1 and us-west-2, October 2026).
pub(crate) const EXISTS_NOT_ONE_ITEM: &str =
    "EXISTS() must contain a single item read with additional condition";

/// Whether an EXISTS is the check DynamoDB accepts: a read of one item, named
/// by an equality on each key attribute as an UPDATE or DELETE names its
/// item, with a further condition on it. One that names less than the whole
/// key, or has no WHERE clause, is taken to be refused as the key-only one
/// is: only that one is captured.
pub(crate) fn exists_checks_one_item(
    stmt: &Statement,
    parameters: &[AttributeValue],
    resolved: &ResolvedTable,
) -> bool {
    let Statement::Exists {
        where_clause: Some(wc),
        ..
    } = stmt
    else {
        return false;
    };
    statement_key(stmt, parameters, &resolved.key_schema).is_some()
        && asks_more_than_the_key(wc, resolved)
}

/// Whether a WHERE clause asks anything of an item beyond naming its key.
fn asks_more_than_the_key(wc: &WhereClause, resolved: &ResolvedTable) -> bool {
    let schema = &resolved.key_schema;
    let is_key = |path: &str| {
        names_attribute(path, &schema.partition_key)
            || schema
                .sort_key
                .as_deref()
                .is_some_and(|sk| names_attribute(path, sk))
    };
    let names_key = |condition: &WhereCondition| match condition {
        WhereCondition::Comparison(c) => c.op == CompOp::Eq && is_key(&c.path),
        WhereCondition::In(path, values) => values.len() == 1 && is_key(path),
        _ => false,
    };
    !wc.fully_expanded
        || !matches!(wc.groups.as_slice(), [group] if group.iter().all(|c| names_key(c)))
}

/// Check one statement parameter as any attribute value is checked, with no
/// path in the message: its numbers, and empty or duplicated sets. DynamoDB
/// checks a statement's parameters before it reads the statement, whether it
/// uses them or not, on `ExecuteStatement`, `BatchExecuteStatement` and
/// `ExecuteTransaction` alike (captured eu-west-2 and us-east-1, 2026-10-09).
pub(crate) fn check_parameter_value(value: &AttributeValue) -> Result<()> {
    crate::validation::validate_parameter_value(value)
}

/// One thing a branch of a WHERE clause says about the sort key, as a stored
/// key, so values compare in the key's own order.
#[derive(PartialEq)]
enum SortKeyAtom {
    /// Equal to one of these.
    Points(Vec<String>),
    /// At least, or more than, this.
    Above(String, bool),
    /// At most, or less than, this.
    Below(String, bool),
    /// Starting with this.
    Prefix(String),
}

/// Refuse a SELECT whose key conditions overlap, as DynamoDB does (captured
/// eu-west-2 and us-east-1, 2026-10-09).
///
/// When every OR branch pins the partition key with `=` or `IN`, DynamoDB
/// reads the clause as one key range per branch and partition, the sort key
/// conditions narrowing each, and refuses it when two ranges share a key: the
/// same partition named twice with no sort key condition between them, sort
/// key ranges that meet (closed ends touching count), a key repeated in an
/// `IN` list, or `1` and `1.0`. Other conditions don't narrow a range. A branch
/// that doesn't pin the partition key makes the read a scan, and nothing is
/// checked; nor is anything when a branch puts two different conditions on
/// the sort key (`sk > 0 AND sk < 3`), though the same one twice counts once,
/// or a `NOT ... BETWEEN` on it.
fn reject_overlapping_key_conditions(
    where_clause: Option<&WhereClause>,
    parameters: &[AttributeValue],
    read_pk: &str,
    read_sk: Option<&str>,
) -> Result<()> {
    let overlap = || {
        DynoxideError::ValidationException(
            "Overlapping conditions with range keys are not supported in where clause".to_string(),
        )
    };
    let Some(wc) = where_clause else {
        return Ok(());
    };
    // A read that isn't planned on the partition key has no key condition to
    // overlap.
    if !read_planned_by_key(wc, read_pk, parameters) {
        return Ok(());
    }
    let key = |value: &PartiqlValue| {
        resolve_value(value, parameters)
            .ok()
            .and_then(|av| av.to_key_string())
    };
    let keys_of = |values: &[PartiqlValue]| -> Result<Vec<String>> {
        let keys: Vec<String> = values.iter().filter_map(key).collect();
        let mut seen = std::collections::HashSet::new();
        if keys.iter().any(|k| !seen.insert(k)) {
            return Err(overlap());
        }
        Ok(keys)
    };

    /// What one OR branch gives the check.
    enum Branch {
        /// Something in the branch ends the check: nothing is refused.
        Ends,
        /// The partitions it names and the atoms of its sort key condition.
        Ranges(Vec<String>, Vec<SortKeyAtom>),
    }
    let branch_of = |group: &[Arc<WhereCondition>]| -> Result<Branch> {
        let mut partitions: Option<Vec<String>> = None;
        let mut narrow = |keys: Vec<String>| {
            partitions = Some(match partitions.take() {
                None => keys,
                Some(held) => {
                    let wanted: std::collections::HashSet<&str> =
                        keys.iter().map(String::as_str).collect();
                    held.into_iter()
                        .filter(|k| wanted.contains(k.as_str()))
                        .collect()
                }
            });
        };
        // Each sort key condition as the atoms it stands for.
        let mut conditions: Vec<Vec<SortKeyAtom>> = Vec::new();
        let mut seen_conditions = std::collections::HashSet::new();
        let mut add = |atoms: Vec<SortKeyAtom>| {
            if seen_conditions.insert(encode_atoms(&atoms)) {
                conditions.push(atoms);
            }
        };
        for cond in group {
            match &**cond {
                WhereCondition::Comparison(c)
                    if names_attribute(&c.path, read_pk) && c.op == CompOp::Eq =>
                {
                    narrow(key(&c.value).into_iter().collect());
                }
                WhereCondition::In(path, values) if names_attribute(path, read_pk) => {
                    narrow(keys_of(values)?)
                }
                WhereCondition::Comparison(c)
                    if read_sk.is_some_and(|sk| names_attribute(&c.path, sk)) =>
                {
                    if let Some(v) = key(&c.value) {
                        match c.op {
                            CompOp::Eq => add(vec![SortKeyAtom::Points(vec![v])]),
                            CompOp::Lt => add(vec![SortKeyAtom::Below(v, false)]),
                            CompOp::Le => add(vec![SortKeyAtom::Below(v, true)]),
                            CompOp::Gt => add(vec![SortKeyAtom::Above(v, false)]),
                            CompOp::Ge => add(vec![SortKeyAtom::Above(v, true)]),
                            // Like a negated sort key condition, below.
                            CompOp::Ne => return Ok(Branch::Ends),
                        }
                    }
                }
                WhereCondition::Between(path, lo, hi)
                    if read_sk.is_some_and(|sk| names_attribute(path, sk)) =>
                {
                    if let (Some(lo), Some(hi)) = (key(lo), key(hi)) {
                        add(vec![
                            SortKeyAtom::Above(lo, true),
                            SortKeyAtom::Below(hi, true),
                        ]);
                    }
                }
                WhereCondition::In(path, values)
                    if read_sk.is_some_and(|sk| names_attribute(path, sk)) =>
                {
                    add(vec![SortKeyAtom::Points(keys_of(values)?)]);
                }
                WhereCondition::BeginsWith(path, prefix)
                    if read_sk.is_some_and(|sk| names_attribute(path, sk)) =>
                {
                    if let Some(prefix) = key(prefix) {
                        add(vec![SortKeyAtom::Prefix(prefix)]);
                    }
                }
                // Captured eu-west-2 and us-east-1, 2026-10-09: `pk = 'a' AND
                // NOT sk BETWEEN 1 AND 2 OR pk = 'a' AND sk = 3` runs.
                WhereCondition::NotBetween(path, _, _)
                    if read_sk.is_some_and(|sk| names_attribute(path, sk)) =>
                {
                    return Ok(Branch::Ends);
                }
                // Captured eu-west-2 and us-east-1, 2026-10-09: a negated or
                // `<>` sort key condition in any branch stops the check, as
                // `NOT ... BETWEEN` does: `pk = 'a' AND NOT sk = '1' OR pk =
                // 'a' AND sk = '2'` and `pk = 'a' OR pk = 'a' AND NOT sk =
                // '1'` both run.
                WhereCondition::NotComparison(c)
                    if read_sk.is_some_and(|sk| names_attribute(&c.path, sk)) =>
                {
                    return Ok(Branch::Ends);
                }
                WhereCondition::NotBeginsWith(path, _)
                    if read_sk.is_some_and(|sk| names_attribute(path, sk)) =>
                {
                    return Ok(Branch::Ends);
                }
                // A path set against the sort key is a condition on it with no
                // range of its own: `<>` stops the check as a literal `<>`
                // does, and any other operator narrows nothing and doesn't
                // count as a second condition on the sort key, so
                // `pk = 'a' AND (sk <> t OR n = 5)` runs and `pk = 'a' AND sk >
                // 'b' AND (sk = t OR n = 5)` is refused, where `sk = 'bc'` in
                // its place runs (captured eu-west-2, 12 November 2026).
                WhereCondition::Compare(left, CompOp::Ne, right)
                    if [left, right].into_iter().any(|operand| {
                        matches!(operand, Operand::Path(path)
                            if read_sk.is_some_and(|sk| names_attribute(path, sk)))
                    }) =>
                {
                    return Ok(Branch::Ends);
                }
                _ => {}
            }
        }
        if conditions.len() > 1 {
            return Ok(Branch::Ends);
        }
        let atoms = conditions.into_iter().next().unwrap_or_default();
        // A branch that doesn't pin the partition key is a scan, and so is the
        // read as a whole.
        let Some(partitions) = partitions else {
            return Ok(Branch::Ends);
        };
        Ok(Branch::Ranges(partitions, atoms))
    };

    let groups = match key_groups(wc, read_pk, read_sk) {
        Ok(groups) => groups,
        // A clause whose key conditions are too many to flatten is still
        // decided by an early branch when one ends the check or is refused:
        // nine ANDed `(sk = 's0' OR x = 0)` pairs run, as two do, because
        // their first branch puts more than one condition on the sort key
        // (captured eu-west-2 and us-east-1, 3 to 5 November 2026). The
        // branches are looked through in the order flattening gives them,
        // and the clause is refused as before when none of them decides it.
        Err(too_complex) => {
            let decided =
                crate::partiql::parser::find_in_dnf(&key_tree(wc, read_pk, read_sk), |group| {
                    match branch_of(group) {
                        Ok(Branch::Ranges(..)) => None,
                        Ok(Branch::Ends) => Some(Ok(())),
                        Err(refusal) => Some(Err(refusal)),
                    }
                });
            return decided.unwrap_or(Err(too_complex));
        }
    };
    let mut branches = Vec::with_capacity(groups.len());
    for group in &groups {
        match branch_of(group)? {
            Branch::Ends => return Ok(()),
            Branch::Ranges(partitions, atoms) => branches.push((partitions, atoms)),
        }
    }

    for (i, (partitions, atoms)) in branches.iter().enumerate() {
        for (other_partitions, other_atoms) in &branches[i + 1..] {
            let shared = partitions.iter().any(|p| other_partitions.contains(p));
            let both: Vec<&SortKeyAtom> = atoms.iter().chain(other_atoms).collect();
            if shared && sort_keys_meet(&both) {
                return Err(overlap());
            }
        }
    }
    Ok(())
}

/// The OR-groups a read's key ranges come from: the clause flattened as
/// `groups` is, except that an OR with no condition on a key attribute under
/// it stays whole, as a filter, rather than splitting the read. `pk = 'a' AND
/// (x = 1 OR x = 2)` is one range, and runs; `pk = 'a' AND (sk = 1 OR x = 2)`
/// is two that meet, and is refused (captured eu-west-2 and us-east-1,
/// 2026-10-09).
fn key_groups(
    wc: &WhereClause,
    read_pk: &str,
    read_sk: Option<&str>,
) -> Result<Vec<Vec<Arc<WhereCondition>>>> {
    // Reuse the parser's allocation bounds. Large non-key filters disappear
    // before expansion; a key-only explosion is refused rather than silently
    // skipping validation or allocating its exponential product.
    crate::partiql::parser::to_dnf(&key_tree(wc, read_pk, read_sk)).map_err(|message| {
        DynoxideError::ValidationException(
            crate::partiql::parser::ParseError::Syntax(message).into_message(),
        )
    })
}

/// A clause's tree with only its conditions on a key attribute left in it,
/// which [`key_groups`] flattens.
fn key_tree(
    wc: &WhereClause,
    read_pk: &str,
    read_sk: Option<&str>,
) -> crate::partiql::parser::ConditionTree {
    use crate::partiql::parser::ConditionTree;
    // A test of whether a key is there, or of its type, narrows no range and
    // stays in the filter: `pk = 'a' AND (attribute_not_exists(sk) OR x = 1)`
    // runs, on a table or an index (captured eu-west-2 and us-east-1,
    // 6 November 2026). `IS <type>` is read as `attribute_type`, which runs
    // there too.
    // A path set against a key by a comparison names the key too, so
    // `pk = 'a' AND (sk = t OR n = 5)` is two ranges that meet (captured
    // eu-west-2, 12 November 2026).
    let keyed = |path: &str| {
        let root = root_attribute(path);
        root == read_pk || read_sk == Some(&*root)
    };
    let is_key = |cond: &WhereCondition| match cond {
        WhereCondition::Compare(Operand::Path(left), _, Operand::Path(right)) => {
            keyed(left) || keyed(right)
        }
        _ => {
            !matches!(
                cond,
                WhereCondition::Exists(_)
                    | WhereCondition::NotExists(_)
                    | WhereCondition::IsMissing(_)
                    | WhereCondition::IsType(..)
            ) && condition_path(cond).is_some_and(keyed)
        }
    };
    // Both walks keep what is still to be read in a list rather than in one
    // call per level, so a deeply nested clause doesn't run out of stack.
    fn mentions_key(tree: &ConditionTree, is_key: &dyn Fn(&WhereCondition) -> bool) -> bool {
        let mut todo = vec![tree];
        while let Some(tree) = todo.pop() {
            match tree {
                ConditionTree::Leaf(cond) => {
                    if is_key(cond) {
                        return true;
                    }
                }
                ConditionTree::And(terms) | ConditionTree::Or(terms) => todo.extend(terms),
            }
        }
        false
    }
    fn project(tree: &ConditionTree, is_key: &dyn Fn(&WhereCondition) -> bool) -> ConditionTree {
        /// An AND or an OR being projected: its terms still to do and those
        /// done.
        struct Open<'a> {
            or: bool,
            terms: std::slice::Iter<'a, ConditionTree>,
            built: Vec<ConditionTree>,
        }
        let mut open: Vec<Open> = Vec::new();
        let mut next = Some(tree);
        loop {
            let mut done = None;
            if let Some(tree) = next.take() {
                match tree {
                    ConditionTree::Leaf(cond) if is_key(cond) => {
                        done = Some(ConditionTree::Leaf(cond.clone()))
                    }
                    ConditionTree::Leaf(_) => done = Some(ConditionTree::And(Vec::new())),
                    // Keep the branch structure when any alternative names a
                    // key. An empty alternative then still represents a scan
                    // branch.
                    ConditionTree::Or(terms) if terms.iter().any(|t| mentions_key(t, is_key)) => {
                        open.push(Open {
                            or: true,
                            terms: terms.iter(),
                            built: Vec::with_capacity(terms.len()),
                        })
                    }
                    ConditionTree::Or(_) => done = Some(ConditionTree::And(Vec::new())),
                    ConditionTree::And(terms) => open.push(Open {
                        or: false,
                        terms: terms.iter(),
                        built: Vec::with_capacity(terms.len()),
                    }),
                }
            }
            loop {
                let Some(top) = open.last_mut() else {
                    return done.expect("the tree is finished");
                };
                if let Some(term) = done.take() {
                    top.built.push(term);
                }
                if let Some(term) = top.terms.next() {
                    next = Some(term);
                    break;
                }
                let Open { or, built, .. } = open.pop().expect("an AND or an OR is open");
                done = Some(if or {
                    ConditionTree::Or(built)
                } else {
                    ConditionTree::And(built)
                });
            }
        }
    }
    project(&wc.tree, &is_key)
}

/// The atoms of one sort key condition as bytes, equal exactly when the atoms
/// are, for finding a repeated condition through a hash set.
fn encode_atoms(atoms: &[SortKeyAtom]) -> Vec<u8> {
    fn text(tag: u8, s: &str, key: &mut Vec<u8>) {
        key.push(tag);
        key.extend_from_slice(&(s.len() as u64).to_le_bytes());
        key.extend_from_slice(s.as_bytes());
    }
    let mut key = Vec::new();
    for atom in atoms {
        match atom {
            SortKeyAtom::Points(values) => {
                key.push(b'P');
                key.extend_from_slice(&(values.len() as u64).to_le_bytes());
                for v in values {
                    text(b'v', v, &mut key);
                }
            }
            SortKeyAtom::Above(v, inclusive) => {
                text(b'A', v, &mut key);
                key.push(u8::from(*inclusive));
            }
            SortKeyAtom::Below(v, inclusive) => {
                text(b'W', v, &mut key);
                key.push(u8::from(*inclusive));
            }
            SortKeyAtom::Prefix(v) => text(b'X', v, &mut key),
        }
    }
    key
}

/// Whether some sort key satisfies every atom at once.
fn sort_keys_meet(atoms: &[&SortKeyAtom]) -> bool {
    let mut low: Option<(&str, bool)> = None;
    let mut high: Option<(&str, bool)> = None;
    let mut points: Option<Vec<&str>> = None;
    let mut prefix: Option<&str> = None;
    for atom in atoms {
        match atom {
            SortKeyAtom::Above(v, inclusive) => {
                low = Some(match low {
                    Some((held, held_inclusive)) if held > v.as_str() => (held, held_inclusive),
                    Some((held, held_inclusive)) if held == v.as_str() => {
                        (held, held_inclusive && *inclusive)
                    }
                    _ => (v.as_str(), *inclusive),
                });
            }
            SortKeyAtom::Below(v, inclusive) => {
                high = Some(match high {
                    Some((held, held_inclusive)) if held < v.as_str() => (held, held_inclusive),
                    Some((held, held_inclusive)) if held == v.as_str() => {
                        (held, held_inclusive && *inclusive)
                    }
                    _ => (v.as_str(), *inclusive),
                });
            }
            SortKeyAtom::Points(values) => {
                points = Some(match points {
                    None => values.iter().map(String::as_str).collect(),
                    Some(held) => {
                        let wanted: std::collections::HashSet<&str> =
                            values.iter().map(String::as_str).collect();
                        held.into_iter().filter(|p| wanted.contains(p)).collect()
                    }
                });
            }
            SortKeyAtom::Prefix(p) => {
                prefix = match prefix {
                    None => Some(p.as_str()),
                    Some(held) if p.starts_with(held) => Some(p.as_str()),
                    Some(held) if held.starts_with(p.as_str()) => Some(held),
                    Some(_) => return false,
                };
            }
        }
    }
    let below_high = |v: &str| high.is_none_or(|(h, inclusive)| v < h || (inclusive && v == h));
    let within = |v: &str| {
        low.is_none_or(|(l, inclusive)| v > l || (inclusive && v == l))
            && below_high(v)
            && prefix.is_none_or(|p| v.starts_with(p))
    };
    if let Some(points) = points {
        return points.into_iter().any(within);
    }
    match prefix {
        // The smallest key that carries the prefix and clears the lower bound,
        // then whether the upper bound lets it through.
        Some(p) => {
            let smallest = match low {
                None => p.to_string(),
                Some((l, inclusive)) if l.starts_with(p) => {
                    if inclusive {
                        l.to_string()
                    } else {
                        format!("{l}\0")
                    }
                }
                Some((l, _)) if l < p => p.to_string(),
                Some(_) => return false,
            };
            below_high(&smallest)
        }
        None => match (low, high) {
            (Some((l, l_inclusive)), Some((h, h_inclusive))) => {
                l < h || (l == h && l_inclusive && h_inclusive)
            }
            _ => true,
        },
    }
}

/// How a SELECT with an `ORDER BY` reads: which partitions, in what order, and
/// which way through each.
struct OrderPlan {
    /// The partition keys to read, as stored, in the order to read them.
    partitions: Vec<String>,
    /// Whether each partition is read in ascending sort-key order.
    forward: bool,
}

/// Check a SELECT's `ORDER BY` the way DynamoDB does, and work out the read it
/// asks for (captured eu-west-2 and us-east-1, 2026-10-09).
///
/// DynamoDB serves `ORDER BY` as one Query per partition, so the clause can
/// only name the read's key, and the WHERE clause has to pin the partition
/// key with `=` or `IN` in every OR branch. The checks run in this order, each
/// with its own message: a WHERE clause at all; each term in turn, first that
/// it is a plain name and then that it is a key attribute; the partition key
/// pinned in every branch, once; and, when more than one partition is named,
/// the partition key among the terms.
///
/// The partitions are read in partition-key order, descending if that term
/// says so, and each one by the sort key term's direction. With no sort key
/// term each partition is read descending, whatever direction the partition
/// key term gives: `ORDER BY pk ASC` returns 3, 2, 1, where `ORDER BY pk, sk`
/// returns 1, 2, 3.
fn check_order_terms(
    order_by: &[OrderByTerm],
    where_clause: Option<&WhereClause>,
    read_pk: &str,
    read_sk: Option<&str>,
) -> Result<()> {
    let reject = |message: String| DynoxideError::ValidationException(message);
    if where_clause.is_none() {
        return Err(reject(
            "Must have WHERE clause in the statement when using ORDER BY clause.".to_string(),
        ));
    }
    for term in order_by {
        if let Some(rejection) = &term.rejection {
            return Err(reject(rejection.clone()));
        }
        if !names_attribute(&term.path, read_pk)
            && !read_sk.is_some_and(|sk| names_attribute(&term.path, sk))
        {
            // Named as the attribute, so `"a.b"` is printed `a.b` (captured
            // eu-west-2, 2026-11-11).
            return Err(reject(format!(
                "Attribute {} in ORDER BY clause must be part of the primary key",
                root_attribute(&term.path)
            )));
        }
    }
    Ok(())
}

/// The rest of [`check_order_terms`]'s checks, once the key values and any
/// overlap have been checked, and the read the clause asks for.
fn plan_order(
    order_by: &[OrderByTerm],
    where_clause: Option<&WhereClause>,
    parameters: &[AttributeValue],
    read_pk: &str,
    read_sk: Option<&str>,
) -> Result<OrderPlan> {
    let reject = |message: String| DynoxideError::ValidationException(message);
    let Some(wc) = where_clause else {
        return Err(reject(
            "Must have WHERE clause in the statement when using ORDER BY clause.".to_string(),
        ));
    };
    let no_partition = || {
        reject(
            "Must have at least one non-optional hash key condition in WHERE clause \
             when using ORDER BY clause."
                .to_string(),
        )
    };
    // The read must be planned on the partition key, so a partition key under
    // a NOT, or beside another condition on it, has none (captured eu-west-2,
    // 12 November 2026: `pk = 'a' AND pk <> 'z' ORDER BY sk` and `NOT NOT pk =
    // 'a' ORDER BY sk`).
    if !read_planned_by_key(wc, read_pk, parameters) {
        return Err(no_partition());
    }
    // ANDed pairs that each name the sort key are a scan of the whole table,
    // whatever partition key is beside them (captured eu-west-2 and
    // us-west-2, 30 November 2026).
    if scan_shape(wc, read_pk, read_sk) == Some(ScanShape::Pairs) {
        return Err(no_partition());
    }
    let mut partition_values = Vec::new();
    for group in &wc.groups {
        let pinned: Vec<Vec<&PartiqlValue>> = group
            .iter()
            .filter_map(|cond| match &**cond {
                WhereCondition::Comparison(c)
                    if names_attribute(&c.path, read_pk) && c.op == CompOp::Eq =>
                {
                    Some(vec![&c.value])
                }
                WhereCondition::In(path, values) if names_attribute(path, read_pk) => {
                    Some(values.iter().collect())
                }
                _ => None,
            })
            .collect();
        let [values] = pinned.as_slice() else {
            return Err(no_partition());
        };
        partition_values.extend(values.iter().copied());
    }
    let pk_term = order_by
        .iter()
        .find(|term| names_attribute(&term.path, read_pk));
    // OR branches may repeat a partition. Compare resolved storage keys so
    // parameter aliases and equivalent numeric spellings count only once too.
    let mut partitions = Vec::with_capacity(partition_values.len());
    for value in partition_values {
        partitions.push(key_string(&resolve_value(value, parameters)?, read_pk)?);
    }
    partitions.sort();
    partitions.dedup();
    if partitions.len() > 1 && pk_term.is_none() {
        return Err(reject(
            "Must have hash key in ORDER BY clause when more than one hash key condition \
             specified in WHERE clause."
                .to_string(),
        ));
    }
    if pk_term.is_some_and(|term| term.descending) {
        partitions.reverse();
    }

    let forward = order_by
        .iter()
        .find(|term| read_sk.is_some_and(|sk| names_attribute(&term.path, sk)))
        .is_some_and(|term| !term.descending);
    Ok(OrderPlan {
        partitions,
        forward,
    })
}

/// Read the partitions an ordered SELECT names, one Query each, in the plan's
/// order, starting after `cursor` and stopping once `limit` rows are read.
///
/// A continuation resumes in the partition it stopped in and carries on
/// through the rest, so the pages together hold every row once, in order.
#[allow(clippy::too_many_arguments)]
async fn read_in_order<S: StorageBackend>(
    storage: &S,
    table: DataTable<'_>,
    index: Option<&ResolvedIndex>,
    sort_keys: &SortKeyPlan,
    cursor: Option<&Cursor>,
    cursor_tie_hash: Option<&str>,
    limit: Option<usize>,
    plan: &OrderPlan,
) -> Result<Vec<(String, String, String)>> {
    let sk_params_refs: Vec<&str> = sort_keys.params.iter().map(|s| s.as_str()).collect();

    let first = match cursor {
        Some(c) => plan
            .partitions
            .iter()
            .position(|pk| *pk == c.pk)
            .ok_or_else(|| DynoxideError::ValidationException("Invalid NextToken".to_string()))?,
        None => 0,
    };

    let mut rows = Vec::new();
    for (i, pk_str) in plan.partitions.iter().enumerate().skip(first) {
        let remaining = limit.map(|lim| lim.saturating_sub(rows.len()));
        if remaining == Some(0) {
            break;
        }
        let resume = cursor.filter(|_| i == first);
        let params = crate::storage::QueryParams {
            sk_condition: sort_keys.sql.as_deref(),
            sk_params: &sk_params_refs,
            forward: plan.forward,
            limit: remaining,
            exclusive_start_sk: resume.map(|c| c.sk.as_str()),
            exclusive_start_base_pk: resume.and_then(|c| c.base_pk.as_deref()),
            exclusive_start_base_sk: resume.and_then(|c| c.base_sk.as_deref()),
            exclusive_start_tie_hash: resume.and(cursor_tie_hash),
        };
        let page = match index {
            Some(idx) if idx.is_lsi => storage.query_lsi_items(&idx.table, pk_str, &params).await?,
            Some(idx) => storage.query_gsi_items(&idx.table, pk_str, &params).await?,
            None => storage.query_items(table, pk_str, &params).await?,
        };
        rows.extend(page);
    }
    Ok(rows)
}

/// Refuse an item nested exactly as deep as DynamoDB allows a value to reach,
/// with the short message PartiQL gives it. A literal that deep is refused as
/// the statement is read, so this is a parameter's. One level deeper gets the
/// usual long message from the item checks (captured eu-west-2 and us-east-1,
/// 2026-10-09: a parameter 32 levels deep is `Nesting Levels have exceeded
/// supported limits`, and 33 or more the long form, on INSERT and UPDATE).
fn reject_item_nested_to_the_limit(item: &Item) -> Result<()> {
    if item_nested_to_the_limit(item) {
        return Err(nested_to_the_limit());
    }
    Ok(())
}

/// Whether an item reaches exactly 32 levels, the depth PartiQL refuses with
/// its short message.
fn item_nested_to_the_limit(item: &Item) -> bool {
    fn deepest(value: &AttributeValue) -> usize {
        let children: Box<dyn Iterator<Item = &AttributeValue>> = match value {
            AttributeValue::M(map) => Box::new(map.values()),
            AttributeValue::L(items) => Box::new(items.iter()),
            _ => return 0,
        };
        children.map(|child| 1 + deepest(child)).max().unwrap_or(0)
    }
    item.values().map(deepest).max() == Some(32)
}

fn nested_to_the_limit() -> DynoxideError {
    DynoxideError::ValidationException("Nesting Levels have exceeded supported limits".to_string())
}

/// A BETWEEN bound as DynamoDB writes it in a message: `S:x`, `N:3`, `B:[MQ==]`.
fn bound_operand(value: &AttributeValue) -> String {
    match value {
        AttributeValue::S(s) => format!("S:{s}"),
        AttributeValue::N(n) => format!("N:{n}"),
        AttributeValue::B(b) => {
            use base64::Engine;
            format!(
                "B:[{}]",
                base64::engine::general_purpose::STANDARD.encode(b)
            )
        }
        other => other.type_name().to_string(),
    }
}

/// Refuse a type given to `attribute_type` as a parameter that isn't the name
/// of a DynamoDB type.
fn check_attribute_type_kind(
    kind: &PartiqlValue,
    parameters: &[AttributeValue],
    reject: fn(&str, &AttributeValue) -> DynoxideError,
) -> Result<()> {
    match resolve_value(kind, parameters)? {
        AttributeValue::S(name) => match crate::partiql::parser::attribute_type_name_refusal(&name)
        {
            Some(message) => Err(DynoxideError::ValidationException(message)),
            None => Ok(()),
        },
        other => Err(reject("attribute_type", &other)),
    }
}

/// Check a WHERE clause's operands in one pass, and refuse the first fault.
///
/// Conditions are visited in the order written, through AND, OR, NOT and
/// brackets. Inside a condition each operand is checked in the order written,
/// its own operands first, and then the operator. An operand's faults are a
/// wrong number of operands and a type a call can't take; an operator's are a
/// type it can't take, an operand that isn't distinct and an IN with too many
/// operands. A type that comes from a parameter is checked in the same pass
/// (captured eu-west-2, 2026-11-11).
///
/// DynamoDB orders `S`, `N` and `B` and nothing else, and it rejects the
/// statement outright rather than declining to match: the check fires before the
/// table is resolved, so a statement naming a table that does not exist still
/// reports this. `=` and `<>` are unaffected, being defined for every type.
/// Captured eu-west-2 2026-08-15.
///
/// `begins_with` takes a string or binary, on any attribute, negated or not.
/// An AND chain is checked in the order written, so its first offending operand
/// is the one reported, as DynamoDB reports it. Captured eu-west-2, 2026-10-08.
fn validate_operand_types(
    where_clause: Option<&WhereClause>,
    parameters: &[AttributeValue],
) -> Result<()> {
    fn orderable(v: &AttributeValue) -> bool {
        matches!(
            v,
            AttributeValue::S(_) | AttributeValue::N(_) | AttributeValue::B(_)
        )
    }
    fn reject(op: &str, v: &AttributeValue) -> DynoxideError {
        DynoxideError::ValidationException(format!(
            "Incorrect operand type for operator or function; \
             operator or function: {op}, operand type: {}",
            v.type_name()
        ))
    }

    fn ordering_op(op: &CompOp) -> Option<&'static str> {
        match op {
            CompOp::Lt => Some("<"),
            CompOp::Le => Some("<="),
            CompOp::Gt => Some(">"),
            CompOp::Ge => Some(">="),
            CompOp::Eq | CompOp::Ne => None,
        }
    }
    // Bounds of one type, the lower first (captured eu-west-2 and us-east-1,
    // 2026-10-09 for a path, and 2026-10-10 for `size()`).
    fn check_bounds(low: &AttributeValue, high: &AttributeValue) -> Result<()> {
        for value in [low, high] {
            if !orderable(value) {
                return Err(reject("BETWEEN", value));
            }
        }
        let bounds = |rule: &str| {
            DynoxideError::ValidationException(format!(
                "The BETWEEN operator requires {rule}; lower bound operand: \
                 AttributeValue: {{{}}}, upper bound operand: AttributeValue: {{{}}}",
                bound_operand(low),
                bound_operand(high)
            ))
        };
        if std::mem::discriminant(low) != std::mem::discriminant(high) {
            return Err(bounds("same data type for lower and upper bounds"));
        }
        if compare_values(low, &CompOp::Gt, high) {
            return Err(bounds(
                "upper bound to be greater than or equal to lower bound",
            ));
        }
        Ok(())
    }
    // An operand's value when it is the same for every item, for the checks
    // of the operator it stands under: a literal or a parameter, or a call as
    // the boolean it returns. A path, or a size, has none until an item is
    // read.
    fn fixed_value(
        operand: &Operand,
        parameters: &[AttributeValue],
    ) -> Result<Option<AttributeValue>> {
        Ok(match operand {
            Operand::Value(value) => Some(resolve_value(value, parameters)?),
            Operand::Condition(_) => Some(AttributeValue::BOOL(true)),
            Operand::Path(_) | Operand::Size(_) | Operand::Refused(_) => None,
        })
    }
    // A call's own operands are checked before the operator it stands under,
    // in the order written, so `n BETWEEN size(attribute_exists(n)) AND 5` is
    // refused as size's (captured eu-west-2, 2026-11-11). `size` measures a
    // string, a binary, a list, a map or a set: a number, a boolean or a null
    // is refused whatever the item holds, a call being a boolean and a size a
    // number (captured eu-west-2, 2026-11-11).
    fn check_operand(operand: &Operand, parameters: &[AttributeValue]) -> Result<()> {
        match operand {
            Operand::Size(inner) => {
                check_operand(inner, parameters)?;
                let measured = match inner.as_ref() {
                    // A size is a number, whatever it measures.
                    Operand::Size(_) => Some(AttributeValue::N("0".to_string())),
                    other => fixed_value(other, parameters)?,
                };
                if let Some(value) = measured.filter(|value| {
                    matches!(
                        value,
                        AttributeValue::N(_) | AttributeValue::BOOL(_) | AttributeValue::NULL(_)
                    )
                }) {
                    return Err(reject("size", &value));
                }
            }
            Operand::Condition(inner) => check(inner, parameters)?,
            Operand::Refused(refused) => return Err(refuse(refused, parameters)),
            Operand::Path(_) | Operand::Value(_) => {}
        }
        Ok(())
    }
    // A call or an operator refused for itself, once its operands are
    // checked, in the order written (captured eu-west-2, 2026-11-11).
    fn refuse(refused: &Refused, parameters: &[AttributeValue]) -> DynoxideError {
        match refused
            .operands
            .iter()
            .try_for_each(|operand| check_operand(operand, parameters))
        {
            Err(inner) => inner,
            Ok(()) => DynoxideError::ValidationException(refused.message.clone()),
        }
    }
    fn check(condition: &WhereCondition, parameters: &[AttributeValue]) -> Result<()> {
        match condition {
            // A negated comparison is checked too: `NOT a < ?` reads the
            // same operand and DynamoDB rejects it on the same terms.
            WhereCondition::Comparison(c) | WhereCondition::NotComparison(c) => {
                let Some(op) = ordering_op(&c.op) else {
                    return Ok(());
                };
                let value = resolve_value(&c.value, parameters)?;
                if !orderable(&value) {
                    return Err(reject(op, &value));
                }
            }
            WhereCondition::Between(_, low, high) | WhereCondition::NotBetween(_, low, high) => {
                check_bounds(
                    &resolve_value(low, parameters)?,
                    &resolve_value(high, parameters)?,
                )?;
            }
            // A comparison between operands that aren't a path and a value,
            // `size(s) < true` among them: each side that is a value takes the
            // check the value of a `path op value` comparison does (captured
            // eu-west-2 and us-east-1, 2026-10-10, for `size()`). A size is a
            // number, so a string or boolean against it under `=` or `<>` is
            // simply unequal rather than refused.
            // Each side's own operands are checked first, in the order
            // written, so `attribute_type(a, ?) = b` checks the type, and
            // `size(true) < attribute_exists(n)` is refused as size's
            // (captured eu-west-2, 2026-11-11). A call is a boolean, so an
            // ordering operator refuses it after that.
            WhereCondition::Compare(left, op, right) => {
                for side in [left, right] {
                    check_operand(side, parameters)?;
                }
                let Some(op) = ordering_op(op) else {
                    return Ok(());
                };
                for side in [left, right] {
                    if let Some(value) = fixed_value(side, parameters)?
                        && !orderable(&value)
                    {
                        return Err(reject(op, &value));
                    }
                }
            }
            // BETWEEN on an operand that isn't a path checks its bounds as
            // BETWEEN on a path does, when both are values (captured for
            // `size()`, 2026-10-10). A bound that isn't a value, such as a path,
            // can't be checked until an item is read; a value beside it is still
            // held to the orderable types (inferred, not captured).
            // A call as the subject or a bound is a boolean, refused as `true`
            // is there, once every operand's own operands are checked
            // (captured eu-west-2, 2026-11-11).
            WhereCondition::CompareBetween(operand, low, high) => {
                for side in [operand, low, high] {
                    check_operand(side, parameters)?;
                }
                if let Operand::Condition(_) = operand {
                    return Err(reject("BETWEEN", &AttributeValue::BOOL(true)));
                }
                match (low, high) {
                    (Operand::Value(low), Operand::Value(high)) => check_bounds(
                        &resolve_value(low, parameters)?,
                        &resolve_value(high, parameters)?,
                    )?,
                    _ => {
                        for bound in [low, high] {
                            if let Some(value) = fixed_value(bound, parameters)?
                                && !orderable(&value)
                            {
                                return Err(reject("BETWEEN", &value));
                            }
                        }
                    }
                }
            }
            WhereCondition::CompareIn(operand, members) => {
                for side in std::iter::once(operand).chain(members) {
                    check_operand(side, parameters)?;
                }
            }
            // The type `attribute_type` tests for is checked after the
            // operand it tests and the type's own operands, negated or not: a
            // type given as a parameter once it is bound (captured eu-west-2
            // and us-east-1, 2026-10-09), a size as the number it is and a
            // call as the boolean it returns (captured eu-west-2, 2026-11-11).
            WhereCondition::AttributeType(operand, kind) => {
                check_operand(operand, parameters)?;
                check_operand(kind, parameters)?;
                match kind {
                    Operand::Value(kind) => check_attribute_type_kind(kind, parameters, reject)?,
                    Operand::Size(_) => {
                        return Err(reject(
                            "attribute_type",
                            &AttributeValue::N("0".to_string()),
                        ));
                    }
                    Operand::Condition(_) => {
                        return Err(reject("attribute_type", &AttributeValue::BOOL(true)));
                    }
                    Operand::Refused(_) => unreachable!("check_operand refuses it above"),
                    Operand::Path(_) => {
                        return Err(DynoxideError::ValidationException(format!(
                            "Incorrect operand type for operator or function; \
                             operator or function: attribute_type, operand type: {}",
                            crate::partiql::parser::ATTRIBUTE_TYPE_OPERAND_TYPES
                        )));
                    }
                }
            }
            // A condition with no negated form of its own is checked as it
            // would be without the NOT. Inferred, not captured: no capture
            // holds a refused negated size or BETWEEN.
            WhereCondition::Not(inner) => check(inner, parameters)?,
            WhereCondition::Refused(refused) => return Err(refuse(refused, parameters)),
            // `begins_with` takes a string or binary operand (captured
            // eu-west-2 and us-east-1, 2026-10-09).
            WhereCondition::BeginsWith(_, prefix) | WhereCondition::NotBeginsWith(_, prefix) => {
                let value = resolve_value(prefix, parameters)?;
                if !matches!(value, AttributeValue::S(_) | AttributeValue::B(_)) {
                    return Err(reject("begins_with", &value));
                }
            }
            // Each operand's own operands come first. Then `begins_with`
            // refuses an operand whose value is fixed unless it is a string
            // or a binary, the first operand before the second, a size being
            // a number and a call a boolean; a path is only read with the
            // item. `contains` refuses nothing by type (captured eu-west-2,
            // 2026-11-11 and 2026-11-12).
            WhereCondition::Search(search, first, second) => {
                check_operand(first, parameters)?;
                check_operand(second, parameters)?;
                if *search == Search::BeginsWith {
                    for operand in [first, second] {
                        let fixed = match operand {
                            Operand::Size(_) => Some(AttributeValue::N("0".to_string())),
                            other => fixed_value(other, parameters)?,
                        };
                        if let Some(value) = fixed
                            && !matches!(value, AttributeValue::S(_) | AttributeValue::B(_))
                        {
                            return Err(reject("begins_with", &value));
                        }
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }

    // The clause as written, through AND, OR, NOT and brackets, so the first
    // fault written is the one reported (captured eu-west-2, 2026-11-11).
    // What is still to be read is kept in a list rather than in one call per
    // level, so a deeply nested clause doesn't run out of stack.
    fn walk(clause: &WrittenClause, parameters: &[AttributeValue]) -> Result<()> {
        // The clauses still to be read, the next one last.
        let mut todo = vec![clause];
        while let Some(clause) = todo.pop() {
            match clause {
                WrittenClause::Leaf(condition) => check(condition, parameters)?,
                WrittenClause::And(terms) | WrittenClause::Or(terms) => {
                    todo.extend(terms.iter().rev())
                }
                WrittenClause::Not(inner) => todo.push(inner),
                WrittenClause::Operand(operand) => check_operand(operand, parameters)?,
            }
        }
        Ok(())
    }

    match where_clause {
        Some(wc) => walk(&wc.written, parameters),
        None => Ok(()),
    }
}

/// The refusal a statement's WHERE clause check gives with no parameters, for
/// the parser's tests.
#[cfg(test)]
pub(crate) fn where_clause_refusal(stmt: &Statement) -> Option<String> {
    validate_operand_types(statement_where_clause(stmt), &[])
        .err()
        .map(|error| match error {
            DynoxideError::ValidationException(message) => message,
            other => other.to_string(),
        })
}

/// Which request a statement arrived in, for the checks that differ between
/// them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StatementSource {
    ExecuteStatement,
    BatchMember,
    TransactionMember,
}

/// Read a statement and make DynamoDB's checks of a statement as such, in
/// DynamoDB's order: a term or literal it refuses as it reads, a write naming
/// an index, a read of an index with a multi-attribute key (not in a
/// transaction, and only when the table and the index exist), the parameter
/// count, the WHERE clause's operands in the order written, and an UPDATE's
/// `set_add` or `set_delete` calls. Everything about the table, the key,
/// ORDER BY and RETURNING comes after (captured eu-west-2, 2026-11-11).
///
/// A refusal is the statement's own: ExecuteStatement reports it as it is,
/// a batch member fails alone and takes no part in the batch's checks, and a
/// transaction reports it against the statement's index, never as a
/// cancellation reason. Any other failure, such as one reading the table, is
/// passed on as it is. Every statement a request runs is read here, so no
/// clause reaches evaluation without its operands checked.
pub(crate) async fn checked_statement<S: StorageBackend>(
    storage: &S,
    input: &str,
    parameters: &[AttributeValue],
    source: StatementSource,
) -> std::result::Result<CheckedStatement, CheckFailure> {
    let refuse = |message: String| {
        CheckFailure::Refused(ParseFailure::Statement(ParseError::Validation(message)))
    };
    // Only a transaction reads `EXISTS(SELECT ...)` as a statement.
    let parsed = if source == StatementSource::TransactionMember {
        crate::partiql::parser::parse_transaction_statement(input)
    } else {
        crate::partiql::parser::parse_statement(input)
    }
    .map_err(CheckFailure::Refused)?;
    let stmt = parsed.statement;
    // A statement holds its table to the table-name rules, so it takes no
    // ARN: the colons and the slash break them, quoted or not (captured on
    // SELECT, INSERT, UPDATE and DELETE, with and without an index, in
    // eu-west-2 and us-west-2, 2026-11-29). Where this falls among the other
    // checks is not captured; it is made first.
    if crate::partiql::parser::table_name(&stmt)
        .is_some_and(|name| !crate::validation::statement_table_name_is_valid(name))
    {
        return Err(refuse(
            crate::validation::STATEMENT_TABLE_NAME_REJECTION.to_string(),
        ));
    }
    // A write naming an index is refused before its table is resolved, so a
    // qualified UPDATE against a table that does not exist reports the index
    // (captured eu-west-2 2026-08-15), and ahead of its WHERE clause's
    // operands (captured eu-west-2, 2026-11-11).
    if !matches!(stmt, Statement::Select { .. } | Statement::Exists { .. })
        && crate::partiql::parser::index_name(&stmt).is_some()
    {
        return Err(refuse(WRITE_ON_INDEX_REFUSAL.to_string()));
    }
    // A read of an index whose key has more than one attribute on either side
    // is refused ahead of the parameter count and its operands, outside a
    // transaction, when the table and the index exist; a table that doesn't
    // is left to the checks that report it, in their usual order (captured
    // eu-west-2 and us-east-1, 2026-10-09, and eu-west-2, 2026-11-11). In a
    // transaction the read is refused later, after the statement checks. The
    // table is kept, so the read resolves it once.
    let mut table = None;
    if source != StatementSource::TransactionMember
        && let Statement::Select {
            table_name,
            index_name: Some(index_name),
            ..
        } = &stmt
    {
        match ResolvedTable::load(storage, table_name).await {
            Ok(resolved) => {
                reject_multi_attribute_index(&resolved, index_name).map_err(statement_refusal)?;
                table = Some(resolved);
            }
            Err(DynoxideError::ResourceNotFoundException(_)) => {}
            Err(other) => return Err(CheckFailure::Failed(other)),
        }
    }
    // More parameters than placeholders are accepted and the extra ignored
    // (captured eu-west-2 and us-east-1, 2026-10-10).
    if parsed.placeholders > parameters.len() {
        return Err(refuse(
            crate::partiql::parser::PARAMETER_COUNT_MISMATCH.to_string(),
        ));
    }
    validate_operand_types(statement_where_clause(&stmt), parameters).map_err(statement_refusal)?;
    if let Some(message) = parsed.set_refusal {
        return Err(refuse(message));
    }
    Ok(CheckedStatement {
        statement: stmt,
        table,
    })
}

/// A statement that passed [`checked_statement`], with the table it loaded
/// for an index read, when it loaded one.
pub(crate) struct CheckedStatement {
    pub(crate) statement: Statement,
    pub(crate) table: Option<ResolvedTable>,
}

/// Why [`checked_statement`] stopped: a refusal of the statement, or a failure
/// that isn't about the statement at all, passed on as it is.
pub(crate) enum CheckFailure {
    Refused(ParseFailure),
    Failed(DynoxideError),
}

/// A statement check's refusal as the statement's own. A check's failure
/// that isn't a refusal is passed on as it is.
fn statement_refusal(error: DynoxideError) -> CheckFailure {
    match error {
        DynoxideError::ValidationException(message) => {
            CheckFailure::Refused(ParseFailure::Statement(ParseError::Validation(message)))
        }
        other => CheckFailure::Failed(other),
    }
}

/// DynamoDB's refusal of a statement that used to run, where the statement
/// DynamoDB refused had nothing else wrong with it:
///
/// - an INSERT that is not well formed, for a table name in single quotes or
///   a keyword as an attribute name, or that holds a key that isn't a string
///   or a name as a value in a list;
/// - a SELECT list naming two paths that come back under one name, `SELECT
///   m.a.b, m.l[0].b`, which is `Duplicate identifiers in select clause: b`;
/// - a SELECT list where one path leads into another, `SELECT a, a.b`. A list
///   holding both faults gets the duplicate, which was not captured.
///
/// All run on DynamoDB in eu-west-2, 2026-11-29 and 2026-11-30, and the
/// SELECT lists in us-west-2 too on 2026-11-30. Which refusal DynamoDB
/// reports when the statement holds another fault was not run. So the
/// statement is run as it always was, and whatever it was refused for it
/// still is; this refusal is made in place of the answer of a statement that
/// would have been carried out, and nothing it wrote is kept. ExecuteStatement
/// reports it as the statement's error, a batch as its member's, and a
/// transaction against the statement's index once no statement is cancelled.
/// An `EXISTS(SELECT ...)` returns nothing under any name, so its list is
/// not looked at.
pub(crate) fn held_refusal(stmt: &Statement) -> Option<String> {
    match stmt {
        Statement::Insert {
            refusal: Some(refusal),
            ..
        } => Some(refusal.clone().into_message()),
        Statement::Select { projections, .. } => duplicate_identifier(projections)
            .map(|name| format!("Duplicate identifiers in select clause: {name}"))
            .or_else(|| overlapping_paths(projections)),
        _ => None,
    }
}

/// DynamoDB's refusal of an UPDATE or DELETE naming an index.
const WRITE_ON_INDEX_REFUSAL: &str = "This operation is not supported on an index";

/// Where an INSERT or UPDATE puts its refusal for one of two size limits when
/// the caller wants it kept apart from the statement's other faults, in place
/// of failing with it. The statement then writes nothing and reports a write
/// of nothing.
///
/// The limits are taken from the item operations, where DynamoDB was captured
/// holding them in eu-west-2 on 2026-11-29: an item's entries in the table's
/// local secondary indexes count towards its 400KB, and a secondary index key
/// value is held to the size of a key. Where they sit among the other faults
/// of a transaction's statements was not captured, so ExecuteTransaction
/// reports one only when no statement cancelled the transaction for anything
/// else, which takes knowing it from the rest.
pub(crate) type HeldBack<'a> = Option<&'a mut Option<DynoxideError>>;

/// Fail with a size refusal, or hand it to the caller holding it back.
fn refuse_or_hold(
    refusal: DynoxideError,
    held_back: HeldBack<'_>,
    table_name: &str,
) -> Result<WriteCapacity> {
    match held_back {
        Some(slot) => {
            *slot = Some(refusal);
            Ok(WriteCapacity::new(
                table_name,
                None,
                None,
                HashMap::new(),
                HashMap::new(),
            ))
        }
        None => Err(refusal),
    }
}

/// Run one page of a parsed statement, `written` being its text as the
/// request carried it. A continuation token is bound to that text exactly as
/// written, as DynamoDB binds it.
///
/// `next_token` continues a previous page; the returned token, when present,
/// continues this one. A statement without a `limit` returns every matching
/// row and no token.
///
/// `old_on_condition_failure` is `ReturnValuesOnConditionCheckFailure` set to
/// `ALL_OLD`: an UPDATE or DELETE whose WHERE clause is false on an item that
/// exists then fails carrying that item, as DynamoDB's does on all three
/// PartiQL operations. A missing item never carries one (captured eu-west-2
/// and us-east-1, 2026-10-10).
///
/// `item_fault`, when the caller passes one, is set when an UPDATE read its
/// item and was refused for what the item holds, to the kind of refusal.
///
/// `held_back`, when the caller passes one, takes an INSERT's or UPDATE's
/// refusal for a size limit in place of failing with it: see [`HeldBack`].
#[allow(clippy::too_many_arguments)]
pub(crate) async fn execute_written_page<S: StorageBackend>(
    storage: &S,
    written: &str,
    stmt: &Statement,
    parameters: &[AttributeValue],
    limit: Option<usize>,
    next_token: Option<&str>,
    consistent_read: bool,
    capacity_mode: Option<&str>,
    resolved: Option<&ResolvedTable>,
    old_on_condition_failure: bool,
    item_fault: Option<&mut Option<ItemFault>>,
    held_back: HeldBack<'_>,
) -> Result<StatementPage> {
    // A write takes a NextToken and runs as it would without one; only a
    // SELECT reads it (captured eu-west-2, 2026-11-11, for UPDATE, DELETE and
    // INSERT).
    let next_token = next_token.filter(|_| matches!(stmt, Statement::Select { .. }));

    // Every statement is read through `checked_statement` first, which
    // refuses a write naming an index, then a read of a multi-attribute
    // index, then checks the WHERE clause's operands, so none of those is
    // checked again here.
    debug_assert!(validate_operand_types(statement_where_clause(stmt), parameters).is_ok());
    debug_assert!(
        matches!(stmt, Statement::Select { .. } | Statement::Exists { .. })
            || crate::partiql::parser::index_name(stmt).is_none()
    );

    // A resolution is an optimisation the caller passes in, and taking it on
    // trust means applying whatever key schema it holds. A caller that handed
    // back the wrong table's would have this statement read and write by another
    // table's keys, silently. Dropping a mismatch costs only the resolution this
    // was meant to save: the executor loads the table itself instead, which is
    // slower and right. Every caller in the tree matches, so nothing pays today.
    let resolved = resolved.filter(|r| {
        crate::partiql::parser::table_name(stmt).is_some_and(|name| r.table_name == name)
    });

    match stmt {
        Statement::Select {
            table_name,
            index_name,
            projections,
            where_clause,
            order_by,
            ..
        } => {
            let outcome = execute_select(
                storage,
                written,
                table_name,
                index_name.as_deref(),
                projections,
                where_clause.as_ref(),
                order_by,
                parameters,
                limit,
                next_token,
                consistent_read,
                crate::types::capacity_wanted(capacity_mode),
                resolved,
            )
            .await?;
            Ok(StatementPage {
                items: Some(outcome.items),
                size: outcome.evaluated_bytes,
                read_units: outcome.read_units,
                capacity: None,
                next_token: outcome.next_token,
                read_index: outcome.index.map(|i| ReadIndex {
                    name: i.def.index_name,
                    is_lsi: i.is_lsi,
                }),
                base_read_units: outcome.base_read_units,
            })
        }
        Statement::Insert {
            table_name,
            item,
            if_not_exists,
            ..
        } => {
            let capacity = execute_insert(
                storage,
                table_name,
                item,
                parameters,
                *if_not_exists,
                capacity_mode,
                resolved,
                held_back,
            )
            .await?;
            Ok(StatementPage {
                items: None,
                // An insert is measured on the item it wrote, which is 0 when an
                // `if_not_exists` duplicate made it a no-op.
                size: capacity.new_size.unwrap_or(0),
                capacity: Some(capacity),
                ..Default::default()
            })
        }
        Statement::Update {
            table_name,
            set_clauses,
            remove_paths,
            where_clause,
            returning,
            ..
        } => {
            let (projection, capacity) = execute_update(
                storage,
                table_name,
                set_clauses,
                remove_paths,
                where_clause.as_ref(),
                parameters,
                *returning,
                capacity_mode,
                resolved,
                old_on_condition_failure,
                item_fault,
                held_back,
            )
            .await?;
            // RETURNING surfaces the requested projection of the updated item;
            // without a clause an UPDATE returns no items. An empty MODIFIED
            // projection surfaces as a present but empty Items array (no row),
            // matching DynamoDB, rather than a row holding an empty object.
            let items = projection.map(|item| {
                if item.is_empty() {
                    Vec::new()
                } else {
                    vec![item]
                }
            });
            Ok(StatementPage {
                items,
                // An update is measured on the item it left behind.
                size: capacity.new_size.unwrap_or(0),
                capacity: Some(capacity),
                ..Default::default()
            })
        }
        Statement::Delete {
            table_name,
            where_clause,
            returning,
            ..
        } => {
            // DynamoDB permits only RETURNING ALL OLD * on DELETE; the other
            // well-formed variants are rejected with a ValidationException whose
            // message echoes the offending variant.
            if let Some(variant) = returning
                && *variant != ReturningVariant::AllOld
            {
                return Err(DynoxideError::ValidationException(format!(
                    "Invalid returning clause: RETURNING {} *. Only RETURNING ALL OLD * is allowed in DELETE statements.",
                    variant.as_sql()
                )));
            }
            let (old_item, capacity) = execute_delete(
                storage,
                table_name,
                where_clause.as_ref(),
                parameters,
                capacity_mode,
                resolved,
                old_on_condition_failure,
            )
            .await?;
            // RETURNING ALL OLD * always surfaces an Items array: the deleted
            // item on a hit, an empty array on a miss (a no-op success). This
            // differs from the classic DeleteItem ReturnValues path, which omits
            // Attributes on a miss.
            let items = if returning.is_some() {
                Some(old_item.map(|item| vec![item]).unwrap_or_default())
            } else {
                None
            };
            Ok(StatementPage {
                items,
                // A delete is measured on the item it removed, which is 0 when
                // the target was missing.
                size: capacity.old_size.unwrap_or(0),
                capacity: Some(capacity),
                ..Default::default()
            })
        }
        Statement::Exists {
            table_name,
            where_clause,
            ..
        } => {
            let capacity = execute_exists(
                storage,
                table_name,
                where_clause.as_ref(),
                parameters,
                resolved,
            )
            .await?;
            Ok(StatementPage {
                items: None,
                // A check is measured on the item it read.
                size: capacity.old_size.unwrap_or(0),
                capacity: Some(capacity),
                ..Default::default()
            })
        }
    }
}

/// Insert a projected value into a result item.
///
/// For dotted paths (e.g. `a.b.c`), DynamoDB PartiQL returns the resolved value
/// keyed by the leaf segment name (`c`), not the full path or reconstructed
/// nested structure. For simple paths and array index paths, the key is used as-is.
fn insert_nested_projection(result: &mut Item, path: &str, val: AttributeValue) {
    result.insert(projection_key(path), val);
}

/// The first name two of a SELECT list's paths would both come back under.
///
/// Captured: `m.a.b` beside `m.l[0].b` (eu-west-2, 2026-11-29), and `a, a`,
/// `a, "a"`, `a.b, c.b` and `l[0], l[0]` (eu-west-2 and us-west-2,
/// 2026-11-30). A path ending in a list index comes back under its last name
/// with the index, so `l[0]` is the name repeated there. Any other two paths
/// that come back under one name are taken to be refused the same way.
fn duplicate_identifier(projections: &[String]) -> Option<String> {
    // See `held_refusal` for when the refusal is made.
    let mut seen = std::collections::HashSet::new();
    projections
        .iter()
        .map(|path| projection_key(path))
        .find(|name| !seen.insert(name.clone()))
}

/// DynamoDB's refusal of a SELECT list where one path leads into another,
/// `a, a.b`. The later of the two is named first, whichever is longer:
/// `a, a.b` names `[a, b]` then `[a]`, `a.b, a` names `[a]` then `[a, b]`, and
/// `l, l[0]` names `[l, [0]]` then `[l]` (captured eu-west-2 and us-west-2,
/// 2026-11-30). With more than two paths, the first later path that overlaps
/// an earlier one is named, beside the first earlier one it overlaps; that
/// order was not captured.
fn overlapping_paths(projections: &[String]) -> Option<String> {
    // See `held_refusal` for when the refusal is made.
    let paths: Vec<Option<Vec<PathSegment>>> = projections
        .iter()
        .map(|path| split_path_segments(path))
        .collect();
    let shown = |path: &[PathSegment]| {
        let steps: Vec<String> = path
            .iter()
            .map(|segment| match segment {
                PathSegment::Key(name) => name.to_string(),
                PathSegment::Index(index) => format!("[{index}]"),
            })
            .collect();
        format!("[{}]", steps.join(", "))
    };
    for (index, later) in paths.iter().enumerate() {
        let Some(later) = later else { continue };
        for earlier in paths[..index].iter().flatten() {
            if later != earlier && (later.starts_with(earlier) || earlier.starts_with(later)) {
                return Some(format!(
                    "Two document paths overlap with each other; must remove or rewrite one \
                     of these paths; path one: {}, path two: {}",
                    shown(later),
                    shown(earlier)
                ));
            }
        }
    }
    None
}

/// The key a projected path is returned under: its last name, with any list
/// indexes after it. A quoted name is the name it quotes, so `"a.b"` comes
/// back as `a.b` (captured eu-west-2 and us-east-1, 2026-10-10).
fn projection_key(path: &str) -> String {
    if !path.contains('"') {
        // Use the leaf segment as the key
        return path.rsplit('.').next().unwrap_or(path).to_string();
    }
    let Some(segments) = split_path_segments(path) else {
        return path.to_string();
    };
    let last_name = segments
        .iter()
        .rposition(|segment| matches!(segment, PathSegment::Key(_)))
        .unwrap_or(0);
    segments[last_name..]
        .iter()
        .map(|segment| match segment {
            PathSegment::Key(name) => name.to_string(),
            PathSegment::Index(index) => format!("[{index}]"),
        })
        .collect()
}

#[allow(clippy::too_many_arguments)]
async fn execute_select<S: StorageBackend>(
    storage: &S,
    written: &str,
    table_name: &str,
    index_name: Option<&str>,
    projections: &[String],
    where_clause: Option<&WhereClause>,
    order_by: &[OrderByTerm],
    parameters: &[AttributeValue],
    limit: Option<usize>,
    next_token: Option<&str>,
    consistent_read: bool,
    capacity_wanted: bool,
    resolved: Option<&ResolvedTable>,
) -> Result<SelectOutcome> {
    // The table is resolved before the index: a qualified SELECT against a
    // table that does not exist reports the missing table, not the missing
    // index. Captured eu-west-2 2026-08-15.
    // Resolved by the caller when a preparation pass already did it, which is
    // what stops a batch reading the same table's metadata and parsing the same
    // key schema once per statement on top of once per batch member.
    let owned;
    let resolved = match resolved {
        Some(r) => r,
        None => {
            owned = ResolvedTable::load(storage, table_name).await?;
            &owned
        }
    };
    let meta = &resolved.meta;
    let table_key_schema = &resolved.key_schema;
    let vector_defs = crate::actions::vector_index::parse_vector_defs(meta)?;

    let index = index_name
        .map(|name| resolve_index(meta, name))
        .transpose()?;

    // The keys the row walk is paced by: the index's when one is named, the
    // table's otherwise. An LSI's partition key is the table's, so only the
    // sort key moves in that case.
    let (read_pk, read_sk) = match index.as_ref() {
        Some(idx) => (idx.pk_attr(), idx.sk_attr()),
        None => (
            table_key_schema.partition_key.as_str(),
            table_key_schema.sort_key.as_deref(),
        ),
    };

    // ORDER BY is checked once the table and any index are known, since what
    // it may name is their key; a missing table or index is reported first.
    // Its WHERE and term checks come before the key values are checked, which
    // come before overlapping conditions, which come before the rest of the
    // ORDER BY checks (captured eu-west-2 and us-east-1, 2026-10-09).
    if !order_by.is_empty() {
        check_order_terms(order_by, where_clause, read_pk, read_sk)?;
    }
    let declared = |attr: &str| match index.as_ref() {
        None if attr == table_key_schema.partition_key => {
            Some(table_key_schema.partition_key_type.clone())
        }
        None => table_key_schema.sort_key_type.clone(),
        Some(_) => declared_attribute_type(meta, attr),
    };
    // A key of the wrong type is reported before a refused filter (captured
    // eu-west-2 and us-east-1, 6 November 2026).
    check_read_key_types(where_clause, parameters, read_pk, read_sk, &declared)?;
    reject_negated_key_filters(where_clause, read_pk, read_sk)?;
    // Overlapping key conditions are refused ahead of a path set against a
    // key (captured eu-west-2, 12 November 2026: `pk IN ['a', 'a'] AND sk = t`).
    reject_overlapping_key_conditions(where_clause, parameters, read_pk, read_sk)?;
    reject_key_path_operand(where_clause, parameters, read_pk, read_sk)?;
    let order = if order_by.is_empty() {
        None
    } else {
        Some(plan_order(
            order_by,
            where_clause,
            parameters,
            read_pk,
            read_sk,
        )?)
    };

    // A strongly consistent read cannot be served from a GSI. PartiQL words
    // this differently from Query, which says "Consistent reads are not
    // supported on global secondary indexes"; both wordings were captured on
    // the same day, so neither is a stale copy of the other.
    if consistent_read && index.as_ref().is_some_and(|i| !i.is_lsi) {
        return Err(DynoxideError::ValidationException(
            "Strongly consistent read is not supported on Global Secondary Indexes".to_string(),
        ));
    }

    // What an index does not carry, a statement may not always name. Two
    // separate rules, and neither splits the way it first appears to:
    //
    //   - A projection naming an unprojected attribute is rejected on a GSI and
    //     accepted on an LSI, which serves it by reading the base table. That
    //     reach-back is not implemented here, so such a projection comes back
    //     empty rather than rejected.
    //   - A filter on an unprojected attribute is rejected on either kind, but
    //     only when the read is keyed on the index partition key. An unkeyed
    //     read is a scan, and a scan simply matches nothing.
    //
    // The filter rule looked like a GSI/LSI split on the first two cases
    // measured. It is not: an unkeyed LSI filter is accepted and a keyed GSI
    // filter is rejected, and a two-condition unkeyed filter is accepted, which
    // rules out the condition count as well. Captured eu-west-2 2026-08-15.
    if let Some(idx) = index.as_ref() {
        if !idx.is_lsi {
            let missing: Vec<String> = projections
                .iter()
                .map(|p| root_attribute(p).to_string())
                .filter(|attr| !idx.projects(attr, table_key_schema))
                .collect();
            if !missing.is_empty() {
                // The list follows neither the statement nor the alphabet:
                // `nonproj, lsiSk` and `lsiSk, nonproj` both come back as
                // `[nonproj, lsiSk]` (captured eu-west-2 and us-east-1,
                // 2026-11-14). That is the order a Java hash set of the two
                // names iterates in, which is taken to be the rule; one pair
                // of names does not prove it.
                let names: Vec<&str> = missing.iter().map(String::as_str).collect();
                return Err(DynoxideError::ValidationException(format!(
                    "One or more parameter values were invalid: Global secondary index {} \
                     does not project [{}]",
                    idx.name(),
                    crate::validation::java_hash_order(&names, false).join(", ")
                )));
            }
        }

        if keys_index(where_clause, read_pk, parameters, idx.is_lsi) {
            let missing: Vec<String> = where_attributes(where_clause)
                .into_iter()
                .filter(|attr| !idx.projects(attr, table_key_schema))
                .collect();
            if !missing.is_empty() {
                // "Secondary index", with no Global or Local in front of it,
                // on both kinds.
                return Err(DynoxideError::ValidationException(format!(
                    "One or more parameter values were invalid: Secondary index {} \
                     does not project one or more filter attributes: [{}]",
                    idx.name(),
                    missing.join(", ")
                )));
            }
        }
    }

    let fingerprint = statement_fingerprint(written, parameters);
    let cursor = next_token
        .map(|token| decode_next_token(token, table_name, fingerprint))
        .transpose()?;
    // A statement with a list or map parameter is never resumed, even with
    // the same parameters sent again unchanged; the first page still hands
    // out a token (captured eu-west-2 and us-east-1, 2026-10-10).
    if cursor.is_some()
        && parameters
            .iter()
            .any(|p| matches!(p, AttributeValue::L(_) | AttributeValue::M(_)))
    {
        return Err(token_mismatch());
    }

    // An index read's cursor is meaningless without the base table key: the
    // backend falls back to a two-column comparison that cannot advance past
    // rows sharing an index key, so the walk ends early and silently. The
    // fingerprint alone does not catch a token that was truncated rather than
    // minted for another statement, so the halves are checked separately.
    if index.is_some()
        && cursor
            .as_ref()
            .is_some_and(|c| c.base_pk.is_none() || c.base_sk.is_none())
    {
        return Err(DynoxideError::ValidationException(
            "Invalid NextToken".to_string(),
        ));
    }

    // An LSI shares its partition with the table, so DynamoDB serves a
    // projection naming an attribute the index does not carry by reading the
    // base item. A GSI cannot, and rejects the statement above instead. The
    // index entry already holds the base key, so the fetch needs nothing the
    // row does not carry. Captured eu-west-2 2026-08-15 (case Q27).
    let reach_back = index.as_ref().is_some_and(|idx| {
        idx.is_lsi
            && projections
                .iter()
                .any(|p| !idx.projects(&root_attribute(p), table_key_schema))
    });

    // See `evaluate_window`. A list or map can't be the key either, but
    // nothing captured shows how DynamoDB pages one, and a statement with one
    // as a parameter is never resumed, so paging it would hand out a token its
    // next page refuses. It is read in one page, as it was.
    let walk_whole_table = order.is_none()
        && where_clause.is_some_and(|wc| {
            scanned_by_dynamodb(wc, read_pk, read_sk)
                && pk_in_every_group(wc, read_pk, parameters).is_some_and(|value| {
                    resolve_value(value, parameters).is_ok_and(|value| {
                        !matches!(value, AttributeValue::L(_) | AttributeValue::M(_))
                            && typed_key(&value, read_pk, declared(read_pk).as_ref()).is_err()
                    })
                })
        });
    // OR branches that name more than one partition are read a partition at
    // a time (see `read_partitions`). A table with no sort key is read as it
    // was, by a scan, since nothing captured shows how DynamoDB reads one.
    let partitions = if order.is_none() && (read_sk.is_some() || index.is_some()) {
        partition_reads(where_clause, read_pk, read_sk, parameters)
    } else {
        None
    };
    let window = match partitions {
        Some(mut partitions) => {
            // On a global index, a branch filtered on an attribute the index
            // doesn't project is refused, but only once the other branches
            // have been read, and at once when no other branch is left
            // (captured eu-west-2 and us-west-2, 30 November 2026).
            let deferred = match index.as_ref() {
                Some(idx) if !idx.is_lsi => {
                    let unprojected = |group: &Vec<Arc<WhereCondition>>| {
                        group
                            .iter()
                            .flat_map(|c| condition_paths(c))
                            .any(|path| !idx.projects(&root_attribute(path), table_key_schema))
                    };
                    let before = partitions.len();
                    partitions.retain(|part| !part.groups.iter().any(unprojected));
                    (partitions.len() < before).then(|| {
                        let missing: Vec<String> = where_attributes(where_clause)
                            .into_iter()
                            .filter(|attr| !idx.projects(attr, table_key_schema))
                            .collect();
                        format!(
                            "One or more parameter values were invalid: Secondary index {} \
                             does not project one or more filter attributes: [{}]",
                            idx.name(),
                            missing.join(", ")
                        )
                    })
                }
                _ => None,
            };
            if let Some(refusal) = deferred.as_ref()
                && partitions.is_empty()
            {
                return Err(DynoxideError::ValidationException(refusal.clone()));
            }
            read_partitions(
                storage,
                meta.data_table(),
                index.as_ref(),
                &partitions,
                where_clause,
                parameters,
                read_sk,
                table_key_schema,
                cursor.as_ref(),
                limit,
                reach_back,
                consistent_read,
                &vector_defs,
                deferred.as_deref(),
            )
            .await?
        }
        None => {
            evaluate_window(
                storage,
                meta.data_table(),
                index.as_ref(),
                where_clause,
                parameters,
                read_pk,
                read_sk,
                table_key_schema,
                cursor.as_ref(),
                limit,
                reach_back,
                consistent_read,
                order.as_ref(),
                &vector_defs,
                walk_whole_table,
                // Only a first page's charge looks at the partitions.
                capacity_wanted && cursor.is_none(),
            )
            .await?
        }
    };

    let token = match &window.last_evaluated {
        Some(stop) if window.continues => Some(encode_next_token(table_name, fingerprint, stop)),
        _ => None,
    };

    let mut base_read_units = window.base_read_units;
    let first_page = capacity_wanted && order.is_none() && cursor.is_none();
    let whole_statement = first_page && !window.continues;
    // A SELECT of a table or of a local index that names no partition is a
    // scan of it, and DynamoDB answers the statements `scanned_by_dynamodb`
    // names with a scan of the whole table too. Read in one page, each costs
    // what that scan costs, as Scan does, and a filter doesn't change it: a
    // SELECT of the table with a filter matching one row or none cost what one
    // with no filter cost (captured eu-west-2, 15 and 16 August 2026).
    // Under a Limit the first page costs what it read from each partition,
    // and a unit for each partition it read nothing from, and each later page
    // what it read: a SELECT of three rows under Limit 1 costs 4, 1, 1 and 1
    // consistently, and `pk = true` beside a closed range pages the same with
    // every page empty (captured eu-west-2 and us-west-2, 30 November 2026).
    // The first page's partitions are an inference: on three rows they can't
    // be told from the whole table. ANDed pairs beside a partition key a row
    // can have page the same way. A range beside one, read by key, keeps the
    // charge of a keyed read on a page that doesn't finish it: nothing
    // captured shows what that page costs.
    //
    // A local index is read in its table's partitions. When the read fetches
    // from the table, the table is charged a unit for each partition the index
    // held nothing in, as a Scan of the index is; that is inferred. A global
    // index with no key condition is still charged on the entries it read,
    // rounded once, as a Scan of one is.
    let table_scan =
        window.scanned && (index.as_ref().is_none_or(|idx| idx.is_lsi) || walk_whole_table);
    let scan_shaped =
        table_scan || where_clause.is_some_and(|wc| scanned_by_dynamodb(wc, read_pk, read_sk));
    let first_page_by_partition = table_scan
        || where_clause
            .is_some_and(|wc| scan_shape(wc, read_pk, read_sk) == Some(ScanShape::Pairs));
    let read_units = match where_clause {
        _ if whole_statement && scan_shaped => {
            let tally =
                whole_read_tally(storage, index.as_ref(), meta, read_pk, &vector_defs).await?;
            if reach_back && table_scan && index.as_ref().is_some_and(|idx| idx.is_lsi) {
                let scale = if consistent_read { 1.0 } else { 0.5 };
                base_read_units += f64::from(tally.untouched()) * scale;
            }
            tally.units()
        }
        _ if first_page && first_page_by_partition => {
            let mut tally = partition_tally(meta, index.as_ref());
            for (key, bytes) in &window.walked {
                tally.add(key.as_ref(), *bytes);
            }
            tally.units()
        }
        // A clause whose key conditions are too many to flatten is read as
        // the whole partition. Flattened, each of its branches would cost at
        // least one read, and a clause one condition narrower, which can be
        // flattened, costs at most `MAX_OR_GROUPS` of those and the rows it
        // read. The wide clause is charged that much, so widening a clause
        // never makes it cheaper. Not captured.
        Some(wc)
            if whole_statement
                && !wc.fully_expanded
                && key_groups(wc, read_pk, read_sk).is_err() =>
        {
            window.read_units + crate::partiql::parser::MAX_OR_GROUPS as f64
        }
        _ => window.read_units,
    };

    // Projections run last, so one that drops the key cannot break the
    // continuation: the cursor comes from the row as it was read.
    let items = window
        .matched
        .into_iter()
        .map(|item| {
            if projections.is_empty() {
                item
            } else {
                let mut projected = HashMap::new();
                for proj in projections {
                    if let Some(val) = resolve_nested_path(&item, proj) {
                        insert_nested_projection(&mut projected, proj, val.clone());
                    }
                }
                projected
            }
        })
        .collect();

    Ok(SelectOutcome {
        items,
        evaluated_bytes: window.evaluated_bytes,
        read_units,
        next_token: token,
        index,
        base_read_units,
    })
}

/// What a `SELECT` produced: its rows, where to resume, and the index it was
/// served from. The index rides along because capacity is attributed to it
/// rather than to the table, and the caller has no other way to know.
struct SelectOutcome {
    items: Vec<Item>,
    /// What the read walked. Not the weight of `items`: a filter and a
    /// projection both narrow the rows after the read has already paid for
    /// them.
    evaluated_bytes: usize,
    /// What the read costs in strongly consistent units (see
    /// `Window::read_units`).
    read_units: f64,
    next_token: Option<String>,
    index: Option<ResolvedIndex>,
    /// What an LSI reach-back cost on the base table, in read units. It lands
    /// on the table arm, leaving the index arm to cover the index read alone.
    base_read_units: f64,
}

/// One read of the table: the rows that matched, plus where the read stopped.
struct Window {
    matched: Vec<Item>,
    /// Where the last row read sat, matching or not. The cursor a continuation
    /// resumes from, so no row is evaluated twice.
    last_evaluated: Option<Cursor>,
    /// Whether the read owes a continuation from `last_evaluated`.
    continues: bool,
    /// What the read costs in strongly consistent units: per sort-key branch
    /// for a keyed read of branches, otherwise on `evaluated_bytes`.
    read_units: f64,
    /// What those rows weighed as they were read, before the WHERE clause and
    /// before any projection.
    evaluated_bytes: usize,
    /// What an LSI reach-back cost on the base table, in read units, summed over
    /// every row walked rather than every row kept.
    base_read_units: f64,
    /// Each row walked: its partition key and what it weighed, for a charge
    /// that depends on the partitions the rows came from. Kept only for a
    /// first page whose cost was asked for.
    walked: Vec<(Option<AttributeValue>, usize)>,
    /// Whether the read was a scan of the whole table or index rather than a
    /// read of chosen partitions.
    scanned: bool,
}

/// Whether DynamoDB answers a SELECT with a scan of the whole table, with the
/// clause as the scan's filter, though the clause pins the partition key. It
/// then costs what a scan of the table costs, whatever it returns.
///
/// Two shapes are captured, each a partition key equality ANDed with:
///
/// - a sort-key range written as two comparisons, `sk >= 'a' AND sk <= 'b'`,
///   or an OR of two or three of them. It costs a scan for a partition key
///   with rows in the range, with none, one that doesn't exist, and `true` or
///   `1` on a string key (eu-west-2 and us-east-1, 5 November 2026), on
///   tables of 4, 100 and 1,000 rows (6 November) and on a provisioned one
///   (13 November). `BETWEEN`, and a single bound beside a filter, are read
///   by key.
/// - two or nine pairs that each OR an equality on the sort key with a
///   condition on another attribute, `(sk = 's0' OR x = 0) AND (sk = 's1' OR
///   x = 1)` (5 and 13 November 2026).
///
/// Taken to be the same and not captured: a strict bound in the range, any
/// other number of ranges or pairs, a further condition on other attributes
/// beside one range, and the pairs beside a partition key value that can't
/// be the key. Other clauses DynamoDB scans (the 13 November captures name
/// `contains(sk, ...)` and `size(sk) = 5` beside the partition key) are still
/// charged by key here.
fn scanned_by_dynamodb(wc: &WhereClause, read_pk: &str, read_sk: Option<&str>) -> bool {
    scan_shape(wc, read_pk, read_sk).is_some()
}

/// Which of the shapes `scanned_by_dynamodb` names a clause is.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ScanShape {
    /// A sort-key range written as two comparisons, or an OR of them.
    Range,
    /// ANDed pairs that each OR a sort-key equality with another condition.
    Pairs,
}

fn scan_shape(wc: &WhereClause, read_pk: &str, read_sk: Option<&str>) -> Option<ScanShape> {
    use crate::partiql::parser::ConditionTree;
    let read_sk = read_sk?;
    // The terms an AND joins, through any ANDs nested in it, in the order
    // written. What is still to be read is kept in a list rather than in one
    // call per level.
    fn terms<'a>(tree: &'a ConditionTree, out: &mut Vec<&'a ConditionTree>) {
        let mut todo = vec![tree];
        while let Some(tree) = todo.pop() {
            match tree {
                ConditionTree::And(inner) => todo.extend(inner.iter().rev()),
                other => out.push(other),
            }
        }
    }
    let leaf = |tree: &'_ ConditionTree| match tree {
        ConditionTree::Leaf(cond) => Some(Arc::clone(cond)),
        _ => None,
    };
    let pins = |cond: &WhereCondition| {
        matches!(cond, WhereCondition::Comparison(c)
            if c.op == CompOp::Eq && names_attribute(&c.path, read_pk))
    };
    let off_key = |cond: &WhereCondition| {
        let paths = condition_paths(cond);
        !paths.is_empty()
            && paths.iter().all(|path| {
                let root = root_attribute(path);
                root != read_pk && root != read_sk
            })
    };
    // Whether a sort-key comparison bounds it from below, when it is one.
    let bound = |cond: &WhereCondition| match cond {
        WhereCondition::Comparison(c) if names_attribute(&c.path, read_sk) => match c.op {
            CompOp::Gt | CompOp::Ge => Some(true),
            CompOp::Lt | CompOp::Le => Some(false),
            _ => None,
        },
        _ => None,
    };
    // A lower and an upper bound on the sort key, and nothing else.
    let closed_range = |tree: &ConditionTree| {
        let mut parts = Vec::new();
        terms(tree, &mut parts);
        let bounds: Option<Vec<bool>> = parts
            .iter()
            .map(|part| leaf(part).and_then(|cond| bound(&cond)))
            .collect();
        matches!(bounds.as_deref(), Some([true, false] | [false, true]))
    };
    // An equality on the sort key ORed with a condition on another attribute.
    let pair = |tree: &ConditionTree| {
        let ConditionTree::Or(arms) = tree else {
            return false;
        };
        let [Some(a), Some(b)] = [arms.first().and_then(leaf), arms.get(1).and_then(leaf)] else {
            return false;
        };
        let equals_sort_key = |cond: &WhereCondition| {
            matches!(cond, WhereCondition::Comparison(c)
                if c.op == CompOp::Eq && names_attribute(&c.path, read_sk))
        };
        arms.len() == 2
            && ((equals_sort_key(&a) && off_key(&b)) || (equals_sort_key(&b) && off_key(&a)))
    };

    let mut all = Vec::new();
    terms(&wc.tree, &mut all);
    let (pinning, rest): (Vec<_>, Vec<_>) = all
        .into_iter()
        .partition(|term| leaf(term).is_some_and(|cond| pins(&cond)));
    if pinning.len() != 1 || rest.is_empty() {
        return None;
    }
    // One range, with or without conditions on other attributes beside it.
    let bounds: Vec<bool> = rest
        .iter()
        .filter_map(|term| leaf(term).and_then(|cond| bound(&cond)))
        .collect();
    if matches!(bounds.as_slice(), [true, false] | [false, true])
        && rest
            .iter()
            .all(|term| leaf(term).is_some_and(|cond| bound(&cond).is_some() || off_key(&cond)))
    {
        return Some(ScanShape::Range);
    }
    // An OR of ranges.
    if let [ConditionTree::Or(arms)] = rest.as_slice()
        && arms.len() >= 2
        && arms.iter().all(closed_range)
    {
        return Some(ScanShape::Range);
    }
    // Pairs.
    (rest.len() >= 2 && rest.iter().all(|term| pair(term))).then_some(ScanShape::Pairs)
}

/// A scan of a whole table or index, tallied by partition. Its `units()` are
/// what the scan costs in strongly consistent read units: each partition
/// DynamoDB keeps it in rounds what it holds up to 4 KB by itself, and costs
/// one unit when it holds nothing (see `actions::partitions`). The whole table
/// is read in one go however large it is.
async fn whole_read_tally<S: StorageBackend>(
    storage: &S,
    index: Option<&ResolvedIndex>,
    meta: &crate::storage::TableMetadata,
    read_pk: &str,
    vector_defs: &[crate::types::VectorIndex],
) -> Result<crate::actions::partitions::PartitionTally> {
    let mut tally = partition_tally(meta, index);
    let params = crate::storage::ScanParams::default();
    // Each row is placed by the digest it stores.
    let rows = match index {
        Some(idx) if idx.is_lsi => {
            storage
                .scan_lsi_items_by_digest(&idx.table, &params)
                .await?
        }
        Some(idx) => {
            storage
                .scan_gsi_items_by_digest(&idx.table, &params)
                .await?
        }
        None => {
            storage
                .scan_items_by_digest(meta.data_table(), &params)
                .await?
        }
    };
    for (_, _, json, digest) in rows {
        let item: Item = serde_json::from_str(&json).map_err(|e| {
            DynoxideError::InternalServerError(format!("Bad item JSON in storage: {e}"))
        })?;
        let bytes = if index.is_none() {
            crate::types::billed_item_size(&item, vector_defs)
        } else {
            crate::types::item_size(&item)
        };
        tally.add_stored(&digest, item.get(read_pk), bytes);
    }
    Ok(tally)
}

/// The partitions DynamoDB keeps a table or index in, with nothing read from
/// them yet. A local index lives in its table's.
fn partition_tally(
    meta: &crate::storage::TableMetadata,
    index: Option<&ResolvedIndex>,
) -> crate::actions::partitions::PartitionTally {
    let gsi = index.filter(|idx| !idx.is_lsi).map(|idx| idx.name());
    crate::actions::partitions::PartitionTally::new(crate::actions::partitions::partition_count(
        meta, gsi,
    ))
}

/// Read up to `limit` rows starting after `cursor`, and keep the ones the WHERE
/// clause accepts.
///
/// `limit` bounds rows *read*, not rows returned, which is what DynamoDB means
/// by `Limit` and what `Query` and `Scan` already do here. Pushing both the
/// cursor and the bound into the backend keeps a page's cost proportional to
/// the page rather than to the table.
#[allow(clippy::too_many_arguments)]
async fn evaluate_window<S: StorageBackend>(
    storage: &S,
    table: DataTable<'_>,
    index: Option<&ResolvedIndex>,
    where_clause: Option<&WhereClause>,
    parameters: &[AttributeValue],
    read_pk: &str,
    read_sk: Option<&str>,
    table_key_schema: &crate::actions::helpers::KeySchema,
    cursor: Option<&Cursor>,
    limit: Option<usize>,
    reach_back: bool,
    consistent_read: bool,
    order: Option<&OrderPlan>,
    vector_defs: &[crate::types::VectorIndex],
    walk_whole_table: bool,
    tally_rows: bool,
) -> Result<Window> {
    // A keyed read needs an equality on the partition key. An index whose key
    // has more than one attribute never gets here: its reads are refused first
    // (see `reject_multi_attribute_index`). An OR whose branches all pin the
    // same partition key reads that partition too, with the whole clause as a
    // filter (captured eu-west-2 and us-east-1, 2026-10-23:
    // `pk = 'k' AND (x = 1 OR x = 2)` costs what `pk = 'k'` costs, on a table,
    // an ALL GSI and an LSI). When every branch bounds the sort key, the union
    // of those ranges is pushed into the read too (see `sort_key_plan`, #271).
    // Its key is refused for size as a single-group read's is (captured
    // eu-west-2 and us-east-1, 2026-10-10: `pk = <2,049 bytes> AND
    // (x = 1 OR x = 2)` on a table).
    let pk_condition = where_clause.and_then(|wc| pk_in_every_group(wc, read_pk, parameters));
    // A partition key value no key can have only gets this far when the clause
    // isn't read by key (see `check_read_key_types`), and it matches no row.
    let pk_key = match pk_condition {
        Some(value) => {
            let value = resolve_value(value, parameters)?;
            // A key read with a key value no key can be is refused as GetItem
            // and Query refuse it, on the table and on either kind of index:
            // the partition key first, then each value the sort key's
            // conditions name, whatever the condition (captured eu-west-2 and
            // us-east-1, 2026-10-10).
            if let Some(refusal) = crate::actions::helpers::key_size_refusal(&value, false) {
                return Err(refusal);
            }
            // AWS measures sort-key bounds only for a single AND group.
            // An OR of sort-key equalities is accepted even when one bound
            // exceeds the stored-key limit (2026-10-10 capture k19).
            if let (Some(sk_name), Some(wc)) = (read_sk, where_clause)
                && wc.groups.len() == 1
            {
                let sk_conditions =
                    translate_sk_conditions(&wc.groups[0], sk_name, parameters).unwrap_or_default();
                for sk_value in sk_conditions.iter().flat_map(|c| c.values()) {
                    if let Some(refusal) = crate::actions::helpers::key_size_refusal(sk_value, true)
                    {
                        return Err(refusal);
                    }
                }
            }
            Some(value.to_key_string())
        }
        None => None,
    };
    // A clause DynamoDB answers with a scan of the whole table, beside a
    // partition key value no key can have, is walked as that scan with the
    // clause as the filter: under a Limit, `pk = true` or `pk = 1` on a string
    // key beside a closed range pages as a SELECT of the whole table does,
    // every page empty (captured eu-west-2 and us-west-2, 30 November 2026).
    // Beside a partition key a row can have, nothing captured shows how it
    // pages, and the partition is read by key as before.
    let pk_key = if walk_whole_table { None } else { pk_key };

    // A read of one partition that bounds its sort key reads one row past its
    // limit, so it knows whether a page ending where no branch can hold a
    // later key really has nothing after it: an index can share that key with
    // more items. It is charged per branch.
    let sort_keys = sort_key_plan(where_clause, read_pk, read_sk, parameters);
    let keyed_branches = matches!(pk_key, Some(Some(_))) && !sort_keys.branches.is_empty();
    let mut charge = keyed_branches.then(|| BranchCharge::new(&sort_keys.branches));
    // A read that ends on its last matching row peeks the same way, and owes a
    // continuation only when the peek found a row.
    let forward = order.is_none_or(|plan| plan.forward);
    let to_last_row = matches!(pk_key, Some(Some(_)))
        && ends_on_last_row(
            where_clause,
            read_pk,
            read_sk,
            parameters,
            index.is_some(),
            forward,
        );
    let peek = limit.is_some() && (keyed_branches || to_last_row);
    let read_limit = limit.map(|lim| if peek { lim.saturating_add(1) } else { lim });

    // An index returns rows sharing an index key in the order of a digest of
    // the base key, so its cursor needs the digest of the key it stopped on.
    // It is worked out from that key rather than carried in the token.
    let cursor_tie_hash = match (index, cursor) {
        (Some(idx), Some(c)) => {
            c.base_pk
                .as_deref()
                .zip(c.base_sk.as_deref())
                .map(|(base_pk, base_sk)| {
                    idx.def.tie_hash(
                        &table_key_schema.partition_key,
                        table_key_schema.sort_key.as_deref(),
                        base_pk,
                        base_sk,
                    )
                })
        }
        _ => None,
    };

    let scanned = order.is_none() && pk_key.is_none();
    let mut rows: Vec<(String, String, String)> = if let Some(plan) = order {
        read_in_order(
            storage,
            table,
            index,
            &sort_keys,
            cursor,
            cursor_tie_hash.as_deref(),
            read_limit,
            plan,
        )
        .await?
    } else if let Some(None) = pk_key {
        Vec::new()
    } else if let Some(Some(pk_str)) = pk_key {
        let sk_params_refs: Vec<&str> = sort_keys.params.iter().map(|s| s.as_str()).collect();

        // Ascending, so this path and the scan below agree on row order and a
        // continuation resumes the same way on either.
        let params = crate::storage::QueryParams {
            sk_condition: sort_keys.sql.as_deref(),
            sk_params: &sk_params_refs,
            forward: true,
            limit: read_limit,
            exclusive_start_sk: cursor.map(|c| c.sk.as_str()),
            exclusive_start_base_pk: cursor.and_then(|c| c.base_pk.as_deref()),
            exclusive_start_base_sk: cursor.and_then(|c| c.base_sk.as_deref()),
            exclusive_start_tie_hash: cursor_tie_hash.as_deref(),
        };
        match index {
            Some(idx) if idx.is_lsi => {
                storage
                    .query_lsi_items(&idx.table, &pk_str, &params)
                    .await?
            }
            Some(idx) => {
                storage
                    .query_gsi_items(&idx.table, &pk_str, &params)
                    .await?
            }
            None => storage.query_items(table, &pk_str, &params).await?,
        }
    } else {
        // A read of the whole table or index walks it as a Scan does, in the
        // order of the digest of each row's partition key, worked out for the
        // cursor from its key string as a write of the row stores it.
        let cursor_digest = cursor.map(|c| match index {
            Some(idx) => idx.def.partition_hash(&c.pk),
            None => crate::storage::base_row_digest(&c.pk),
        });
        let params = crate::storage::ScanParams {
            limit,
            exclusive_start_pk: cursor.map(|c| c.pk.as_str()),
            exclusive_start_sk: cursor.map(|c| c.sk.as_str()),
            exclusive_start_base_pk: cursor.and_then(|c| c.base_pk.as_deref()),
            exclusive_start_base_sk: cursor.and_then(|c| c.base_sk.as_deref()),
            exclusive_start_tie_hash: cursor_tie_hash.as_deref(),
            exclusive_start_digest: cursor_digest.as_deref(),
            ..Default::default()
        };
        let rows = match index {
            Some(idx) if idx.is_lsi => {
                storage
                    .scan_lsi_items_by_digest(&idx.table, &params)
                    .await?
            }
            Some(idx) => {
                storage
                    .scan_gsi_items_by_digest(&idx.table, &params)
                    .await?
            }
            None => storage.scan_items_by_digest(table, &params).await?,
        };
        crate::storage_backend::without_digests(rows)
    };

    let more_rows = match limit {
        Some(lim) if peek && rows.len() > lim => {
            rows.truncate(lim);
            true
        }
        _ => false,
    };
    let evaluated = rows.len();
    // The stop position is read off the last row whether or not it matched.
    // An index read needs the base table key with it, and the index row holds
    // it: an index entry always carries the base key, whatever it projects.
    let last_evaluated = rows.last().map(|(pk, sk, json)| {
        let (base_pk, base_sk) = if index.is_some() {
            let item: Option<Item> = serde_json::from_str(json).ok();
            let base_pk = item
                .as_ref()
                .and_then(|i| i.get(&table_key_schema.partition_key))
                .and_then(|v| v.to_key_string());
            // A hash-only base table still stores the empty-string default in
            // the index row's table_sk column, so the cursor keeps its full
            // width and ties are broken by the base key rather than collapsing.
            let base_sk = match table_key_schema.sort_key.as_deref() {
                Some(name) => item
                    .as_ref()
                    .and_then(|i| i.get(name))
                    .and_then(|v| v.to_key_string()),
                None => Some(String::new()),
            };
            (base_pk, base_sk)
        } else {
            (None, None)
        };
        Cursor {
            pk: pk.clone(),
            sk: sk.clone(),
            base_pk,
            base_sk,
        }
    });
    // Sized as read, before the WHERE clause narrows it. DynamoDB charges a
    // read on the rows it walked, so a read matching one row costs what a read
    // matching every row costs, and one matching nothing costs the same again.
    // Captured eu-west-2 2026-08-15 and 2026-08-16 on ten fixtures.
    let mut evaluated_bytes = 0usize;
    let mut base_read_units = 0f64;
    let mut matched = Vec::new();
    let mut walked = Vec::new();

    // A continuation is owed whenever the read stopped because it hit the
    // limit, whether or not anything in the window matched. That is why a page
    // can come back short, or empty, and still carry a token. The exception is
    // a read of sort-key branches that ends on a key with no branch able to
    // hold one after it: DynamoDB hands back no token (#271, captured
    // eu-west-2 and us-east-1, 2026-10-23 to 2026-11-04: two OR'd sort-key
    // equalities under `Limit: 1` come back over two pages, not three, on a
    // table, an ALL GSI and under `ORDER BY sk DESC`, and a page ending on a
    // range's closed bound, `sk BETWEEN 'row-1' AND 'row-2'` or `sk <= 'row-2'`,
    // ended without one on every walk). A branch the read hasn't reached still
    // holds the token, whether a missing key or an empty range.
    // A page ending inside a range keeps it too: DynamoDB keeps it on most
    // reads and drops it on some, the same query either way (captured five
    // times in each region, 2026-11-04: `sk < 'row-2' OR sk > 'row-2'` kept it
    // on seven of ten walks), so the read keeps it every time.
    // A read that ends on its last matching row (see `ends_on_last_row`) owes
    // one only when the peek found a row after the page.
    let continues = match (limit, &last_evaluated) {
        (Some(lim), Some(stop)) if evaluated >= lim => {
            !peek
                || more_rows
                || (!to_last_row
                    && sort_keys
                        .branches
                        .iter()
                        .any(|branch| branch.extends_past(&stop.sk, forward)))
        }
        _ => false,
    };
    for (_, sk, json) in rows {
        // A row that will not deserialise is a storage fault, and it is reported
        // rather than walked past. Skipping it left the row counted in
        // `evaluated`, which paces the limit and mints the continuation, but out
        // of what the read is charged, so the two halves of the same page
        // disagreed about it. `actions::scan` reports the
        // same fault on the same JSON.
        let item: Item = serde_json::from_str(&json).map_err(|e| {
            DynoxideError::InternalServerError(format!("Bad item JSON in storage: {e}"))
        })?;
        // A row of the table itself is charged on its billed size, a vector at
        // four bytes per dimension (captured eu-west-2 and us-east-1,
        // 2026-10-23). An index row stays sized by its numbers.
        let bytes = if index.is_none() {
            crate::types::billed_item_size(&item, vector_defs)
        } else {
            crate::types::item_size(&item)
        };
        evaluated_bytes += bytes;
        if tally_rows {
            walked.push((item.get(read_pk).cloned(), bytes));
        }
        if let Some(charge) = charge.as_mut() {
            charge.record(&sk, bytes);
        }

        // The reach-back runs on every row walked, not on the rows the filter
        // keeps. Charging only the survivors made a filter that matched nothing
        // free, where AWS charged the same 4.5 on the table arm as the
        // unfiltered read of the same three rows. Captured eu-west-2 2026-08-17.
        //
        // Each reach-back is charged on the bytes of the base item it read, at
        // the request's consistency, and the per-row charges are summed rather
        // than the bytes. Three rows reaching back cost 1.5 on the table arm for
        // ~50 byte and ~3KB base items alike, 4.5 for ~9KB ones, and 9 for the
        // same 9KB rows under ConsistentRead. Summing the bytes first would
        // report 3.5 for the 9KB case, which is what the same rows cost read
        // straight from the table; the reach-back rounds per row instead.
        let full = if reach_back {
            fetch_base_item(storage, table, table_key_schema, &item).await?
        } else {
            None
        };
        if let Some(ref full) = full {
            base_read_units += crate::types::read_capacity_units_with_consistency(
                crate::types::billed_item_size(full, vector_defs),
                consistent_read,
            );
        }

        // The filter still reads the index row rather than the base item it
        // reached back for. That is what the index can evaluate, which is why a
        // keyed read naming an unprojected filter attribute is rejected outright
        // and an unkeyed one matches nothing. The reach-back serves the
        // projection, not the WHERE clause.
        if matches_where(&item, where_clause, parameters) {
            matched.push(full.unwrap_or(item));
        }
    }

    let read_units = match &charge {
        Some(charge) => charge.units(
            cursor,
            last_evaluated.as_ref().filter(|_| continues),
            forward,
        ),
        None => crate::types::read_capacity_units(evaluated_bytes),
    };

    Ok(Window {
        matched,
        last_evaluated,
        continues,
        evaluated_bytes,
        read_units,
        base_read_units,
        walked,
        scanned,
    })
}

/// Read the base table item an index row points at, for an LSI projection the
/// index cannot serve on its own.
///
/// `None` when the row is genuinely absent, which the caller answers from the
/// index row instead. A row that is present but will not deserialise is a
/// storage fault and is reported, the same way the index row itself is.
async fn fetch_base_item<S: StorageBackend>(
    storage: &S,
    table: DataTable<'_>,
    table_key_schema: &crate::actions::helpers::KeySchema,
    index_row: &Item,
) -> Result<Option<Item>> {
    let pk = index_row
        .get(&table_key_schema.partition_key)
        .and_then(|v| v.to_key_string())
        .unwrap_or_default();
    let sk = match table_key_schema.sort_key.as_deref() {
        Some(name) => index_row
            .get(name)
            .and_then(|v| v.to_key_string())
            .unwrap_or_default(),
        None => String::new(),
    };
    match storage.get_item(table, &pk, &sk).await? {
        Some(json) => Ok(Some(serde_json::from_str::<Item>(&json).map_err(|e| {
            DynoxideError::InternalServerError(format!("Bad item JSON in storage: {e}"))
        })?)),
        None => Ok(None),
    }
}

/// One partition of a read whose OR branches name more than one partition
/// key: its stored key, and the groups of the clause that name it.
struct PartitionRead {
    key: String,
    groups: Vec<Vec<Arc<WhereCondition>>>,
}

/// The partitions a clause's OR branches name between them, in the order of
/// their stored keys, when every branch pins the partition key with one `=`
/// or `IN` and they name more than one partition. `None` otherwise.
///
/// DynamoDB reads such a clause a partition at a time, each by the sort keys
/// its branches name: `(pk = 'z' AND sk = 'row-1') OR (pk = '0' AND sk =
/// 'row-1')` returns `0`'s row first, whatever order the branches are written
/// in, and `pk IN [...] AND sk = 'row-1'` reads the same keys the same way
/// (captured eu-west-2 and us-west-2, 30 November 2026).
fn partition_reads(
    where_clause: Option<&WhereClause>,
    read_pk: &str,
    read_sk: Option<&str>,
    parameters: &[AttributeValue],
) -> Option<Vec<PartitionRead>> {
    let wc = where_clause?;
    let groups = match read_sk {
        Some(sk) => read_groups(wc, read_pk, sk)?,
        None if wc.fully_expanded => std::borrow::Cow::Borrowed(wc.groups.as_slice()),
        None => std::borrow::Cow::Owned(key_groups(wc, read_pk, None).ok()?),
    };
    let mut by_key: std::collections::BTreeMap<String, Vec<Vec<Arc<WhereCondition>>>> =
        std::collections::BTreeMap::new();
    for group in groups.iter() {
        let mut pinning = group.iter().filter_map(|c| match &**c {
            WhereCondition::Comparison(cond)
                if names_attribute(&cond.path, read_pk) && cond.op == CompOp::Eq =>
            {
                Some(std::slice::from_ref(&cond.value))
            }
            WhereCondition::In(path, values) if names_attribute(path, read_pk) => {
                Some(values.as_slice())
            }
            _ => None,
        });
        let values = pinning.next()?;
        if pinning.next().is_some() {
            return None;
        }
        let mut keys = values
            .iter()
            .map(|v| resolve_value(v, parameters).ok()?.to_key_string())
            .collect::<Option<Vec<_>>>()?;
        keys.sort();
        keys.dedup();
        for key in keys {
            by_key.entry(key).or_default().push(group.clone());
        }
    }
    (by_key.len() > 1).then(|| {
        by_key
            .into_iter()
            .map(|(key, groups)| PartitionRead { key, groups })
            .collect()
    })
}

/// Read the partitions a clause's OR branches name, in order, each by the
/// sort keys its branches name, and keep the rows the whole clause accepts.
///
/// `limit` counts the rows read, and a key that finds nothing reads none: two
/// missing keys come back as one empty page with no token even under Limit 1.
/// A page that reaches its limit hands back a token while a row or a
/// partition is left to read, so the last key's page has none, and a missing
/// key in a later partition keeps it for one empty page. Each partition is
/// charged as a read of its own, its branches as a keyed read of one partition
/// charges them: a key costs half a unit, or one under ConsistentRead, found
/// or not, and a range what it found (captured eu-west-2 and us-west-2, 30
/// November 2026). A partition a page resumes in is charged only for what that
/// page reads from it.
///
/// `deferred` is the refusal of branches a global index can't read, because
/// they filter on an attribute it doesn't project. The other branches are
/// read first, the page that reaches their end hands back a token whatever
/// the limit, and the request that uses it is refused (captured eu-west-2 and
/// us-west-2, 30 November 2026).
#[allow(clippy::too_many_arguments)]
async fn read_partitions<S: StorageBackend>(
    storage: &S,
    table: DataTable<'_>,
    index: Option<&ResolvedIndex>,
    partitions: &[PartitionRead],
    where_clause: Option<&WhereClause>,
    parameters: &[AttributeValue],
    read_sk: Option<&str>,
    table_key_schema: &crate::actions::helpers::KeySchema,
    cursor: Option<&Cursor>,
    limit: Option<usize>,
    reach_back: bool,
    consistent_read: bool,
    vector_defs: &[crate::types::VectorIndex],
    deferred: Option<&str>,
) -> Result<Window> {
    let from = cursor.map(|c| c.pk.as_str());
    // The digest of the base key an index read stopped on, as `execute_select`
    // works it out for a read of one partition.
    let cursor_tie_hash = index.zip(cursor).and_then(|(idx, c)| {
        c.base_pk
            .as_deref()
            .zip(c.base_sk.as_deref())
            .map(|(base_pk, base_sk)| {
                idx.def.tie_hash(
                    &table_key_schema.partition_key,
                    table_key_schema.sort_key.as_deref(),
                    base_pk,
                    base_sk,
                )
            })
    });
    let todo: Vec<&PartitionRead> = partitions
        .iter()
        .filter(|part| from.is_none_or(|from| part.key.as_str() >= from))
        .collect();
    let mut remaining = limit;
    let mut matched = Vec::new();
    let mut read_any = false;
    let mut evaluated_bytes = 0usize;
    let mut base_read_units = 0f64;
    let mut read_units = 0f64;
    let mut last_evaluated: Option<Cursor> = None;
    let mut continues = false;
    for (at, part) in todo.iter().enumerate() {
        let resumes = cursor.filter(|c| c.pk == part.key && !c.at_partition_start());
        let plan = match read_sk {
            Some(sk) => sort_key_plan_of(&part.groups, sk, parameters),
            None => SortKeyPlan::default(),
        };
        let sk_params: Vec<&str> = plan.params.iter().map(String::as_str).collect();
        let params = crate::storage::QueryParams {
            sk_condition: plan.sql.as_deref(),
            sk_params: &sk_params,
            forward: true,
            // One row past the limit, to know whether the partition has more.
            limit: remaining.map(|r| r.saturating_add(1)),
            exclusive_start_sk: resumes.map(|c| c.sk.as_str()),
            exclusive_start_base_pk: resumes.and_then(|c| c.base_pk.as_deref()),
            exclusive_start_base_sk: resumes.and_then(|c| c.base_sk.as_deref()),
            exclusive_start_tie_hash: resumes.and(cursor_tie_hash.as_deref()),
        };
        let mut rows = match index {
            Some(idx) if idx.is_lsi => {
                storage
                    .query_lsi_items(&idx.table, &part.key, &params)
                    .await?
            }
            Some(idx) => {
                storage
                    .query_gsi_items(&idx.table, &part.key, &params)
                    .await?
            }
            None => storage.query_items(table, &part.key, &params).await?,
        };
        let more_here = remaining.is_some_and(|r| rows.len() > r);
        if let Some(r) = remaining {
            rows.truncate(r);
        }
        let mut charge = BranchCharge::new(&plan.branches);
        let mut bytes_here = 0usize;
        for (pk, sk, json) in &rows {
            let item: Item = serde_json::from_str(json).map_err(|e| {
                DynoxideError::InternalServerError(format!("Bad item JSON in storage: {e}"))
            })?;
            let bytes = if index.is_none() {
                crate::types::billed_item_size(&item, vector_defs)
            } else {
                crate::types::item_size(&item)
            };
            evaluated_bytes += bytes;
            bytes_here += bytes;
            read_any = true;
            charge.record(sk, bytes);
            last_evaluated = Some(cursor_at(pk, sk, &item, index.is_some(), table_key_schema));
            let full = if reach_back {
                fetch_base_item(storage, table, table_key_schema, &item).await?
            } else {
                None
            };
            if let Some(ref full) = full {
                base_read_units += crate::types::read_capacity_units_with_consistency(
                    crate::types::billed_item_size(full, vector_defs),
                    consistent_read,
                );
            }
            if matches_where(&item, where_clause, parameters) {
                matched.push(full.unwrap_or(item));
            }
        }
        let stop = last_evaluated.as_ref().filter(|_| more_here);
        let units = if plan.branches.is_empty() {
            if bytes_here > 0 {
                crate::types::read_capacity_units(bytes_here)
            } else {
                0.0
            }
        } else {
            charge.units_read(resumes, stop, true)
        };
        // A partition read from its start costs at least a unit.
        read_units += if resumes.is_some() {
            units
        } else {
            units.max(1.0)
        };
        if let Some(r) = remaining.as_mut() {
            *r -= rows.len();
            if *r == 0 {
                if more_here {
                    continues = true;
                } else if let Some(next) = todo.get(at + 1) {
                    // The partition is done: the next page starts at the next.
                    continues = true;
                    last_evaluated = Some(partition_start(&next.key, index.is_some()));
                }
                break;
            }
        }
    }
    // Every branch the index can read has been read.
    if let Some(refusal) = deferred
        && !continues
    {
        if cursor.is_some() && !read_any {
            return Err(DynoxideError::ValidationException(refusal.to_string()));
        }
        continues = true;
        if last_evaluated.is_none() {
            let last = partitions.last().map_or("", |part| part.key.as_str());
            last_evaluated = Some(partition_start(last, index.is_some()));
        }
    }
    Ok(Window {
        matched,
        last_evaluated,
        continues,
        evaluated_bytes,
        read_units: read_units.max(1.0),
        base_read_units,
        walked: Vec::new(),
        scanned: false,
    })
}

/// Where a read stopped: the row at `pk` and `sk`, with the base table key
/// when the read is of an index. An index entry always carries the base key,
/// whatever it projects; a hash-only base table stores the empty-string
/// default as the entry's table sort key.
fn cursor_at(
    pk: &str,
    sk: &str,
    item: &Item,
    index: bool,
    table_key_schema: &crate::actions::helpers::KeySchema,
) -> Cursor {
    let (base_pk, base_sk) = if index {
        let base_pk = item
            .get(&table_key_schema.partition_key)
            .and_then(|v| v.to_key_string());
        let base_sk = match table_key_schema.sort_key.as_deref() {
            Some(name) => item.get(name).and_then(|v| v.to_key_string()),
            None => Some(String::new()),
        };
        (base_pk, base_sk)
    } else {
        (None, None)
    };
    Cursor {
        pk: pk.to_string(),
        sk: sk.to_string(),
        base_pk,
        base_sk,
    }
}

/// A cursor at the start of the partition stored under `key`, which no stored
/// row can sit at: a table row read this way has a sort key, and an empty one
/// is refused, and an index row carries its table's partition key, which can't
/// be empty either.
fn partition_start(key: &str, index: bool) -> Cursor {
    Cursor {
        pk: key.to_string(),
        sk: String::new(),
        base_pk: index.then(String::new),
        base_sk: index.then(String::new),
    }
}

/// Where a page stopped: the storage keys of its last row.
///
/// An index read carries the base table key alongside the index key. Without
/// it the backend's cursor collapses to `(index_pk, index_sk)`, which cannot
/// advance past rows sharing an index key, and those rows are dropped with no
/// error. `src/actions/scan.rs` documents the same trap on its own cursor.
struct Cursor {
    pk: String,
    sk: String,
    base_pk: Option<String>,
    base_sk: Option<String>,
}

impl Cursor {
    /// Whether this is a [`partition_start`] rather than a row.
    fn at_partition_start(&self) -> bool {
        self.sk.is_empty() && self.base_pk.as_deref().is_none_or(str::is_empty)
    }
}

/// DynamoDB's refusal of a PartiQL read of a global secondary index whose key
/// has more than one partition key or sort key attribute. It names the table,
/// but only a read qualified with such an index is refused: the table itself
/// and its other indexes stay readable and writable (captured eu-west-2 and
/// us-east-1, 2026-10-09).
pub(crate) const MULTI_ATTRIBUTE_INDEX_REFUSAL: &str = "PartiQL statements cannot be executed \
on tables with multi-attribute HASH keys or multi-attribute RANGE keys.";

/// Refuse a read of `index_name` when that index's key has more than one
/// attribute on either side.
pub(crate) fn reject_multi_attribute_index(
    resolved: &ResolvedTable,
    index_name: &str,
) -> Result<()> {
    let multi_attribute = crate::actions::gsi::parse_gsi_defs(&resolved.meta)?
        .iter()
        .any(|g| g.index_name == index_name && (g.hash_attrs.len() > 1 || g.range_attrs.len() > 1));
    if multi_attribute {
        return Err(DynoxideError::ValidationException(
            MULTI_ATTRIBUTE_INDEX_REFUSAL.to_string(),
        ));
    }
    Ok(())
}

/// [`reject_multi_attribute_index`] for a statement refused before it is
/// parsed. A table that doesn't exist is left to the statement's own
/// rejection; any other failure to read it is passed on.
pub(crate) async fn reject_multi_attribute_index_by_name<S: StorageBackend>(
    storage: &S,
    table_name: &str,
    index_name: &str,
) -> Result<()> {
    match ResolvedTable::load(storage, table_name).await {
        Ok(resolved) => reject_multi_attribute_index(&resolved, index_name),
        Err(DynoxideError::ResourceNotFoundException(_)) => Ok(()),
        Err(other) => Err(other),
    }
}

/// Which index a qualified `SELECT` resolved to, and the keys to read it by.
struct ResolvedIndex {
    /// The index as `actions::gsi` parsed it. Held whole rather than copied
    /// field by field, so the projection rule stays in one place.
    def: crate::actions::gsi::IndexDef,
    is_lsi: bool,
    /// The SQLite table the index's entries are stored in.
    table: IndexTable<'static>,
}

impl ResolvedIndex {
    fn name(&self) -> &str {
        &self.def.index_name
    }

    fn pk_attr(&self) -> &str {
        &self.def.pk_attr
    }

    fn sk_attr(&self) -> Option<&str> {
        self.def.sk_attr.as_deref()
    }
}

impl ResolvedIndex {
    /// Whether an entry in this index carries `attr`, by the same rule
    /// `build_index_item` projects with.
    fn projects(&self, attr: &str, table_keys: &crate::actions::helpers::KeySchema) -> bool {
        self.def.projects(
            attr,
            &table_keys.partition_key,
            table_keys.sort_key.as_deref(),
        )
    }
}

/// The attribute a path names, ignoring any document navigation after it.
/// `address.city` and `tags[0]` are both carried by `address` and `tags`, and
/// a quoted `"a.b"` by `a.b`.
fn root_attribute(path: &str) -> std::borrow::Cow<'_, str> {
    if path.starts_with('"')
        && let Some(segments) = split_path_segments(path)
        && let Some(PathSegment::Key(name)) = segments.into_iter().next()
    {
        return name;
    }
    let end = path.find(['.', '[']).unwrap_or(path.len());
    std::borrow::Cow::Borrowed(&path[..end])
}

/// The path a WHERE condition on one path reads; `None` for a condition on
/// other operands, which narrows no key range.
fn condition_path(condition: &WhereCondition) -> Option<&str> {
    match condition {
        WhereCondition::Comparison(c) | WhereCondition::NotComparison(c) => Some(c.path.as_str()),
        WhereCondition::Exists(p)
        | WhereCondition::NotExists(p)
        | WhereCondition::BeginsWith(p, _)
        | WhereCondition::NotBeginsWith(p, _)
        | WhereCondition::Between(p, _, _)
        | WhereCondition::NotBetween(p, _, _)
        | WhereCondition::In(p, _)
        | WhereCondition::Contains(p, _)
        | WhereCondition::NotContains(p, _)
        | WhereCondition::IsMissing(p)
        | WhereCondition::IsNotMissing(p)
        | WhereCondition::IsType(p, _)
        | WhereCondition::IsNotType(p, _) => Some(p.as_str()),
        // Conditions on operands can name several paths, or none; see
        // `condition_paths`.
        WhereCondition::Compare(..)
        | WhereCondition::CompareBetween(..)
        | WhereCondition::CompareIn(..)
        | WhereCondition::AttributeType(..)
        | WhereCondition::Search(..)
        | WhereCondition::Not(_)
        | WhereCondition::Refused(_) => None,
    }
}

/// Every path a WHERE condition reads.
fn condition_paths(condition: &WhereCondition) -> Vec<&str> {
    fn operand_paths(operand: &Operand) -> Vec<&str> {
        match operand {
            Operand::Path(path) => vec![path.as_str()],
            Operand::Size(inner) => operand_paths(inner),
            Operand::Condition(inner) => condition_paths(inner),
            _ => Vec::new(),
        }
    }
    match condition {
        WhereCondition::Compare(left, _, right) => {
            [left, right].into_iter().flat_map(operand_paths).collect()
        }
        WhereCondition::CompareBetween(operand, low, high) => [operand, low, high]
            .into_iter()
            .flat_map(operand_paths)
            .collect(),
        WhereCondition::CompareIn(operand, list) => std::iter::once(operand)
            .chain(list)
            .flat_map(operand_paths)
            .collect(),
        WhereCondition::AttributeType(operand, _) => operand_paths(operand),
        WhereCondition::Search(_, first, second) => [first, second]
            .into_iter()
            .flat_map(operand_paths)
            .collect(),
        WhereCondition::Not(inner) => condition_paths(inner),
        other => condition_path(other).into_iter().collect(),
    }
}

/// Every attribute a WHERE clause reads.
fn where_attributes(where_clause: Option<&WhereClause>) -> Vec<String> {
    let Some(wc) = where_clause else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for condition in wc.tree.conditions() {
        for path in condition_paths(condition) {
            let root = root_attribute(path).to_string();
            if !out.contains(&root) {
                out.push(root);
            }
        }
    }
    out
}

/// Resolve a `"table"."index"` qualifier against the table's metadata.
///
/// The rejection deliberately does not name the index. `Query` and `Scan` build
/// `"... specified index: {name}"` through the helpers in `actions::gsi` and
/// `actions::lsi`, and AWS appends the name there but not on the PartiQL
/// surface, so reusing those helpers here would be wrong by exactly the suffix.
/// Captured eu-west-2 2026-08-15.
fn resolve_index(meta: &crate::storage::TableMetadata, index_name: &str) -> Result<ResolvedIndex> {
    if let Some(lsi) = crate::actions::lsi::parse_lsi_defs(meta)?
        .into_iter()
        .find(|l| l.index_name == index_name)
    {
        let table = meta.index_table(IndexKind::Lsi, index_name)?.into_owned();
        return Ok(ResolvedIndex {
            def: lsi,
            is_lsi: true,
            table,
        });
    }
    // An index that is still being created reads as one the table does not
    // have, as it does to Query and Scan, and falls through to that answer.
    if let Some(gsi) = crate::actions::gsi::find_readable_gsi(meta, index_name)? {
        let table = meta.index_table(IndexKind::Gsi, index_name)?.into_owned();
        return Ok(ResolvedIndex {
            def: gsi,
            is_lsi: false,
            table,
        });
    }
    // A vector index exists but no PartiQL read can address it, and DynamoDB
    // says so by type rather than reporting the index missing (captured
    // eu-west-2, 2026-08-11). Checked after the two reachable kinds so a
    // GSI or LSI qualifier never pays for parsing the vector definitions.
    if crate::actions::vector_index::parse_vector_defs(meta)?
        .iter()
        .any(|v| v.index_name == index_name)
    {
        return Err(DynoxideError::ValidationException(
            "Scan operation not supported on this index type".to_string(),
        ));
    }
    Err(DynoxideError::ValidationException(
        "The table does not have the specified index".to_string(),
    ))
}

/// A digest binding a continuation token to its statement and parameters.
/// DynamoDB binds it to the statement exactly as written, so that is what is
/// hashed, beside the parameters by value (see `hash_parameters`): a space, a
/// keyword's case, the projection or a map literal's key order changed between
/// pages is a different statement, and `0` and `0.0` are different parameters
/// (captured eu-west-2 and us-east-1, 2026-10-10). Tokens are ephemeral and
/// in-process, so the hash does not need to be stable across builds.
fn statement_fingerprint(written: &str, parameters: &[AttributeValue]) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    written.hash(&mut hasher);
    hash_parameters(parameters, &mut hasher);
    hasher.finish()
}

/// Feed a statement's parameters into a hasher as DynamoDB matches them when
/// a NextToken comes back (captured eu-west-2 and us-east-1, 2026-10-10):
///
/// - a number as the same decimal, value and scale both, as Java's
///   `BigDecimal.equals` compares them. The exponent's case, a `+` in the
///   exponent or in front, leading zeros and the sign of zero don't matter;
///   `1.0` is not `1`, `100` is not `1E2`, and `1.5E1` is `15`;
/// - a set as a set, in any order: a number set's members by value whatever
///   their scale, a string or binary set's exactly;
/// - anything else as sent, a map with its keys sorted so its digest doesn't
///   hang on the order its `HashMap` iterates in. A list or map parameter
///   never resumes a read anyway (see `execute_select`).
fn hash_parameters<H: std::hash::Hasher>(parameters: &[AttributeValue], hasher: &mut H) {
    use std::hash::Hash;
    parameters.len().hash(hasher);
    for parameter in parameters {
        match parameter {
            AttributeValue::N(n) => {
                "N".hash(hasher);
                decimal_identity(n).hash(hasher);
            }
            AttributeValue::NS(members) => {
                let mut values: Vec<String> = members
                    .iter()
                    .map(|n| crate::types::normalize_dynamo_number(n))
                    .collect();
                values.sort_unstable();
                "NS".hash(hasher);
                values.hash(hasher);
            }
            AttributeValue::SS(members) => {
                let mut members: Vec<&String> = members.iter().collect();
                members.sort_unstable();
                "SS".hash(hasher);
                members.hash(hasher);
            }
            AttributeValue::BS(members) => {
                let mut members: Vec<&Vec<u8>> = members.iter().collect();
                members.sort_unstable();
                "BS".hash(hasher);
                members.hash(hasher);
            }
            other => crate::canonical_json(other).hash(hasher),
        }
    }
}

/// A number as Java's `BigDecimal` holds it: its sign, its unscaled digits
/// without leading zeros, and its scale (the digits after the point less the
/// exponent). Zero has no sign. Text that isn't a number is kept whole, so it
/// matches only itself.
fn decimal_identity(n: &str) -> (bool, String, i64) {
    let negative = n.starts_with('-');
    let unsigned = n.trim_start_matches(['+', '-']);
    let (coefficient, exponent) = match unsigned.find(['e', 'E']) {
        Some(at) => match unsigned[at + 1..].parse::<i64>() {
            Ok(exponent) => (&unsigned[..at], exponent),
            Err(_) => return (false, n.to_string(), i64::MIN),
        },
        None => (unsigned, 0),
    };
    let (whole, fraction) = coefficient.split_once('.').unwrap_or((coefficient, ""));
    if !whole
        .chars()
        .chain(fraction.chars())
        .all(|c| c.is_ascii_digit())
    {
        return (false, n.to_string(), i64::MIN);
    }
    let digits: String = whole
        .chars()
        .chain(fraction.chars())
        .skip_while(|&d| d == '0')
        .collect();
    let scale = i64::try_from(fraction.len())
        .unwrap_or(i64::MAX)
        .saturating_sub(exponent);
    (negative && !digits.is_empty(), digits, scale)
}

/// Callers should treat this as opaque, but it is only base64 and anyone can
/// read it. It carries the last row's keys, which a projection may have been
/// asked to strip from the items - the same trade `LastEvaluatedKey` makes -
/// plus a fingerprint binding it to the statement that minted it. Nothing may
/// be inferred from its shape; it is free to change.
fn encode_next_token(table_name: &str, fingerprint: u64, stop: &Cursor) -> String {
    use base64::Engine;
    let payload = serde_json::json!({
        "t": table_name,
        "f": fingerprint,
        "pk": stop.pk,
        "sk": stop.sk,
        "bpk": stop.base_pk,
        "bsk": stop.base_sk,
    })
    .to_string();
    base64::engine::general_purpose::STANDARD.encode(payload)
}

/// The rejection for a well-formed token that belongs to a different request.
/// DynamoDB separates the two failure shapes: a token that cannot be read at
/// all is "Invalid NextToken", while one minted by a different table,
/// statement or parameters is "NextToken does not match request" (both
/// captured eu-west-2, 2026-07-29).
fn token_mismatch() -> DynoxideError {
    DynoxideError::ValidationException("NextToken does not match request".to_string())
}

/// Decode a token, rejecting one minted against a different table or a
/// different statement. A token is a position in one row walk; replayed into
/// another table, another WHERE clause or other parameters it would silently
/// skip rows, so a fingerprint mismatch is rejected the same way as a
/// cross-table replay, with DynamoDB's mismatch message rather than the
/// malformed-token one.
fn decode_next_token(token: &str, table_name: &str, fingerprint: u64) -> Result<Cursor> {
    use base64::Engine;
    let invalid = || DynoxideError::ValidationException("Invalid NextToken".to_string());
    let raw = base64::engine::general_purpose::STANDARD
        .decode(token)
        .map_err(|_| invalid())?;
    let value: serde_json::Value = serde_json::from_slice(&raw).map_err(|_| invalid())?;
    if value["t"].as_str() != Some(table_name) || value["f"].as_u64() != Some(fingerprint) {
        return Err(token_mismatch());
    }
    Ok(Cursor {
        pk: value["pk"].as_str().ok_or_else(invalid)?.to_string(),
        sk: value["sk"].as_str().ok_or_else(invalid)?.to_string(),
        base_pk: value["bpk"].as_str().map(str::to_string),
        base_sk: value["bsk"].as_str().map(str::to_string),
    })
}

/// The OR-groups a keyed read takes its sort-key ranges from. A clause too
/// wide to expand keeps only its common conditions in `groups`, which would
/// drop an OR of sort-key conditions beside the wide filter, so the read uses
/// the clause's key-only projection instead (captured eu-west-2 and
/// us-east-1, 2026-11-03: `pk = 'k' AND (sk = 'row-1' OR sk = 'row-2')`
/// beside nine wide filter pairs costs what the two keys cost). `None` when
/// even that projection is too large, which reads the whole partition.
fn read_groups<'a>(
    wc: &'a WhereClause,
    read_pk: &str,
    read_sk: &str,
) -> Option<std::borrow::Cow<'a, [Vec<Arc<WhereCondition>>]>> {
    if wc.fully_expanded {
        Some(std::borrow::Cow::Borrowed(&wc.groups))
    } else {
        key_groups(wc, read_pk, Some(read_sk))
            .ok()
            .map(std::borrow::Cow::Owned)
    }
}

/// How a keyed read of one partition bounds its sort key, worked out once
/// for the read, its paging and its charge.
#[derive(Default)]
struct SortKeyPlan {
    /// The union of the branch ranges, pushed down into the read. `None` reads
    /// the whole partition, as it does when any branch leaves the sort key
    /// unbounded. SQL OR naturally deduplicates rows in overlapping ranges and
    /// preserves cursors.
    sql: Option<String>,
    params: Vec<String>,
    /// Each distinct OR branch's bounds. Empty when the read isn't bounded.
    branches: Vec<SortKeyBranch>,
}

fn sort_key_plan(
    where_clause: Option<&WhereClause>,
    pk_name: &str,
    sk_name: Option<&str>,
    parameters: &[AttributeValue],
) -> SortKeyPlan {
    let (Some(wc), Some(sk)) = (where_clause, sk_name) else {
        return SortKeyPlan::default();
    };
    match read_groups(wc, pk_name, sk) {
        Some(groups) => sort_key_plan_of(&groups, sk, parameters),
        None => SortKeyPlan::default(),
    }
}

/// [`sort_key_plan`] for the groups a read of one partition is given.
fn sort_key_plan_of(
    groups: &[Vec<Arc<WhereCondition>>],
    sk: &str,
    parameters: &[AttributeValue],
) -> SortKeyPlan {
    let groups = expand_sort_key_ins(groups, sk).and_then(|groups| {
        groups
            .iter()
            .map(|group| translate_sk_conditions(group, sk, parameters))
            .collect::<Option<Vec<_>>>()
    });
    let Some(groups) =
        groups.filter(|groups| !groups.is_empty() && groups.iter().all(|g| !g.is_empty()))
    else {
        return SortKeyPlan::default();
    };
    let (sql, params) = sk_condition_groups_to_sql(&groups);
    let mut branches: Vec<SortKeyBranch> = Vec::new();
    for group in &groups {
        // In a set order, so the same range written two ways is one branch
        // and charged once.
        let mut bounds: Vec<SortKeyBound> = group.iter().flat_map(|c| c.bounds()).collect();
        bounds.sort();
        bounds.dedup();
        let branch = SortKeyBranch(bounds);
        if !branches.contains(&branch) {
            branches.push(branch);
        }
    }
    SortKeyPlan {
        sql,
        params,
        branches,
    }
}

/// Whether a read by partition key hands back no token on the page holding its
/// last matching row, as Query's does (#291, captured eu-west-2 and us-east-1,
/// 6 and 13 November 2026): read ascending, with nothing in the WHERE clause
/// but the partition key's equality and at most one sort key condition, which
/// is closed above (`BETWEEN`, `<=`, `<`, `=`), or on an index `>=` too. Two
/// conditions on the sort key are left out, as are a filter, an OR and a read
/// in descending order; they keep the trailing empty page. `begins_with` varies
/// on DynamoDB, so it is left out too and keeps the sort-key branch rule in
/// `evaluate_window`, which keeps the trailing page for it. A clause written
/// with a `NOT` anywhere is left out as well: DynamoDB scans `NOT NOT pk = 'k'`
/// and ends it on an empty page (captured 14 November 2026), though once the
/// `NOT`s are pushed down it reads as `pk = 'k'`. A table or index with no
/// sort key is left out too, and pages as it always has.
fn ends_on_last_row(
    where_clause: Option<&WhereClause>,
    read_pk: &str,
    read_sk: Option<&str>,
    parameters: &[AttributeValue],
    index: bool,
    forward: bool,
) -> bool {
    let Some(wc) = where_clause.filter(|wc| wc.fully_expanded && !written_with_not(&wc.written))
    else {
        return false;
    };
    let [group] = wc.groups.as_slice() else {
        return false;
    };
    let pins = group
        .iter()
        .filter(|cond| match &***cond {
            WhereCondition::Comparison(c) => {
                names_attribute(&c.path, read_pk) && c.op == CompOp::Eq
            }
            WhereCondition::In(path, values) => names_attribute(path, read_pk) && values.len() == 1,
            _ => false,
        })
        .count();
    let sk_conditions = match read_sk {
        Some(sk) => match translate_sk_conditions(group, sk, parameters) {
            Some(conditions) => conditions,
            None => return false,
        },
        // An index with no sort key, which has not been captured.
        None if index => return false,
        // A table with no sort key: DynamoDB hands back a token on the page
        // holding its item (captured 14 November 2026).
        None => return false,
    };
    if !forward || pins != 1 || group.len() != 1 + sk_conditions.len() {
        return false;
    }
    use ResolvedSortKeyCondition as Sk;
    match sk_conditions.as_slice() {
        [] => true,
        [Sk::Eq(..) | Sk::Lt(..) | Sk::Le(..) | Sk::Between(..)] => true,
        [Sk::Ge(..)] => index,
        _ => false,
    }
}

/// Whether a clause as written holds a `NOT` anywhere.
fn written_with_not(written: &WrittenClause) -> bool {
    let mut todo = vec![written];
    while let Some(written) = todo.pop() {
        match written {
            WrittenClause::Not(_) => return true,
            WrittenClause::And(terms) | WrittenClause::Or(terms) => todo.extend(terms),
            WrittenClause::Leaf(_) | WrittenClause::Operand(_) => {}
        }
    }
    false
}

/// Split each group's multi-value `IN` on the sort key into one group per
/// value, so the read, its charge and its paging treat `sk IN ['a', 'b']` as
/// `sk = 'a' OR sk = 'b'` (captured eu-west-2 and us-east-1, 2026-11-05: two
/// keys cost 2.0 under ConsistentRead either way, and under `Limit: 1` a
/// missing last key keeps the token for one empty page). A group with two
/// such lists takes every pairing of their values. Past the planner's group
/// budget the expansion gives up with `None`, which reads the whole partition
/// with the clause as its filter.
fn expand_sort_key_ins(
    groups: &[Vec<Arc<WhereCondition>>],
    sk_name: &str,
) -> Option<Vec<Vec<Arc<WhereCondition>>>> {
    let budget = crate::partiql::parser::MAX_OR_GROUPS;
    let mut out: Vec<Vec<Arc<WhereCondition>>> = Vec::with_capacity(groups.len());
    for group in groups {
        let mut expanded = vec![Vec::with_capacity(group.len())];
        for cond in group {
            match &**cond {
                WhereCondition::In(path, values)
                    if values.len() > 1 && names_attribute(path, sk_name) =>
                {
                    if out.len() + expanded.len().saturating_mul(values.len()) > budget {
                        return None;
                    }
                    expanded = expanded
                        .iter()
                        .flat_map(|prefix| {
                            values.iter().map(move |value| {
                                let mut next = prefix.clone();
                                next.push(Arc::new(WhereCondition::In(
                                    path.clone(),
                                    vec![value.clone()],
                                )));
                                next
                            })
                        })
                        .collect();
                }
                _ => expanded.iter_mut().for_each(|g| g.push(Arc::clone(cond))),
            }
        }
        out.extend(expanded);
    }
    (out.len() <= budget).then_some(out)
}

/// One OR branch's bounds on the stored sort key, which all hold.
#[derive(PartialEq)]
struct SortKeyBranch(Vec<SortKeyBound>);

impl SortKeyBranch {
    fn contains(&self, key: &str) -> bool {
        self.0.iter().all(|bound| bound.admits(key))
    }

    /// Whether the branch can hold a key beyond `key`, in the read's
    /// direction: its upper bounds reading forward, its lower ones backward.
    fn extends_past(&self, key: &str, forward: bool) -> bool {
        self.0.iter().all(|bound| match (forward, bound) {
            (true, SortKeyBound::Eq(b) | SortKeyBound::Lt(b) | SortKeyBound::Le(b)) => {
                b.as_str() > key
            }
            (true, SortKeyBound::Gt(_) | SortKeyBound::Ge(_)) => true,
            (false, SortKeyBound::Eq(b) | SortKeyBound::Gt(b) | SortKeyBound::Ge(b)) => {
                b.as_str() < key
            }
            (false, SortKeyBound::Lt(_) | SortKeyBound::Le(_)) => true,
        })
    }

    /// Whether the branch can hold a key at or before `key`, in the read's
    /// direction: its lower bounds reading forward, its upper ones backward.
    fn starts_by(&self, key: &str, forward: bool) -> bool {
        self.0.iter().all(|bound| match (forward, bound) {
            (true, SortKeyBound::Eq(b) | SortKeyBound::Ge(b)) => b.as_str() <= key,
            (true, SortKeyBound::Gt(b)) => b.as_str() < key,
            (true, SortKeyBound::Lt(_) | SortKeyBound::Le(_)) => true,
            (false, SortKeyBound::Eq(b) | SortKeyBound::Le(b)) => b.as_str() >= key,
            (false, SortKeyBound::Lt(b)) => b.as_str() > key,
            (false, SortKeyBound::Gt(_) | SortKeyBound::Ge(_)) => true,
        })
    }
}

/// What a keyed read of sort-key branches costs, gathered row by row.
///
/// Each branch is charged as one read: the rows it found rounded up on their
/// own, and a read unit for a branch the page reached that found nothing, a
/// missing key among them, on the table and on either kind of index (captured
/// eu-west-2 and us-east-1, 2026-11-03 and 2026-11-04: two small keys cost 2
/// consistent where the whole partition of three costs 1, `sk = 'row-0' OR
/// sk = 'row-2'` with only `row-2` stored costs 2, and `sk < 'row-0' OR
/// sk > 'row-2'` costs 2 for one row). An empty branch belongs to the page
/// that first reaches it: one the read stopped short of waits for the next
/// page, and one an earlier page already read into isn't charged again
/// (`sk < 'row-2' OR sk > 'row-2'` under `Limit: 1` costs 0.5 a page).
struct BranchCharge<'a> {
    branches: &'a [SortKeyBranch],
    /// What each branch's rows weighed. A stored row always weighs something,
    /// so zero means the branch found nothing.
    bytes: Vec<usize>,
    /// Rows outside every branch, rounded up together.
    stray: usize,
}

impl<'a> BranchCharge<'a> {
    fn new(branches: &'a [SortKeyBranch]) -> Self {
        Self {
            branches,
            bytes: vec![0; branches.len()],
            stray: 0,
        }
    }

    fn record(&mut self, sk: &str, bytes: usize) {
        match self.branches.iter().position(|b| b.contains(sk)) {
            Some(i) => self.bytes[i] += bytes,
            None => self.stray += bytes,
        }
    }

    /// Strongly consistent units for a page read after `cursor`, ending at
    /// `stop` when it continues.
    fn units(&self, cursor: Option<&Cursor>, stop: Option<&Cursor>, forward: bool) -> f64 {
        self.units_read(cursor, stop, forward).max(1.0)
    }

    /// [`Self::units`] without the one unit a read costs however little it
    /// finds: zero when the page found nothing and reached no branch.
    fn units_read(&self, cursor: Option<&Cursor>, stop: Option<&Cursor>, forward: bool) -> f64 {
        let reached = |branch: &SortKeyBranch| {
            cursor.is_none_or(|c| !branch.starts_by(&c.sk, forward))
                && stop.is_none_or(|stop| branch.starts_by(&stop.sk, forward))
        };
        let units: f64 = self
            .branches
            .iter()
            .zip(&self.bytes)
            .map(|(branch, &bytes)| {
                if bytes > 0 {
                    crate::types::read_capacity_units(bytes)
                } else if reached(branch) {
                    1.0
                } else {
                    0.0
                }
            })
            .sum();
        let stray = if self.stray > 0 {
            crate::types::read_capacity_units(self.stray)
        } else {
            0.0
        };
        units + stray
    }
}

/// Translate a single AND-group's sort-key conditions into the resolved form
/// the Query action feeds its SQL builder, so a pk-bound SELECT reads only the
/// key-condition range and `limit` paces the way DynamoDB's does.
///
/// All or nothing: `None` unless every condition on the sort-key attribute is
/// one a key condition can express (`=`, `<`, `<=`, `>`, `>=`, BETWEEN,
/// begins_with) with operands that resolve to key-typed scalars. A partial
/// translation would narrow the read incorrectly, whereas falling back to the
/// unfiltered partition read stays correct because `matches_where` still runs
/// on every row. Conditions on other attributes are ignored here and keep
/// filtering post-read.
fn translate_sk_conditions(
    group: &[Arc<WhereCondition>],
    sk_name: &str,
    parameters: &[AttributeValue],
) -> Option<Vec<ResolvedSortKeyCondition>> {
    let mut resolved = Vec::new();
    for cond in group {
        match &**cond {
            WhereCondition::Comparison(c) if names_attribute(&c.path, sk_name) => {
                let value = resolve_value(&c.value, parameters).ok()?;
                value.to_key_string()?;
                let sk = sk_name.to_string();
                resolved.push(match c.op {
                    CompOp::Eq => ResolvedSortKeyCondition::Eq(sk, value),
                    CompOp::Lt => ResolvedSortKeyCondition::Lt(sk, value),
                    CompOp::Le => ResolvedSortKeyCondition::Le(sk, value),
                    CompOp::Gt => ResolvedSortKeyCondition::Gt(sk, value),
                    CompOp::Ge => ResolvedSortKeyCondition::Ge(sk, value),
                    // Not-equal is not a key condition; a range read cannot
                    // express it.
                    CompOp::Ne => return None,
                });
            }
            WhereCondition::Between(path, lo, hi) if names_attribute(path, sk_name) => {
                let lo = resolve_value(lo, parameters).ok()?;
                let hi = resolve_value(hi, parameters).ok()?;
                lo.to_key_string()?;
                hi.to_key_string()?;
                resolved.push(ResolvedSortKeyCondition::Between(
                    sk_name.to_string(),
                    lo,
                    hi,
                ));
            }
            WhereCondition::BeginsWith(path, prefix) if names_attribute(path, sk_name) => {
                let prefix = resolve_value(prefix, parameters).ok()?;
                prefix.to_key_string()?;
                resolved.push(ResolvedSortKeyCondition::BeginsWith(
                    sk_name.to_string(),
                    prefix,
                ));
            }
            // An IN with one value is read as `=`, as DynamoDB reads it.
            // Captured eu-west-2 and us-east-1, 2026-10-10, for the sort key
            // through BatchExecuteStatement and ExecuteTransaction; the
            // ExecuteStatement charge is inferred from those.
            WhereCondition::In(path, values)
                if names_attribute(path, sk_name) && values.len() == 1 =>
            {
                let value = resolve_value(&values[0], parameters).ok()?;
                value.to_key_string()?;
                resolved.push(ResolvedSortKeyCondition::Eq(sk_name.to_string(), value));
            }
            // Any other condition shape on the sort key (IN, contains, a
            // negated comparison, negated begins_with, the existence checks) has
            // no key-condition equivalent, so nothing at all is pushed down for
            // the sort key. A negated comparison in particular must never drive
            // the read: it keeps rows that have no sort key value to compare,
            // and a range read cannot express that.
            // A search on other operands that names the sort key is a filter,
            // and drives nothing either.
            WhereCondition::Search(..)
                if condition_paths(cond)
                    .into_iter()
                    .any(|path| names_attribute(path, sk_name)) =>
            {
                return None;
            }
            WhereCondition::NotComparison(crate::partiql::parser::Condition { path, .. })
            | WhereCondition::NotBeginsWith(path, _)
            | WhereCondition::In(path, _)
            | WhereCondition::Contains(path, _)
            | WhereCondition::Exists(path)
            | WhereCondition::NotExists(path)
            | WhereCondition::IsMissing(path)
            | WhereCondition::IsNotMissing(path)
            | WhereCondition::IsType(path, _)
            | WhereCondition::IsNotType(path, _)
                if names_attribute(path, sk_name) =>
            {
                return None;
            }
            _ => {}
        }
    }
    Some(resolved)
}

/// An index filter is keyed for a single pinned group (including IN), or
/// when every OR branch pins the same partitions. Different partitions retain
/// the scan behaviour captured in August; the shared-partition case was
/// captured in eu-west-2 and us-east-1 on 2026-10-23 (#272), and a shared
/// multi-value `IN` on 2026-11-03 (`g IN ['k', 'a'] AND (x = 1 OR x = 2)` is
/// refused as `g IN ['k', 'a'] AND x = 1` is).
///
/// In each of those the partition key is pinned beside the OR, joined to it
/// by AND. On a local index, pinned only inside the branches it is not a key
/// condition beside the filter, and the filter is not refused:
/// `(pk = 'P' AND lsk = 1 AND x = 'a') OR (pk = 'P' AND lsk = 3 AND y = 'b')`
/// runs on a local index that does not carry `x`. The first branch is tested
/// against the index's copy of the row, where `x` is absent, and matches
/// nothing though the table's item holds `x = 'a'` (run on DynamoDB in
/// eu-west-2, 2026-11-29). Every other clause that pins a local index's
/// partition key only inside its branches is taken to follow, and none was
/// run: both branches filtering on what the index lacks, three branches, a
/// range on the index's sort key in a branch, an OR nested in a branch, and a
/// test that passes for an absent attribute (`attribute_not_exists(x)`,
/// `x IS MISSING`, `x <> 'a'`), which then returns the row.
///
/// On a global index neither answer was captured for the branches-only
/// clause, and it is refused as it always was.
fn keys_index(
    where_clause: Option<&WhereClause>,
    pk_name: &str,
    parameters: &[AttributeValue],
    is_lsi: bool,
) -> bool {
    let Some(wc) = where_clause else {
        return false;
    };
    if wc.groups.len() != 1 {
        let pinned_beside_the_or = || {
            top_level_conditions(&wc.written)
                .into_iter()
                .any(|c| match &**c {
                    WhereCondition::Comparison(cond) => {
                        names_attribute(&cond.path, pk_name) && cond.op == CompOp::Eq
                    }
                    WhereCondition::In(path, _) => names_attribute(path, pk_name),
                    _ => false,
                })
        };
        return (pk_in_every_group(wc, pk_name, parameters).is_some()
            || same_partitions_in_every_group(wc, pk_name, parameters))
            && (!is_lsi || pinned_beside_the_or());
    }
    wc.groups[0].iter().any(|c| match &**c {
        WhereCondition::Comparison(cond) => {
            names_attribute(&cond.path, pk_name) && cond.op == CompOp::Eq
        }
        WhereCondition::In(path, _) => names_attribute(path, pk_name),
        _ => false,
    })
}

/// Whether every group pins the partition key to the same set of stored
/// keys, through one `=` or `IN` each: `pk IN ['a', 'b'] AND (x = 1 OR x = 2)`
/// flattens to two groups that both name partitions `a` and `b`.
fn same_partitions_in_every_group(
    wc: &WhereClause,
    pk_name: &str,
    parameters: &[AttributeValue],
) -> bool {
    let partitions = |group: &[Arc<WhereCondition>]| -> Option<Vec<String>> {
        let mut pinning = group.iter().filter_map(|c| match &**c {
            WhereCondition::Comparison(cond)
                if names_attribute(&cond.path, pk_name) && cond.op == CompOp::Eq =>
            {
                Some(std::slice::from_ref(&cond.value))
            }
            WhereCondition::In(path, values) if names_attribute(path, pk_name) => {
                Some(values.as_slice())
            }
            _ => None,
        });
        let values = pinning.next()?;
        if pinning.next().is_some() {
            return None;
        }
        let mut keys = values
            .iter()
            .map(|v| resolve_value(v, parameters).ok()?.to_key_string())
            .collect::<Option<Vec<_>>>()?;
        keys.sort();
        keys.dedup();
        Some(keys)
    };
    let Some((first, rest)) = wc.groups.split_first() else {
        return false;
    };
    let Some(shared) = partitions(first) else {
        return false;
    };
    rest.iter()
        .all(|group| partitions(group).as_ref() == Some(&shared))
}

/// The one value every group of a clause pins the partition key to, when
/// they all pin the same one: `pk = 'a' AND (x = 1 OR x = 2)` flattens to two
/// groups that both name partition `a`. A partition pinned this way is read
/// by key, with the full WHERE clause kept as a post-read filter.
fn pk_in_every_group<'a>(
    wc: &'a WhereClause,
    pk_name: &str,
    parameters: &[AttributeValue],
) -> Option<&'a PartiqlValue> {
    let (first, rest) = wc.groups.split_first()?;
    let value = group_pk_value(first, pk_name, parameters)?;
    rest.iter()
        .all(|group| {
            group_pk_value(group, pk_name, parameters)
                .is_some_and(|other| same_partition_value(value, other, parameters))
        })
        .then_some(value)
}

/// Compare resolved storage keys so separate placeholders and equivalent
/// numeric spellings name the same partition. Identical syntax also keeps
/// unresolved values on their existing validation path.
fn same_partition_value(
    left: &PartiqlValue,
    right: &PartiqlValue,
    parameters: &[AttributeValue],
) -> bool {
    if left == right {
        return true;
    }
    let stored = |value| resolve_value(value, parameters).ok()?.to_key_string();
    match (stored(left), stored(right)) {
        (Some(left), Some(right)) => left == right,
        _ => false,
    }
}

/// The one value a group pins the partition key to, as `pk_in_every_group`
/// reads it.
fn group_pk_value<'a>(
    group: &'a [Arc<WhereCondition>],
    pk_name: &str,
    parameters: &[AttributeValue],
) -> Option<&'a PartiqlValue> {
    let mut pinning = group.iter().filter_map(|c| match &**c {
        WhereCondition::Comparison(cond)
            if names_attribute(&cond.path, pk_name) && cond.op == CompOp::Eq =>
        {
            Some(std::slice::from_ref(&cond.value))
        }
        WhereCondition::In(path, values) if names_attribute(path, pk_name) => {
            Some(values.as_slice())
        }
        _ => None,
    });
    // An IN with several values names several partitions; it stays a scan.
    let [value] = pinning.next()? else {
        return None;
    };
    pinning
        .all(|other| matches!(other, [other] if same_partition_value(value, other, parameters)))
        .then_some(value)
}

/// A table's metadata and its parsed key schema, worked out once.
///
/// The key schema is the half worth carrying. Metadata is answered from a cache
/// on the native backend and crosses the bridge on wasm, but the key schema is
/// parsed out of JSON on every call on both, and nothing keeps the parsed form.
///
/// A batch resolves this before any of its statements run and every statement
/// then works from it, so `require_table` no longer runs per statement and a
/// table altered or dropped part way through a batch is served from the
/// snapshot taken at the start of it. The window is one request wide and
/// DynamoDB promises nothing across the members of a batch, so this is recorded
/// rather than closed.
pub struct ResolvedTable {
    pub meta: crate::storage::TableMetadata,
    pub key_schema: crate::actions::helpers::KeySchema,
    /// The table this was resolved from, so a caller handing it to
    /// [`execute_written_page`] alongside a statement against another table
    /// can be spotted rather than obeyed.
    pub table_name: String,
}

impl ResolvedTable {
    pub async fn load<S: StorageBackend>(storage: &S, table_name: &str) -> Result<Self> {
        let meta = require_table(storage, table_name).await?;
        let key_schema = crate::actions::helpers::parse_key_schema(&meta)?;
        Ok(Self {
            meta,
            key_schema,
            table_name: table_name.to_string(),
        })
    }
}

/// The `(table, pk, sk)` a statement targets, given its table already resolved.
///
/// For duplicate detection across a batch. `None` when the statement does not
/// resolve to a single item, which covers a `SELECT` spanning a partition and
/// anything whose key cannot be read off the statement. A `SELECT` naming every
/// key attribute does resolve, and AWS rejects a batch carrying two of them
/// against one item just as it does for writes.
///
/// The result is a tuple rather than a joined string. Joining on a delimiter is
/// not injective once a key value contains it: `pk='a#b', sk='c'` and
/// `pk='a', sk='b#c'` render alike, and AWS accepts that pair as two distinct
/// items.
///
/// Both batch surfaces resolve a table once and then ask this of every statement
/// against it, because the metadata and the key schema are per table while the
/// key is per statement. A statement whose key cannot be read yields `None` and
/// is left to fail on its own terms during execution rather than surfacing here
/// as a duplicate-detection failure.
///
/// The table name comes off the resolution rather than being passed alongside
/// it, so the two cannot disagree about which table the key belongs to.
pub fn statement_target_in(
    stmt: &Statement,
    parameters: &[AttributeValue],
    resolved: &ResolvedTable,
) -> Option<(String, String, String)> {
    statement_key(stmt, parameters, &resolved.key_schema)
        .map(|(pk, sk)| (resolved.table_name.clone(), pk, sk))
}

/// The single item a statement names, read off an already-parsed key schema.
fn statement_key(
    stmt: &Statement,
    parameters: &[AttributeValue],
    key_schema: &crate::actions::helpers::KeySchema,
) -> Option<(String, String)> {
    let key_of = |source: &dyn Fn(&str) -> Option<AttributeValue>| -> Option<(String, String)> {
        let pk = source(&key_schema.partition_key)?.to_key_string()?;
        let sk = match key_schema.sort_key {
            Some(ref name) => source(name)?.to_key_string()?,
            None => String::new(),
        };
        Some((pk, sk))
    };

    // A SELECT's key may be pinned by `=` or by an IN with one value, which
    // DynamoDB treats as the same item (captured eu-west-2 and us-east-1,
    // 2026-10-10: `pk IN ['a']` twice, or beside `pk = 'a'`, is a duplicate).
    let from_where = |where_clause: &Option<WhereClause>| -> Option<(String, String)> {
        let wc = where_clause.as_ref()?;
        key_of(&|name: &str| {
            find_key_value_in_groups(&wc.groups, name)
                .and_then(|value| resolve_value(value, parameters).ok())
        })
    };

    // An UPDATE or DELETE writes the item its top-level key equalities name,
    // so that is the item it holds in the transaction: in
    // `(pk = 'b' OR x = 1) AND pk = 'a'` the OR group is a condition on item
    // a, not a second key (captured eu-west-2 and us-east-1, 2026-10-10).
    // Equalities that disagree name no item here; the statement refuses
    // itself for them.
    let from_top_level = |where_clause: &Option<WhereClause>| -> Option<(String, String)> {
        let wc = where_clause.as_ref()?;
        key_of(&|name: &str| {
            let mut values = wc
                .top_level_equalities
                .iter()
                .filter(|cond| names_attribute(&cond.path, name))
                .map(|cond| resolve_value(&cond.value, parameters).ok());
            let first = values.next()??;
            let first_key = first.to_key_string();
            if values.any(|v| v.and_then(|v| v.to_key_string()) != first_key) {
                return None;
            }
            Some(first)
        })
    };

    match stmt {
        Statement::Insert { item, .. } => key_of(&|name: &str| {
            item.get(name)
                .and_then(|v| resolve_value(v, parameters).ok())
        }),
        // An EXISTS checks one item, named as a write names the item it
        // writes.
        Statement::Update { where_clause, .. }
        | Statement::Delete { where_clause, .. }
        | Statement::Exists { where_clause, .. } => from_top_level(where_clause),
        // A SELECT resolves only when its WHERE pins every key attribute; one
        // spanning a partition yields nothing and takes no part in the check.
        Statement::Select { where_clause, .. } => from_where(where_clause),
    }
}

/// An INSERT's item with its parameters filled in.
fn resolve_insert_item(
    item_template: &HashMap<String, PartiqlValue>,
    parameters: &[AttributeValue],
) -> Result<Item> {
    let mut item = HashMap::new();
    for (k, v) in item_template {
        let resolved = match v {
            PartiqlValue::Literal(av) => av.clone(),
            PartiqlValue::Parameter(idx) => parameters.get(*idx).cloned().ok_or_else(|| {
                DynoxideError::ValidationException(format!(
                    "Parameter index {idx} out of range (have {} parameters)",
                    parameters.len()
                ))
            })?,
        };
        item.insert(k.clone(), resolved);
    }
    Ok(item)
}

/// Returns what the insert consumed. An `if_not_exists` duplicate makes it a
/// no-op, which carries no images and no index units.
#[allow(clippy::too_many_arguments)]
async fn execute_insert<S: StorageBackend>(
    storage: &S,
    table_name: &str,
    item_template: &HashMap<String, PartiqlValue>,
    parameters: &[AttributeValue],
    if_not_exists: bool,
    capacity_mode: Option<&str>,
    resolved: Option<&ResolvedTable>,
    held_back: HeldBack<'_>,
) -> Result<WriteCapacity> {
    let mut item = resolve_insert_item(item_template, parameters)?;

    // Resolved by the caller when a preparation pass already did it, which is
    // what stops a batch reading the same table's metadata and parsing the same
    // key schema once per statement on top of once per batch member.
    let owned;
    let resolved = match resolved {
        Some(r) => r,
        None => {
            owned = ResolvedTable::load(storage, table_name).await?;
            &owned
        }
    };
    let meta = &resolved.meta;
    let key_schema = &resolved.key_schema;

    // A key of the wrong type, or of a type no key can have, is refused in
    // PartiQL's words ahead of PutItem's key checks (captured eu-west-2 and
    // us-east-1, 2026-10-09).
    let keys = std::iter::once((
        &key_schema.partition_key,
        Some(&key_schema.partition_key_type),
    ))
    .chain(
        key_schema
            .sort_key
            .as_ref()
            .map(|sk| (sk, key_schema.sort_key_type.as_ref())),
    );
    for (name, declared) in keys {
        if let Some(value) = item.get(name)
            && typed_key(value, name, declared).is_err()
        {
            return Err(DynoxideError::ValidationException(format!(
                "Key attribute's data type should match its data type in table's schema: Key {name}"
            )));
        }
    }

    // Validate keys present
    crate::actions::helpers::validate_item_keys(&item, key_schema, meta)?;
    // An item exactly at the nesting limit is a duplicate first when its key
    // is taken, and otherwise gets PartiQL's short message, so the item checks,
    // which would give the long one, are held back for it (captured eu-west-2,
    // 2026-10-09).
    let at_the_limit = item_nested_to_the_limit(&item);
    if !at_the_limit {
        crate::validation::validate_item_attribute_values(&item)?;
    }

    // Deduplicate sets
    crate::validation::normalize_item_sets(&mut item);

    // TODO: validation must precede this call -- if reaching this line, caller has already validated keys.
    let (pk, sk) = crate::actions::helpers::extract_key_strings(&item, key_schema)?;

    // PartiQL INSERT must reject duplicates (unlike PutItem which overwrites)
    let existing = storage.get_item(meta.data_table(), &pk, &sk).await?;
    if existing.is_some() {
        if if_not_exists {
            // Silently succeed, writing nothing and touching no index. The
            // table still has to be named, or the no-op lands in a bucket
            // keyed on the empty string and surfaces as a nameless entry.
            return Ok(WriteCapacity::new(
                table_name,
                None,
                None,
                HashMap::new(),
                HashMap::new(),
            ));
        }
        return Err(DynoxideError::DuplicateItemException(
            "Duplicate primary key exists in table".to_string(),
        ));
    }
    if at_the_limit {
        return Err(nested_to_the_limit());
    }

    let item_json = serde_json::to_string(&item)
        .map_err(|e| DynoxideError::InternalServerError(e.to_string()))?;

    // An INSERT is held to the same flat limit as PutItem, and reports it in the
    // same words. Captured against eu-west-2, where the ceiling is 409,600 on
    // the item itself.
    let flat_size = crate::types::item_size(&item);
    if flat_size > crate::types::MAX_ITEM_SIZE {
        return Err(DynoxideError::ValidationException(
            "Item size has exceeded the maximum allowed size".to_string(),
        ));
    }
    // Two limits taken from PutItem and BatchWriteItem, where DynamoDB was
    // captured holding them in eu-west-2 on 2026-11-29; an INSERT was not
    // captured. Both are checked last, once nothing else is wrong with the
    // statement, and before it writes anything: the item's entries in the
    // table's local secondary indexes count towards its 400KB, in the words
    // of an INSERT over 400KB, and a secondary index key value is held to the
    // size of a key.
    let over_a_limit = if crate::actions::helpers::over_limit_with_local_index_entries(
        &item, flat_size, meta, key_schema,
    )? {
        Some(DynoxideError::ValidationException(
            "Item size has exceeded the maximum allowed size".to_string(),
        ))
    } else {
        crate::actions::helpers::refuse_oversized_index_keys(&item, meta, key_schema, None).err()
    };
    if let Some(refusal) = over_a_limit {
        return refuse_or_hold(refusal, held_back, table_name);
    }
    // What the row records and the write is charged: the billed size, with a
    // vector attribute at 4 bytes per dimension.
    let vector_defs = crate::actions::vector_index::parse_vector_defs(meta)?;
    let item_size = crate::types::billed_item_size(&item, &vector_defs);

    let old_json = storage
        .put_item(meta.data_table(), &pk, &sk, &item_json, item_size)
        .await?;

    let old_item: Option<Item> = old_json.as_ref().and_then(|j| serde_json::from_str(j).ok());

    let target = crate::actions::gsi::IndexWrite {
        meta,
        pk: &pk,
        sk: &sk,
        pk_attr: &key_schema.partition_key,
        sk_attr: key_schema.sort_key.as_deref(),
        old_item: old_item.as_ref(),
        capacity_mode,
    };

    let gsi_units =
        crate::actions::gsi::maintain_gsis_after_write(storage, meta, &target, &item).await?;

    let lsi_units =
        crate::actions::lsi::maintain_lsis_after_write(storage, meta, &target, &item).await?;

    // Vector index maintenance
    let vector_bytes = crate::actions::vector_index::maintain_vector_indexes_after_write(
        storage, meta, &target, &item,
    )
    .await?;

    // Stream record
    crate::streams::record_stream_event(storage, meta, old_item.as_ref(), Some(&item)).await?;

    // An INSERT rejects an existing key above, so there is never an old image
    // here; `old_item` only ever comes back empty.
    Ok(WriteCapacity::new(
        table_name,
        old_item
            .as_ref()
            .map(|old| crate::types::billed_item_size(old, &vector_defs)),
        Some(item_size),
        gsi_units,
        lsi_units,
    )
    .with_vector_bytes(vector_bytes))
}

/// Applies an UPDATE and returns the `RETURNING` projection (or `None` when the
/// statement carried no `RETURNING` clause) and what the write consumed. An
/// update that resolves to an empty item is skipped and carries no images.
#[allow(clippy::too_many_arguments)]
async fn execute_update<S: StorageBackend>(
    storage: &S,
    table_name: &str,
    set_clauses: &[crate::partiql::parser::SetClause],
    remove_paths: &[String],
    where_clause: Option<&WhereClause>,
    parameters: &[AttributeValue],
    returning: Option<ReturningVariant>,
    capacity_mode: Option<&str>,
    resolved: Option<&ResolvedTable>,
    old_on_condition_failure: bool,
    item_fault: Option<&mut Option<ItemFault>>,
    held_back: HeldBack<'_>,
) -> Result<(Option<Item>, WriteCapacity)> {
    // Resolved by the caller when a preparation pass already did it, which is
    // what stops a batch reading the same table's metadata and parsing the same
    // key schema once per statement on top of once per batch member.
    let owned;
    let resolved = match resolved {
        Some(r) => r,
        None => {
            owned = ResolvedTable::load(storage, table_name).await?;
            &owned
        }
    };
    let meta = &resolved.meta;
    let key_schema = &resolved.key_schema;

    // WHERE clause is required for UPDATE to identify the item
    let wc = where_clause.ok_or_else(mandatory_key_equality)?;

    // An UPDATE addresses one item, named by the clause's top-level key
    // equalities: see `single_item_key`.
    let (pk_str, sk_str) = single_item_key(wc, key_schema, parameters)?;

    // A key attribute can't be set or removed: the item would be stored under
    // its old key with another key value in it. Refused in UpdateItem's words
    // before the item is read, so a missing item or a false condition makes no
    // difference (captured eu-west-2 and us-east-1, 10 October 2026). A path
    // into a key, `pk.x` or `pk[0]`, is an update of that key too, and with
    // both keys named the sort key is the one reported, whichever is written
    // first (captured eu-west-2, 2026-11-11).
    let roots: Vec<_> = set_clauses
        .iter()
        .map(|clause| root_attribute(&clause.path))
        .chain(remove_paths.iter().map(|path| root_attribute(path)))
        .collect();
    let updated_key = key_schema
        .sort_key
        .iter()
        .chain(std::iter::once(&key_schema.partition_key))
        .find(|key| roots.iter().any(|root| root == key.as_str()));
    if let Some(key) = updated_key {
        return Err(crate::actions::helpers::key_attribute_update_refusal(key));
    }

    // No two paths of one statement may overlap, the later clause being `path
    // one`. Refused before the item is read, as UpdateItem refuses it.
    reject_overlapping_paths(set_clauses, remove_paths)?;

    // Get existing item
    let existing_json = storage
        .get_item(meta.data_table(), &pk_str, &sk_str)
        .await?;
    let mut item: Item = existing_json
        .as_ref()
        .and_then(|j| serde_json::from_str(j).ok())
        .unwrap_or_default();

    let old_item = item.clone();

    // PartiQL UPDATE is not an upsert: the target item must already exist, so a
    // missing item fails ConditionalCheckFailedException and creates nothing.
    // Non-key WHERE predicates act as a further condition on the existing item;
    // if that predicate is false the update fails the same way, carrying the
    // item when it was asked for. Neither writes.
    if existing_json.is_none() {
        return Err(DynoxideError::ConditionalCheckFailedException(
            "The conditional request failed".to_string(),
            None,
        ));
    }
    if !matches_where(&old_item, where_clause, parameters) {
        return Err(DynoxideError::ConditionalCheckFailedException(
            "The conditional request failed".to_string(),
            old_on_condition_failure.then_some(old_item),
        ));
    }

    let before_item = item.clone();

    // Every SET value is worked out from the item as it was, so `SET a = 1, b = a
    // + 1` reads the old `a`, or finds none (eu-west-2, 18 October 2026).
    // They are written in path order, as UpdateItem writes them, so two SETs
    // past the end of a list append in the order of their indexes (eu-west-2
    // and us-east-1, 20 October 2026). A SET that removes its path is taken out
    // with the REMOVEs.
    //
    // A literal or parameter of the wrong type in any SET is refused first,
    // then every attribute the SETs read is resolved, and only then is a sum
    // past what a number holds refused (captured eu-west-2, 12 November 2026:
    // `SET a = nope, z = 'a' + 1` names `+`, and `SET a =
    // 99999999999999999999999999999999999999 + 9, z = nope` is the missing
    // attribute).
    for clause in set_clauses {
        check_fixed_value(&clause.value, parameters)?;
    }
    // From here the statement is applied to the item it read. A refusal for
    // what the item holds is noted for the caller by its kind.
    let mut fault = None;
    let applied = (|| -> Result<()> {
        let mut found = SetFindings::default();
        let mut writes = Vec::with_capacity(set_clauses.len());
        for clause in set_clauses {
            let value = resolve_set_value(&clause.value, &before_item, parameters, &mut found);
            if value.is_err() && found.mistyped {
                fault = Some(ItemFault::Operand);
            }
            writes.push((element_path(&clause.path), &clause.path, value?));
        }
        if let Some(overflow) = found.overflow {
            return Err(overflow);
        }
        writes.sort_by(|(a, _, _), (b, _, _)| crate::expressions::update::compare_paths(a, b));
        // Every refusal past this point is of a path the item can't be
        // followed along.
        fault = Some(ItemFault::Path);
        let mut removals = Vec::with_capacity(remove_paths.len());
        for (elements, path, value) in writes {
            match value {
                Some(val) => set_nested_value(&mut item, path, val)?,
                None => removals.push((elements, path)),
            }
        }

        // REMOVE goes last, highest path first, so that taking out `l[0]` does
        // not move the element that `l[1]` names. A path the item did not have
        // is left alone, even where a SET past the end has since put an
        // element there; its parent must still be one the item had.
        for path in remove_paths {
            let elements = element_path(path);
            if elements.is_empty()
                || crate::expressions::resolve_path(&before_item, &elements).is_some()
            {
                removals.push((elements, path));
            } else {
                crate::expressions::check_update_parent(&before_item, &elements)
                    .map_err(DynoxideError::ValidationException)?;
            }
        }
        removals.sort_by(|(a, _), (b, _)| crate::expressions::update::compare_paths(b, a));
        for (_, path) in removals {
            remove_nested_value(&mut item, path)?;
        }
        Ok(())
    })();
    if let Err(refusal) = applied {
        if let Some(slot) = item_fault {
            *slot = fault;
        }
        return Err(refusal);
    }

    // Ensure keys are present
    if item.is_empty() {
        return Ok((
            None,
            WriteCapacity::new(table_name, None, None, HashMap::new(), HashMap::new()),
        ));
    }

    // Validate attribute values after SET clauses applied
    reject_item_nested_to_the_limit(&item)?;
    crate::validation::validate_item_attribute_values(&item)?;
    crate::validation::normalize_item_sets(&mut item);

    // Reject an index key this update set to an invalid value (see helpers).
    let written = set_clauses
        .iter()
        .map(|clause| &clause.path)
        .chain(remove_paths)
        .map(|path| root_attribute(path).into_owned())
        .collect();
    crate::actions::helpers::validate_updated_index_keys(&before_item, &item, &written, meta)?;

    let item_json = serde_json::to_string(&item)
        .map_err(|e| DynoxideError::InternalServerError(e.to_string()))?;

    // A PartiQL UPDATE is measured flat against the resulting item, the same as
    // an INSERT: eu-west-2 accepts one of exactly 409,600 (captured again on
    // 2026-11-21). The standalone UpdateItem is also held to a figure worked
    // out from its statement, which nothing captured applies here; the two
    // share the finished-item limit and the wording.
    let flat_size = crate::types::item_size(&item);
    if flat_size > crate::types::MAX_ITEM_SIZE {
        return Err(DynoxideError::ValidationException(
            "Item size to update has exceeded the maximum allowed size".to_string(),
        ));
    }
    // Two limits taken from UpdateItem, where DynamoDB was captured holding
    // them in eu-west-2 on 2026-11-29; an UPDATE was not captured. Both are
    // checked last, once nothing else is wrong with the statement, and before
    // it writes anything: the item's entries in the table's local secondary
    // indexes count towards its 400KB, in the words of an UPDATE over 400KB,
    // and a secondary index key value is held to the size of a key when a SET
    // names it.
    let names_it = |attribute: &str| {
        set_clauses.iter().any(|clause| {
            matches!(
                element_path(&clause.path).as_slice(),
                [crate::expressions::PathElement::Attribute(name)] if name == attribute
            )
        })
    };
    let over_a_limit = if crate::actions::helpers::over_limit_with_local_index_entries(
        &item, flat_size, meta, key_schema,
    )? {
        Some(DynoxideError::ValidationException(
            "Item size to update has exceeded the maximum allowed size".to_string(),
        ))
    } else {
        crate::actions::helpers::refuse_oversized_index_keys(
            &item,
            meta,
            key_schema,
            Some(&names_it),
        )
        .err()
    };
    if let Some(refusal) = over_a_limit {
        return refuse_or_hold(refusal, held_back, table_name).map(|capacity| (None, capacity));
    }
    // What the row records and the write is charged: the billed size.
    let vector_defs = crate::actions::vector_index::parse_vector_defs(meta)?;
    let item_size = crate::types::billed_item_size(&item, &vector_defs);

    storage
        .put_item(meta.data_table(), &pk_str, &sk_str, &item_json, item_size)
        .await?;

    // `old_item` carries injected key attributes on a create-through-update, so
    // genuine absence is decided by whether a row was read back.
    let old_ref = existing_json.is_some().then_some(&old_item);

    let target = crate::actions::gsi::IndexWrite {
        meta,
        pk: &pk_str,
        sk: &sk_str,
        pk_attr: &key_schema.partition_key,
        sk_attr: key_schema.sort_key.as_deref(),
        old_item: old_ref,
        capacity_mode,
    };

    let gsi_units =
        crate::actions::gsi::maintain_gsis_after_write(storage, meta, &target, &item).await?;

    let lsi_units =
        crate::actions::lsi::maintain_lsis_after_write(storage, meta, &target, &item).await?;

    // Vector index maintenance
    let vector_bytes = crate::actions::vector_index::maintain_vector_indexes_after_write(
        storage, meta, &target, &item,
    )
    .await?;

    // Stream record
    crate::streams::record_stream_event(storage, meta, old_ref, Some(&item)).await?;

    // Build the RETURNING projection from the item's before/after states. The
    // MODIFIED variants project each touched path (a nested `a.b` yields just
    // the changed leaf, never the whole `a` attribute and never the key),
    // resolved against the relevant item.
    let projection = returning.map(|variant| {
        let modified: std::collections::BTreeSet<String> = set_clauses
            .iter()
            .map(|c| c.path.clone())
            .chain(remove_paths.iter().cloned())
            .collect();
        project_returning(variant, &old_item, &item, &modified)
    });

    Ok((
        projection,
        WriteCapacity::new(
            table_name,
            old_ref.map(|old| crate::types::billed_item_size(old, &vector_defs)),
            Some(item_size),
            gsi_units,
            lsi_units,
        )
        .with_vector_bytes(vector_bytes),
    ))
}

/// Build the `RETURNING` projection for an UPDATE from the item's before/after
/// states. `ALL` variants return the whole item (key included); `MODIFIED`
/// variants project only the touched paths, resolved against the old item
/// (`MODIFIED OLD *`) or the new item (`MODIFIED NEW *`), which never includes
/// the key. A `MODIFIED` projection can be empty (a path that no longer
/// resolves contributes nothing), which the caller surfaces as an empty `Items`
/// array.
fn project_returning(
    variant: ReturningVariant,
    old_item: &Item,
    new_item: &Item,
    modified: &std::collections::BTreeSet<String>,
) -> Item {
    match variant {
        ReturningVariant::AllOld => old_item.clone(),
        ReturningVariant::AllNew => new_item.clone(),
        ReturningVariant::ModifiedOld => project_modified(modified, old_item),
        ReturningVariant::ModifiedNew => project_modified(modified, new_item),
    }
}

/// An intermediate `MODIFIED` projection node. List positions are collected by
/// their real index in a `BTreeMap` so that, on conversion, the contributed
/// elements emerge as a dense list in ascending index order: DynamoDB does not
/// keep gaps, so `SET a[0], a[2]` projects `{a: [v0, v2]}`, not a sparse list.
enum ProjNode {
    Leaf(AttributeValue),
    Map(HashMap<String, ProjNode>),
    List(std::collections::BTreeMap<usize, ProjNode>),
}

/// Project the touched paths from `source` into a `MODIFIED` projection. Each
/// path is resolved against `source` (navigating map keys and real list
/// indices); a path that resolves contributes its value, one that does not
/// contributes nothing. This is why a map REMOVE yields nothing under
/// `MODIFIED NEW` (the key is gone) while a list REMOVE contributes the
/// shifted-in element (`tags[1]` still resolves after `REMOVE tags[1]`).
/// Contributed list elements pack densely in ascending index order. This is by
/// index, not statement order: for `SET a[2]=.., a[0]=..` real DynamoDB returns
/// `{a: [v0, v2]}`, which the `BTreeMap`-keyed pack matches.
fn project_modified(paths: &std::collections::BTreeSet<String>, source: &Item) -> Item {
    let mut root: HashMap<String, ProjNode> = HashMap::new();
    for path in paths {
        if let (Some(val), Some(segments)) =
            (resolve_nested_path(source, path), split_path_segments(path))
        {
            // The top-level of an item is always addressed by a map key.
            if let Some((PathSegment::Key(key), rest)) = segments.split_first() {
                let node = root
                    .entry((*key).to_string())
                    .or_insert_with(|| fresh_proj_node(rest));
                insert_proj_node(node, rest, val.clone());
            }
        }
    }
    root.into_iter()
        .map(|(k, node)| (k, proj_node_to_value(node)))
        .collect()
}

/// The container a projection node needs for its next segment: a list for an
/// index, a map otherwise. An empty `segments` is a leaf position, overwritten
/// immediately by the value, so the placeholder type there is immaterial.
fn fresh_proj_node(segments: &[PathSegment]) -> ProjNode {
    match segments.first() {
        Some(PathSegment::Index(_)) => ProjNode::List(std::collections::BTreeMap::new()),
        _ => ProjNode::Map(HashMap::new()),
    }
}

/// Insert `val` at `segments` within `node`, creating intermediate map/list
/// nodes as needed.
fn insert_proj_node(node: &mut ProjNode, segments: &[PathSegment], val: AttributeValue) {
    let Some((seg, rest)) = segments.split_first() else {
        *node = ProjNode::Leaf(val);
        return;
    };
    match seg {
        PathSegment::Key(k) => {
            if let ProjNode::Map(map) = node {
                let child = map
                    .entry((*k).to_string())
                    .or_insert_with(|| fresh_proj_node(rest));
                insert_proj_node(child, rest, val);
            }
        }
        PathSegment::Index(i) => {
            if let ProjNode::List(list) = node {
                let child = list.entry(*i).or_insert_with(|| fresh_proj_node(rest));
                insert_proj_node(child, rest, val);
            }
        }
    }
}

/// Convert a projection node into an `AttributeValue`. A `List` node's
/// `BTreeMap` yields its elements in ascending index order, densely.
fn proj_node_to_value(node: ProjNode) -> AttributeValue {
    match node {
        ProjNode::Leaf(v) => v,
        ProjNode::Map(map) => AttributeValue::M(
            map.into_iter()
                .map(|(k, n)| (k, proj_node_to_value(n)))
                .collect(),
        ),
        ProjNode::List(list) => {
            AttributeValue::L(list.into_values().map(proj_node_to_value).collect())
        }
    }
}

/// Returns the deleted item (None when the target was missing and the delete
/// was a no-op) and its size in bytes for `ConsumedCapacity` accounting.
async fn execute_delete<S: StorageBackend>(
    storage: &S,
    table_name: &str,
    where_clause: Option<&WhereClause>,
    parameters: &[AttributeValue],
    capacity_mode: Option<&str>,
    resolved: Option<&ResolvedTable>,
    old_on_condition_failure: bool,
) -> Result<(Option<Item>, WriteCapacity)> {
    // Resolved by the caller when a preparation pass already did it, which is
    // what stops a batch reading the same table's metadata and parsing the same
    // key schema once per statement on top of once per batch member.
    let owned;
    let resolved = match resolved {
        Some(r) => r,
        None => {
            owned = ResolvedTable::load(storage, table_name).await?;
            &owned
        }
    };
    let meta = &resolved.meta;
    let key_schema = &resolved.key_schema;

    let wc = where_clause.ok_or_else(mandatory_key_equality)?;

    // A DELETE addresses one item, named by the clause's top-level key
    // equalities, the sort key included where the table has one: see
    // `single_item_key`.
    let (pk_str, sk_str) = single_item_key(wc, key_schema, parameters)?;

    // Non-key WHERE predicates act as a condition on the existing item, like a
    // conditional write. AWS raises ConditionalCheckFailedException when the item
    // is present but the condition is false, and a missing item is a silent
    // no-op (the condition is never evaluated). Re-running the full WHERE via
    // matches_where covers both the key equality (always true for the fetched
    // item) and any extra predicates.
    if let Some(json) = storage
        .get_item(meta.data_table(), &pk_str, &sk_str)
        .await?
    {
        let existing: Item = serde_json::from_str(&json)
            .map_err(|e| DynoxideError::InternalServerError(format!("Bad item JSON: {e}")))?;
        if !matches_where(&existing, where_clause, parameters) {
            return Err(DynoxideError::ConditionalCheckFailedException(
                "The conditional request failed".to_string(),
                old_on_condition_failure.then_some(existing),
            ));
        }
    }

    let old_json = storage
        .delete_item(meta.data_table(), &pk_str, &sk_str)
        .await?;
    let old_item: Option<Item> = old_json.as_ref().and_then(|j| serde_json::from_str(j).ok());

    let target = crate::actions::gsi::IndexWrite {
        meta,
        pk: &pk_str,
        sk: &sk_str,
        pk_attr: &key_schema.partition_key,
        sk_attr: key_schema.sort_key.as_deref(),
        old_item: old_item.as_ref(),
        capacity_mode,
    };

    let gsi_units = crate::actions::gsi::maintain_gsis_after_delete(storage, meta, &target).await?;

    let lsi_units = crate::actions::lsi::maintain_lsis_after_delete(storage, meta, &target).await?;

    // Vector index maintenance
    let vector_bytes =
        crate::actions::vector_index::maintain_vector_indexes_after_delete(storage, meta, &target)
            .await?;

    // Stream record
    if old_item.is_some() {
        crate::streams::record_stream_event(storage, meta, old_item.as_ref(), None).await?;
    }

    // A delete is charged on the item it removed, so a no-op delete against a
    // missing target carries no image and falls back to the one-unit minimum.
    let vector_defs = crate::actions::vector_index::parse_vector_defs(meta)?;
    let capacity = WriteCapacity::new(
        table_name,
        old_item
            .as_ref()
            .map(|old| crate::types::billed_item_size(old, &vector_defs)),
        None,
        gsi_units,
        lsi_units,
    )
    .with_vector_bytes(vector_bytes);
    Ok((old_item, capacity))
}

/// Run an `EXISTS(SELECT ...)`: read the one item its key names and hold it
/// to the WHERE clause. It fails as a condition does when the item does not
/// meet the clause (run on DynamoDB in eu-west-2, 2026-11-29). It fails the
/// same way when there is no such item, which is taken from what the
/// statement asks and is not captured.
///
/// The failure never carries the item, whatever
/// `ReturnValuesOnConditionCheckFailure` the statement asks for: with
/// `ALL_OLD` and the item there, DynamoDB's reason held a code and a message
/// and no `Item` (captured eu-west-2 and us-east-1, 2026-10-10). So the mode
/// is not passed in.
///
/// It writes nothing, so it leaves no index entry and no stream record, and
/// is charged as a TransactWriteItems ConditionCheck is, on the item it read;
/// DynamoDB's charge for one is not captured.
async fn execute_exists<S: StorageBackend>(
    storage: &S,
    table_name: &str,
    where_clause: Option<&WhereClause>,
    parameters: &[AttributeValue],
    resolved: Option<&ResolvedTable>,
) -> Result<WriteCapacity> {
    let owned;
    let resolved = match resolved {
        Some(r) => r,
        None => {
            owned = ResolvedTable::load(storage, table_name).await?;
            &owned
        }
    };
    let wc = where_clause
        .ok_or_else(|| DynoxideError::ValidationException(EXISTS_NOT_ONE_ITEM.to_string()))?;
    let (pk_str, sk_str) = single_item_key(wc, &resolved.key_schema, parameters)?;
    let failed = || {
        DynoxideError::ConditionalCheckFailedException(
            "The conditional request failed".to_string(),
            None,
        )
    };
    let Some(json) = storage
        .get_item(resolved.meta.data_table(), &pk_str, &sk_str)
        .await?
    else {
        return Err(failed());
    };
    let existing: Item = serde_json::from_str(&json)
        .map_err(|e| DynoxideError::InternalServerError(format!("Bad item JSON: {e}")))?;
    if !matches_where(&existing, where_clause, parameters) {
        return Err(failed());
    }
    Ok(WriteCapacity::condition_check(
        table_name,
        Some(&existing),
        &crate::actions::vector_index::parse_vector_defs(&resolved.meta)?,
    ))
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// The table a statement names, or DynamoDB's PartiQL answer when there is
/// none: `Requested resource not found`, with nothing after it, on every
/// statement kind (captured eu-west-2 and us-east-1, 2026-10-09).
async fn require_table<S: StorageBackend>(
    storage: &S,
    table_name: &str,
) -> Result<crate::storage::TableMetadata> {
    crate::actions::helpers::require_table_for_item_op(storage, table_name).await
}

/// The single item a write's WHERE clause addresses, as `(pk, sk)` key strings,
/// or the rejection to give the author.
///
/// UPDATE and DELETE address exactly one item, and DynamoDB takes it from the
/// equalities among the clause's top-level conditions, the ones joined to the
/// rest by `AND` alone. A key named only under an `OR`, a `NOT` or an `IN` is
/// not pinned, even when every branch names the same item: `pk = 'a' OR pk =
/// 'a'` and `NOT (NOT pk = 'a')` are both refused, while `pk = 'a' AND (b = 1
/// OR c = 2)` runs with the `OR` as a condition. A key given two different
/// values is refused on its own terms (captured eu-west-2 and us-east-1,
/// 2026-10-09).
fn single_item_key(
    wc: &WhereClause,
    key_schema: &crate::actions::helpers::KeySchema,
    parameters: &[AttributeValue],
) -> Result<(String, String)> {
    let pinned =
        |name: &str, declared: Option<&ScalarAttributeType>| -> Result<(String, AttributeValue)> {
            let mut key: Option<(String, AttributeValue)> = None;
            for cond in wc
                .top_level_equalities
                .iter()
                .filter(|c| names_attribute(&c.path, name))
            {
                let resolved = resolve_value(&cond.value, parameters)?;
                let value = typed_key(&resolved, name, declared)?;
                match key {
                    Some((ref already, _)) if *already != value => {
                        return Err(DynoxideError::ValidationException(format!(
                            "Multiple conditions on same key {name}. Only single item \
                         Update/Insert/Delete are supported"
                        )));
                    }
                    _ => key = Some((value, resolved)),
                }
            }
            key.ok_or_else(mandatory_key_equality)
        };
    let (pk, pk_value) = pinned(
        &key_schema.partition_key,
        Some(&key_schema.partition_key_type),
    )?;
    let sk = match key_schema.sort_key {
        Some(ref sk_name) => Some(pinned(sk_name, key_schema.sort_key_type.as_ref())?),
        None => None,
    };
    // A key too large to be one is refused once the whole key is pinned, the
    // partition key first (captured eu-west-2 and us-east-1, 2026-10-10: a
    // missing sort key equality is reported ahead of either).
    if let Some(refusal) = crate::actions::helpers::key_size_refusal(&pk_value, false) {
        return Err(refusal);
    }
    let sk = match sk {
        Some((sk, sk_value)) => {
            if let Some(refusal) = crate::actions::helpers::key_size_refusal(&sk_value, true) {
                return Err(refusal);
            }
            sk
        }
        None => String::new(),
    };
    Ok((pk, sk))
}

/// DynamoDB's refusal of an UPDATE or DELETE that doesn't pin its key with
/// top-level equalities, a missing WHERE clause included.
fn mandatory_key_equality() -> DynoxideError {
    DynoxideError::ValidationException(
        "Where clause does not contain a mandatory equality on all key attributes".to_string(),
    )
}

/// Find the value a key attribute is pinned to by an `=` or an IN with one
/// value, searching across all OR groups.
fn find_key_value_in_groups<'a>(
    groups: &'a [Vec<Arc<WhereCondition>>],
    path: &str,
) -> Option<&'a PartiqlValue> {
    groups.iter().find_map(|group| {
        group.iter().find_map(|c| match &**c {
            WhereCondition::Comparison(cond)
                if names_attribute(&cond.path, path) && cond.op == CompOp::Eq =>
            {
                Some(&cond.value)
            }
            WhereCondition::In(p, values) if names_attribute(p, path) && values.len() == 1 => {
                Some(&values[0])
            }
            _ => None,
        })
    })
}

/// Find a comparison condition matching a given path with Eq operator.
fn find_comparison<'a>(
    conditions: &'a [Arc<WhereCondition>],
    path: &str,
) -> Option<&'a crate::partiql::parser::Condition> {
    conditions.iter().find_map(|c| match &**c {
        WhereCondition::Comparison(cond)
            if names_attribute(&cond.path, path) && cond.op == CompOp::Eq =>
        {
            Some(cond)
        }
        _ => None,
    })
}

/// Whether `value` starts with `prefix`: a string by its characters, a binary
/// value by its bytes. Values of different types never match, so a binary
/// prefix doesn't match a string that spells the same bytes (captured
/// eu-west-2 and us-east-1, 2026-10-09).
fn begins_with(value: &AttributeValue, prefix: &AttributeValue) -> bool {
    match (value, prefix) {
        (AttributeValue::S(s), AttributeValue::S(p)) => s.starts_with(p.as_str()),
        (AttributeValue::B(b), AttributeValue::B(p)) => b.starts_with(p),
        _ => false,
    }
}

/// Resolve a PartiqlValue to a concrete AttributeValue.
fn resolve_value(val: &PartiqlValue, parameters: &[AttributeValue]) -> Result<AttributeValue> {
    match val {
        PartiqlValue::Literal(av) => Ok(av.clone()),
        PartiqlValue::Parameter(idx) => parameters.get(*idx).cloned().ok_or_else(|| {
            DynoxideError::ValidationException(format!(
                "Parameter index {idx} out of range (have {} parameters)",
                parameters.len()
            ))
        }),
    }
}

/// What a SET assignment leaves at its path: the value to write, or `None`
/// for a `set_delete` that empties the set or never found one, which leaves
/// the path absent.
fn resolve_set_value(
    val: &SetValue,
    item: &Item,
    parameters: &[AttributeValue],
    found: &mut SetFindings,
) -> Result<Option<AttributeValue>> {
    if let SetValue::SetCall {
        delete,
        path,
        members,
        refusal_at,
    } = val
    {
        return resolve_set_call(*delete, path, members, refusal_at, item, parameters, found);
    }
    resolve_set_operand(val, item, parameters, found).map(Some)
}

/// `set_add` or `set_delete` against the set stored at `path`.
///
/// A missing attribute takes the members on `set_add` and stays missing on
/// `set_delete`, and removing every member removes the attribute. Members of
/// another type than the stored set, or a stored value that isn't a set, are
/// an operand of the wrong type; numbers are compared by value. The members
/// themselves are checked as a parameter is, duplicates included (captured
/// eu-west-2, us-east-1, eu-west-1 and us-west-2, 2026-10-09).
fn resolve_set_call(
    delete: bool,
    path: &str,
    members: &PartiqlValue,
    refusal_at: &str,
    item: &Item,
    parameters: &[AttributeValue],
    found: &mut SetFindings,
) -> Result<Option<AttributeValue>> {
    let name = if delete { "SET_DELETE" } else { "SET_ADD" };
    let members = resolve_value(members, parameters)?;
    if !matches!(
        members,
        AttributeValue::SS(_) | AttributeValue::NS(_) | AttributeValue::BS(_)
    ) {
        return Err(DynoxideError::ValidationException(format!(
            "The second argument to {name} must be a value with type SET at {refusal_at}"
        )));
    }
    crate::validation::validate_parameter_value(&members)?;
    let result = match (resolve_nested_path(item, path), &members) {
        (None, _) => return Ok((!delete).then_some(members)),
        (Some(AttributeValue::SS(held)), AttributeValue::SS(change)) => {
            AttributeValue::SS(combine_set_members(held, change, delete, String::clone))
        }
        (Some(AttributeValue::NS(held)), AttributeValue::NS(change)) => {
            AttributeValue::NS(combine_set_members(held, change, delete, |n: &String| {
                crate::types::normalize_dynamo_number(n)
            }))
        }
        (Some(AttributeValue::BS(held)), AttributeValue::BS(change)) => {
            AttributeValue::BS(combine_set_members(held, change, delete, Vec::clone))
        }
        _ => return Err(found.mistyped_operand()),
    };
    let empty = match &result {
        AttributeValue::SS(m) | AttributeValue::NS(m) => m.is_empty(),
        AttributeValue::BS(m) => m.is_empty(),
        _ => false,
    };
    Ok((!empty).then_some(result))
}

/// `set_delete` takes the held members `change` names; `set_add` appends the
/// members of `change` the set doesn't hold, in the order written. Members are
/// matched by `key`, which for a number set is its normalised value. Each
/// member's key is worked out once and looked up in a hash set, so the work
/// grows with the sets' sizes rather than their product.
fn combine_set_members<T: Clone, K: Eq + std::hash::Hash>(
    held: &[T],
    change: &[T],
    delete: bool,
    key: impl Fn(&T) -> K,
) -> Vec<T> {
    use std::collections::HashSet;
    if delete {
        let named: HashSet<K> = change.iter().map(&key).collect();
        held.iter()
            .filter(|m| !named.contains(&key(m)))
            .cloned()
            .collect()
    } else {
        let mut seen: HashSet<K> = held.iter().map(&key).collect();
        let mut out = held.to_vec();
        for m in change {
            if seen.insert(key(m)) {
                out.push(m.clone());
            }
        }
        out
    }
}

/// Resolve a SetValue other than a set call to a concrete AttributeValue,
/// potentially using the current item. The first sum past what a number holds
/// is kept in `overflow`, to be refused once every SET has been resolved.
fn resolve_set_operand(
    val: &SetValue,
    item: &Item,
    parameters: &[AttributeValue],
    found: &mut SetFindings,
) -> Result<AttributeValue> {
    match val {
        SetValue::SetCall { .. } => unreachable!("resolve_set_value handles a set call"),
        SetValue::Simple(term) => term_value(term, item, parameters, found),
        SetValue::Sum(terms) => arithmetic(terms, item, parameters, found),
    }
}

/// [`check_fixed_terms`] for the right-hand side of one SET. A set call
/// checks its own operands as it is resolved.
fn check_fixed_value(val: &SetValue, parameters: &[AttributeValue]) -> Result<()> {
    match val {
        SetValue::SetCall { .. } => Ok(()),
        SetValue::Simple(term) => check_fixed_terms(term, parameters),
        SetValue::Sum(terms) => check_fixed_sum(terms, parameters),
    }
}

/// Refuse a literal or parameter of the wrong type anywhere in a SET term,
/// before any attribute is read: a fault nested in `if_not_exists` or a
/// bracket comes ahead of a missing attribute beside it (captured eu-west-2,
/// 12 November 2026: `nope + if_not_exists(q, 'a' + 1)` names `+` and `S`).
/// The terms are checked in the order written, each before what it holds.
fn check_fixed_terms(term: &SetTerm, parameters: &[AttributeValue]) -> Result<()> {
    match term {
        SetTerm::Path(_) | SetTerm::Value(_) => Ok(()),
        SetTerm::ListAppend(first, second) => {
            fixed_of(first, parameters, "list_append", is_list)?;
            fixed_of(second, parameters, "list_append", is_list)?;
            check_fixed_terms(first, parameters)?;
            check_fixed_terms(second, parameters)
        }
        SetTerm::IfNotExists(_, value) => check_fixed_terms(value, parameters),
        SetTerm::Sum(terms) => check_fixed_sum(terms, parameters),
    }
}

/// [`check_fixed_terms`] for the terms of a sum, each held to a number and
/// named by the operator written beside it.
fn check_fixed_sum(terms: &[SumTerm], parameters: &[AttributeValue]) -> Result<()> {
    for term in terms {
        fixed_of(&term.term, parameters, sign_operator(term.named), is_number)?;
        check_fixed_terms(&term.term, parameters)?;
    }
    Ok(())
}

/// The operator a sign was written as.
fn sign_operator(sign: SetSign) -> &'static str {
    match sign {
        SetSign::Plus => "+",
        SetSign::Minus => "-",
    }
}

/// The value of a SET term. A path copies the attribute, and one the item
/// lacks is refused (captured eu-west-2, 12 November 2026).
fn term_value(
    term: &SetTerm,
    item: &Item,
    parameters: &[AttributeValue],
    found: &mut SetFindings,
) -> Result<AttributeValue> {
    match term {
        SetTerm::Value(value) => resolve_value(value, parameters),
        SetTerm::Path(_) => attribute_of(term, item, |_| true, found),
        SetTerm::ListAppend(first, second) => list_append(first, second, item, parameters, found),
        // The value is resolved even when the attribute is there, so one that
        // reads an attribute the item lacks is refused either way (captured
        // eu-west-2, 12 November 2026: `if_not_exists(n, nope)` with `n` held).
        SetTerm::IfNotExists(path, value) => {
            let value = term_value(value, item, parameters, found)?;
            Ok(resolve_nested_path(item, path).cloned().unwrap_or(value))
        }
        SetTerm::Sum(terms) => arithmetic(terms, item, parameters, found),
    }
}

/// `list_append(first, second)`. A literal or parameter of the wrong type is
/// refused before the item is read, ahead of an attribute that is missing or
/// mistyped.
fn list_append(
    first: &SetTerm,
    second: &SetTerm,
    item: &Item,
    parameters: &[AttributeValue],
    found: &mut SetFindings,
) -> Result<AttributeValue> {
    let static_first = fixed_of(first, parameters, "list_append", is_list)?;
    let static_second = fixed_of(second, parameters, "list_append", is_list)?;
    let list_a = match static_first {
        Some(list) => list,
        None => read_of(first, item, parameters, is_list, found)?,
    };
    let list_b = match static_second {
        Some(list) => list,
        None => read_of(second, item, parameters, is_list, found)?,
    };
    match (list_a, list_b) {
        (AttributeValue::L(mut la), AttributeValue::L(lb)) => {
            la.extend(lb);
            Ok(AttributeValue::L(la))
        }
        _ => unreachable!("both operands were checked to be lists"),
    }
}

fn is_list(value: &AttributeValue) -> bool {
    matches!(value, AttributeValue::L(_))
}

fn is_number(value: &AttributeValue) -> bool {
    matches!(value, AttributeValue::N(_))
}

/// The value of a term whose type is known before the item is read: a literal
/// or a parameter, returned if it `fits`, or a `list_append`, whose type is a
/// list and which is evaluated later if a list fits. A term that does not fit
/// is refused as DynamoDB refuses it, naming the operator and the type
/// (captured eu-west-2, 12 November 2026: `1 + list_append(l, [1])` names `+`
/// and `L`). `None` for a term the item decides.
fn fixed_of(
    term: &SetTerm,
    parameters: &[AttributeValue],
    operator: &str,
    fits: fn(&AttributeValue) -> bool,
) -> Result<Option<AttributeValue>> {
    let value = match term {
        SetTerm::Value(value) => resolve_value(value, parameters)?,
        SetTerm::ListAppend(..) => {
            let list = AttributeValue::L(Vec::new());
            if fits(&list) {
                return Ok(None);
            }
            list
        }
        SetTerm::Path(_) | SetTerm::IfNotExists(..) | SetTerm::Sum(_) => return Ok(None),
    };
    if fits(&value) {
        return Ok(Some(value));
    }
    Err(DynoxideError::ValidationException(format!(
        "Incorrect operand type for operator or function; operator or function: {operator}, \
         operand type: {}",
        value.type_name()
    )))
}

/// The value of a term the item decides, an attribute or a call: refused when
/// the item lacks an attribute it reads, and when it is not of the type the
/// operator takes.
fn read_of(
    term: &SetTerm,
    item: &Item,
    parameters: &[AttributeValue],
    fits: fn(&AttributeValue) -> bool,
    found: &mut SetFindings,
) -> Result<AttributeValue> {
    let value = match term {
        SetTerm::Path(_) => return attribute_of(term, item, fits, found),
        _ => term_value(term, item, parameters, found)?,
    };
    if fits(&value) {
        Ok(value)
    } else {
        Err(found.mistyped_operand())
    }
}

/// The value of an attribute operand: refused when the item lacks it, and when
/// it is not of the type the operator takes.
fn attribute_of(
    term: &SetTerm,
    item: &Item,
    fits: fn(&AttributeValue) -> bool,
    found: &mut SetFindings,
) -> Result<AttributeValue> {
    let SetTerm::Path(path) = term else {
        unreachable!("only a path is read from the item here");
    };
    match resolve_nested_path(item, path) {
        None => Err(DynoxideError::ValidationException(
            crate::expressions::MISSING_ATTRIBUTE.to_string(),
        )),
        Some(value) if fits(value) => Ok(value.clone()),
        Some(_) => Err(found.mistyped_operand()),
    }
}

/// What resolving an UPDATE's SET values against its item turns up beside the
/// values themselves.
#[derive(Default)]
struct SetFindings {
    /// The first sum past what a number holds, refused once every SET has
    /// been resolved.
    overflow: Option<DynoxideError>,
    /// Whether a value read from the item was refused for its type.
    mistyped: bool,
}

impl SetFindings {
    /// The refusal of an operand the item decides, an attribute or a call on
    /// one, that is not of the type its operator or function takes.
    fn mistyped_operand(&mut self) -> DynoxideError {
        self.mistyped = true;
        DynoxideError::ValidationException(crate::expressions::OPERAND_TYPE.to_string())
    }
}

/// Why an UPDATE that read its item was refused for what the item holds.
/// BatchExecuteStatement names the table on such a member (see there).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ItemFault {
    /// A value read from the item is not of the type the operator or function
    /// applied to it takes: `SET s = s + 1` where `s` holds a string.
    Operand,
    /// A SET or REMOVE path can't be followed through the item: `SET m.x.y =
    /// 1` where `m.x` holds a number.
    Path,
}

/// Terms added and subtracted, on numbers only. A term whose type is known
/// before the item is read and isn't a number is refused first, naming the
/// operator written beside it, and then each term the item decides is read
/// in turn (captured eu-west-2, 12 November 2026: `'abc' + 1` is refused
/// naming `+` and its type, `n + nope + 'a'` for the string ahead of the
/// missing attribute, and `n + nope` as an attribute the item lacks).
///
/// Each running total is held to what a number can hold, in the order
/// written, so `99999999999999999999999999999999999999 + 9 - 9` overflows
/// though its result would fit (captured eu-west-2, 12 November 2026). The
/// first overflow is kept in `overflow` rather than returned, so an attribute
/// any SET reads is resolved first; the sum is carried on exactly meanwhile,
/// and is never written.
fn arithmetic(
    terms: &[SumTerm],
    item: &Item,
    parameters: &[AttributeValue],
    found: &mut SetFindings,
) -> Result<AttributeValue> {
    use bigdecimal::BigDecimal;
    use std::str::FromStr;
    let mut fixed = Vec::with_capacity(terms.len());
    for term in terms {
        fixed.push(fixed_of(
            &term.term,
            parameters,
            sign_operator(term.named),
            is_number,
        )?);
    }
    let number = |n: &str| {
        BigDecimal::from_str(n)
            .map_err(|e| DynoxideError::ValidationException(format!("Invalid number: {e}")))
    };
    let mut total = BigDecimal::from(0);
    for (term, value) in terms.iter().zip(fixed) {
        let value = match value {
            Some(value) => value,
            None => read_of(&term.term, item, parameters, is_number, found)?,
        };
        let AttributeValue::N(n) = value else {
            unreachable!("each operand was checked to be a number");
        };
        let n = number(&n)?;
        total = match term.sign {
            SetSign::Plus => total + n,
            SetSign::Minus => total - n,
        };
        if found.overflow.is_none()
            && let Err(fault) = sum_in_range(&total)
        {
            found.overflow = Some(fault);
        }
    }
    Ok(AttributeValue::N(format_bigdecimal(&total)))
}

/// Refuse a sum DynamoDB can't hold, at whatever depth it is computed: past
/// the number range, or needing more than 38 significant digits, is an
/// overflow (captured eu-west-2, 12 November 2026: `9.99E+125 + 1E+125` at
/// the top of a SET, `99999999999999999999999999999999999999 + 9` inside
/// `if_not_exists`, whether or not its value is used, and `1E+37 + 0.1`). A
/// sum whose digits fit is held: `99999999999999999999999999999999999999 + 1`
/// is `1E+38`.
fn sum_in_range(total: &bigdecimal::BigDecimal) -> Result<()> {
    const OVERFLOW: &str =
        "Number overflow. Attempting to store a number with magnitude larger than supported range";
    let (digits, _) = total.normalized().as_bigint_and_exponent();
    if digits.magnitude().to_string().len() > 38 {
        return Err(DynoxideError::ValidationException(OVERFLOW.to_string()));
    }
    crate::types::validate_dynamo_number(&format_bigdecimal(total))
}

/// A statement's path as the elements an UpdateItem path is made of, for the
/// checks the two share. A path that does not split names nothing and yields
/// no elements.
fn element_path(path: &str) -> Vec<crate::expressions::PathElement> {
    use crate::expressions::PathElement;
    split_path_segments(path)
        .unwrap_or_default()
        .into_iter()
        .map(|segment| match segment {
            PathSegment::Key(key) => PathElement::Attribute(key.into_owned()),
            PathSegment::Index(i) => PathElement::Index(i),
        })
        .collect()
}

/// Refuse a statement with two paths that overlap, DynamoDB's check on the
/// paths a statement writes and removes. The later clause is `path one`;
/// the SET clauses are taken as written before the REMOVE paths.
fn reject_overlapping_paths(
    set_clauses: &[crate::partiql::parser::SetClause],
    remove_paths: &[String],
) -> Result<()> {
    let mut paths: Vec<_> = set_clauses
        .iter()
        .map(|clause| element_path(&clause.path))
        .chain(remove_paths.iter().map(|path| element_path(path)))
        .collect();
    paths.reverse();
    crate::expressions::update::check_path_overlaps(&paths)
        .map_err(DynoxideError::ValidationException)
}

/// The `ValidationException` DynamoDB raises for a document path that cannot be
/// applied by an update (e.g. indexing a scalar, or a missing intermediate).
fn invalid_update_path() -> DynoxideError {
    DynoxideError::ValidationException(crate::expressions::INVALID_UPDATE_PATH.to_string())
}

/// Set a value at a document path, navigating both map keys and list indices,
/// so `SET tags[0] = :v` writes the real list element rather than a literal
/// `tags[0]` key. A list index at or beyond the end appends, matching DynamoDB.
/// Every parent on the way must already exist: a missing map is refused, not
/// created, the same as in an UpdateItem (eu-west-2, 18 October 2026).
fn set_nested_value(item: &mut Item, path: &str, val: AttributeValue) -> Result<()> {
    let segments = split_path_segments(path).ok_or_else(invalid_update_path)?;
    let (first, rest) = segments.split_first().ok_or_else(invalid_update_path)?;
    let key = match first {
        PathSegment::Key(k) => (*k).to_string(),
        // The top-level item is a map; it cannot be indexed.
        PathSegment::Index(_) => return Err(invalid_update_path()),
    };
    if rest.is_empty() {
        item.insert(key, val);
        return Ok(());
    }
    let entry = item.get_mut(&key).ok_or_else(invalid_update_path)?;
    set_into_value(entry, rest, val)
}

/// Recursive helper for [`set_nested_value`]: apply the remaining path segments
/// to `current`.
fn set_into_value(
    current: &mut AttributeValue,
    segments: &[PathSegment],
    val: AttributeValue,
) -> Result<()> {
    let (seg, rest) = segments.split_first().expect("segments is non-empty");
    if rest.is_empty() {
        return match seg {
            PathSegment::Key(k) => match current {
                AttributeValue::M(map) => {
                    map.insert((*k).to_string(), val);
                    Ok(())
                }
                _ => Err(invalid_update_path()),
            },
            PathSegment::Index(i) => match current {
                AttributeValue::L(list) => {
                    if *i < list.len() {
                        list[*i] = val;
                    } else {
                        list.push(val);
                    }
                    Ok(())
                }
                _ => Err(invalid_update_path()),
            },
        };
    }
    match seg {
        PathSegment::Key(k) => match current {
            AttributeValue::M(map) => match map.get_mut(k.as_ref()) {
                Some(next) => set_into_value(next, rest, val),
                None => Err(invalid_update_path()),
            },
            _ => Err(invalid_update_path()),
        },
        PathSegment::Index(i) => match current {
            AttributeValue::L(list) => match list.get_mut(*i) {
                Some(next) => set_into_value(next, rest, val),
                None => Err(invalid_update_path()),
            },
            _ => Err(invalid_update_path()),
        },
    }
}

/// Remove the value at a document path, navigating both map keys and list
/// indices, so `REMOVE tags[0]` deletes the list element (shifting the rest)
/// rather than a literal `tags[0]` key. A last step that is not there is left
/// alone; a parent that is missing, or of the wrong type for the step taken
/// through it, is refused as it is for SET (eu-west-2, 18 October 2026).
fn remove_nested_value(item: &mut Item, path: &str) -> Result<()> {
    let segments = split_path_segments(path).ok_or_else(invalid_update_path)?;
    let (first, rest) = segments.split_first().ok_or_else(invalid_update_path)?;
    // The top-level item is a map; it cannot be indexed.
    let PathSegment::Key(key) = first else {
        return Err(invalid_update_path());
    };
    if rest.is_empty() {
        item.remove(key.as_ref());
        return Ok(());
    }
    let current = item.get_mut(key.as_ref()).ok_or_else(invalid_update_path)?;
    remove_from_value(current, rest)
}

/// Recursive helper for [`remove_nested_value`].
fn remove_from_value(current: &mut AttributeValue, segments: &[PathSegment]) -> Result<()> {
    let (seg, rest) = segments.split_first().expect("segments is non-empty");
    if rest.is_empty() {
        return match (seg, current) {
            (PathSegment::Key(k), AttributeValue::M(map)) => {
                map.remove(k.as_ref());
                Ok(())
            }
            (PathSegment::Index(i), AttributeValue::L(list)) => {
                if *i < list.len() {
                    list.remove(*i);
                }
                Ok(())
            }
            _ => Err(invalid_update_path()),
        };
    }
    let next = match (seg, current) {
        (PathSegment::Key(k), AttributeValue::M(map)) => map.get_mut(k.as_ref()),
        (PathSegment::Index(i), AttributeValue::L(list)) => list.get_mut(*i),
        _ => None,
    };
    remove_from_value(next.ok_or_else(invalid_update_path)?, rest)
}

/// Check if an item matches a WHERE clause (with OR-group support).
fn matches_where(
    item: &Item,
    where_clause: Option<&WhereClause>,
    parameters: &[AttributeValue],
) -> bool {
    let wc = match where_clause {
        Some(wc) => wc,
        None => return true,
    };

    // A placeholder with no parameter to fill it decides nothing: several
    // conditions hold of an item that lacks the attribute (`<>` and the
    // negated forms), and a statement short of its parameters mustn't read or
    // delete an item on that account.
    if wc
        .tree
        .conditions()
        .iter()
        .any(|condition| has_unbound_parameter(condition, parameters.len()))
    {
        return false;
    }
    // An AND stops at its first term that fails and an OR at its first that
    // holds, the terms read in the order written. The ANDs and ORs open are
    // kept in a list rather than in one call each, so the stack this uses
    // doesn't grow with the nesting.
    fn matches_tree(
        item: &Item,
        tree: &crate::partiql::parser::ConditionTree,
        parameters: &[AttributeValue],
    ) -> bool {
        use crate::partiql::parser::ConditionTree;
        let leaf = |condition: &Arc<WhereCondition>| {
            matches_conditions(item, std::slice::from_ref(condition), parameters)
        };
        if let ConditionTree::Leaf(condition) = tree {
            return leaf(condition);
        }
        /// An AND or an OR being decided, with its terms still to read.
        struct Open<'a> {
            and: bool,
            terms: std::slice::Iter<'a, ConditionTree>,
        }
        let mut open: Vec<Open> = Vec::new();
        let mut next = Some(tree);
        loop {
            let mut decided = None;
            if let Some(tree) = next.take() {
                match tree {
                    ConditionTree::Leaf(condition) => decided = Some(leaf(condition)),
                    ConditionTree::And(terms) | ConditionTree::Or(terms) => open.push(Open {
                        and: matches!(tree, ConditionTree::And(_)),
                        terms: terms.iter(),
                    }),
                }
            }
            loop {
                let Some(top) = open.last_mut() else {
                    return decided.expect("the tree is decided");
                };
                // A term that fails an AND, or holds for an OR, decides it.
                if let Some(holds) = decided
                    && holds != top.and
                {
                    open.pop();
                    continue;
                }
                if let Some(term) = top.terms.next() {
                    next = Some(term);
                    break;
                }
                // Every term read without one deciding it: an AND holds and
                // an OR fails, with no terms as with many.
                decided = Some(top.and);
                open.pop();
            }
        }
    }
    matches_tree(item, &wc.tree, parameters)
}

/// Whether `condition` names a parameter at or past `bound`, the number
/// supplied. Every variant is listed, so a new one has to say how it reads
/// parameters.
fn has_unbound_parameter(condition: &WhereCondition, bound: usize) -> bool {
    fn value(v: &PartiqlValue, bound: usize) -> bool {
        matches!(v, PartiqlValue::Parameter(i) if *i >= bound)
    }
    fn operand(o: &Operand, bound: usize) -> bool {
        match o {
            Operand::Path(_) => false,
            Operand::Value(v) => value(v, bound),
            Operand::Size(inner) => operand(inner, bound),
            Operand::Condition(inner) => has_unbound_parameter(inner, bound),
            Operand::Refused(refused) => refused.operands.iter().any(|o| operand(o, bound)),
        }
    }
    match condition {
        WhereCondition::Comparison(c) | WhereCondition::NotComparison(c) => value(&c.value, bound),
        WhereCondition::Exists(_)
        | WhereCondition::NotExists(_)
        | WhereCondition::IsMissing(_)
        | WhereCondition::IsNotMissing(_)
        | WhereCondition::IsType(..)
        | WhereCondition::IsNotType(..) => false,
        WhereCondition::BeginsWith(_, v)
        | WhereCondition::NotBeginsWith(_, v)
        | WhereCondition::Contains(_, v)
        | WhereCondition::NotContains(_, v) => value(v, bound),
        WhereCondition::Between(_, low, high) | WhereCondition::NotBetween(_, low, high) => {
            value(low, bound) || value(high, bound)
        }
        WhereCondition::In(_, values) => values.iter().any(|v| value(v, bound)),
        WhereCondition::Compare(left, _, right) => operand(left, bound) || operand(right, bound),
        WhereCondition::CompareBetween(o, low, high) => {
            operand(o, bound) || operand(low, bound) || operand(high, bound)
        }
        WhereCondition::CompareIn(o, list) => {
            operand(o, bound) || list.iter().any(|m| operand(m, bound))
        }
        WhereCondition::AttributeType(o, kind) | WhereCondition::Search(_, o, kind) => {
            operand(o, bound) || operand(kind, bound)
        }
        WhereCondition::Not(inner) => has_unbound_parameter(inner, bound),
        WhereCondition::Refused(refused) => refused.operands.iter().any(|o| operand(o, bound)),
    }
}

/// Check if an item matches all conditions in a group (AND semantics).
fn matches_conditions<C: std::borrow::Borrow<WhereCondition>>(
    item: &Item,
    conditions: &[C],
    parameters: &[AttributeValue],
) -> bool {
    for cond in conditions {
        match cond.borrow() {
            WhereCondition::Comparison(c) => {
                // A missing attribute is unequal to anything, and neither less
                // nor greater (captured eu-west-2 and us-east-1, 2026-10-09).
                let item_val = match resolve_nested_path(item, &c.path) {
                    Some(v) => v,
                    None if c.op == CompOp::Ne => continue,
                    None => return false,
                };
                let target = match resolve_value(&c.value, parameters) {
                    Ok(v) => v,
                    Err(_) => return false,
                };
                if !compare_values(item_val, &c.op, &target) {
                    return false;
                }
            }
            WhereCondition::NotComparison(c) => {
                // Logical negation of the comparison, which is why the missing
                // path is kept rather than dropped: the comparison is false on a
                // row that has no such attribute, so its negation is true. The
                // same shape `NOT CONTAINS` and `NOT BEGINS_WITH` already use.
                if let Some(item_val) = resolve_nested_path(item, &c.path) {
                    let target = match resolve_value(&c.value, parameters) {
                        Ok(v) => v,
                        Err(_) => return false,
                    };
                    if compare_values(item_val, &c.op, &target) {
                        return false;
                    }
                } else if c.op == CompOp::Ne {
                    return false;
                }
            }
            WhereCondition::Exists(path) | WhereCondition::IsNotMissing(path) => {
                if resolve_nested_path(item, path).is_none() {
                    return false;
                }
            }
            WhereCondition::NotExists(path) | WhereCondition::IsMissing(path) => {
                if resolve_nested_path(item, path).is_some() {
                    return false;
                }
            }
            WhereCondition::IsType(path, test) => {
                if !resolve_nested_path(item, path).is_some_and(|v| test.matches(v)) {
                    return false;
                }
            }
            WhereCondition::IsNotType(path, test) => {
                if resolve_nested_path(item, path).is_some_and(|v| test.matches(v)) {
                    return false;
                }
            }
            WhereCondition::BeginsWith(path, prefix_val) => {
                let item_val = match resolve_nested_path(item, path) {
                    Some(v) => v,
                    None => return false,
                };
                let prefix = match resolve_value(prefix_val, parameters) {
                    Ok(v) => v,
                    Err(_) => return false,
                };
                if !begins_with(item_val, &prefix) {
                    return false;
                }
            }
            WhereCondition::NotBeginsWith(path, prefix_val) => {
                // Logical negation of begins_with: the row matches unless the
                // value starts with the prefix. A missing attribute, or one of
                // another type than the prefix, does not begin with it, so it
                // is kept.
                if let Some(item_val) = resolve_nested_path(item, path) {
                    let prefix = match resolve_value(prefix_val, parameters) {
                        Ok(v) => v,
                        Err(_) => return false,
                    };
                    if begins_with(item_val, &prefix) {
                        return false;
                    }
                }
            }
            WhereCondition::Between(path, low, high) => {
                let item_val = match resolve_nested_path(item, path) {
                    Some(v) => v,
                    None => return false,
                };
                let low_val = match resolve_value(low, parameters) {
                    Ok(v) => v,
                    Err(_) => return false,
                };
                let high_val = match resolve_value(high, parameters) {
                    Ok(v) => v,
                    Err(_) => return false,
                };
                if !compare_values(item_val, &CompOp::Ge, &low_val)
                    || !compare_values(item_val, &CompOp::Le, &high_val)
                {
                    return false;
                }
            }
            WhereCondition::NotBetween(path, low, high) => {
                // A row without the attribute matches, as for `NOT` of a
                // comparison.
                if let Some(item_val) = resolve_nested_path(item, path) {
                    let (Ok(low_val), Ok(high_val)) = (
                        resolve_value(low, parameters),
                        resolve_value(high, parameters),
                    ) else {
                        return false;
                    };
                    if compare_values(item_val, &CompOp::Ge, &low_val)
                        && compare_values(item_val, &CompOp::Le, &high_val)
                    {
                        return false;
                    }
                }
            }
            WhereCondition::In(path, values) => {
                let item_val = match resolve_nested_path(item, path) {
                    Some(v) => v,
                    None => return false,
                };
                let matched = values.iter().any(|v| {
                    resolve_value(v, parameters)
                        .map(|target| compare_values(item_val, &CompOp::Eq, &target))
                        .unwrap_or(false)
                });
                if !matched {
                    return false;
                }
            }
            WhereCondition::Contains(path, substr_val) => {
                if !contains_value(item, path, substr_val, parameters) {
                    return false;
                }
            }
            WhereCondition::NotContains(path, substr_val) => {
                if contains_value(item, path, substr_val, parameters) {
                    return false;
                }
            }
            WhereCondition::Not(inner) => {
                if matches_conditions(item, std::slice::from_ref(inner), parameters) {
                    return false;
                }
            }
            other => {
                if !operand_condition_holds(item, other, parameters) {
                    return false;
                }
            }
        }
    }

    true
}

/// Whether a condition on operands other than a path and a value holds. A
/// missing value, or the size of one that has none, makes `=`, the ordering
/// operators, BETWEEN and IN false and `<>` true (captured eu-west-2 and
/// us-east-1, 2026-10-09).
fn operand_condition_holds(
    item: &Item,
    condition: &WhereCondition,
    parameters: &[AttributeValue],
) -> bool {
    let value = |operand: &Operand| operand_value(item, operand, parameters);
    match condition {
        WhereCondition::Compare(left, op, right) => match (value(left), value(right)) {
            (Some(left), Some(right)) => compare_values(&left, op, &right),
            _ => *op == CompOp::Ne,
        },
        WhereCondition::CompareBetween(operand, low, high) => {
            match (value(operand), value(low), value(high)) {
                (Some(v), Some(low), Some(high)) => {
                    compare_values(&v, &CompOp::Ge, &low) && compare_values(&v, &CompOp::Le, &high)
                }
                _ => false,
            }
        }
        WhereCondition::CompareIn(operand, list) => value(operand).is_some_and(|v| {
            list.iter()
                .any(|member| value(member).is_some_and(|m| compare_values(&v, &CompOp::Eq, &m)))
        }),
        WhereCondition::AttributeType(operand, kind) => match (value(operand), value(kind)) {
            (Some(v), Some(AttributeValue::S(kind))) => v.type_name() == kind,
            _ => false,
        },
        // A missing value, or one of a type the search can't read, is no
        // match (captured eu-west-2, 2026-11-12).
        WhereCondition::Search(search, first, second) => match (value(first), value(second)) {
            (Some(first), Some(second)) => match search {
                Search::BeginsWith => begins_with(&first, &second),
                Search::Contains => holds_value(&first, &second),
            },
            _ => false,
        },
        // A condition on a path and a value is read by `matches_conditions`
        // before it gets here, and `Not` is unwrapped there too.
        WhereCondition::Comparison(_)
        | WhereCondition::NotComparison(_)
        | WhereCondition::Exists(_)
        | WhereCondition::NotExists(_)
        | WhereCondition::BeginsWith(..)
        | WhereCondition::NotBeginsWith(..)
        | WhereCondition::Between(..)
        | WhereCondition::NotBetween(..)
        | WhereCondition::In(..)
        | WhereCondition::Contains(..)
        | WhereCondition::NotContains(..)
        | WhereCondition::IsMissing(_)
        | WhereCondition::IsNotMissing(_)
        | WhereCondition::IsType(..)
        | WhereCondition::IsNotType(..)
        | WhereCondition::Not(_) => false,
        WhereCondition::Refused(_) => {
            debug_assert!(false, "a refused condition reached evaluation");
            false
        }
    }
}

/// An operand's value for an item, or `None` when it has none: a missing path,
/// or the size of a value that has no size. A string's size is its length in
/// UTF-16 code units, as Java counts it (captured eu-west-2 and us-east-1,
/// 2026-10-09: `héllo` is 5 and an emoji 2).
fn operand_value(
    item: &Item,
    operand: &Operand,
    parameters: &[AttributeValue],
) -> Option<AttributeValue> {
    match operand {
        Operand::Path(path) => resolve_nested_path(item, path).cloned(),
        Operand::Value(value) => resolve_value(value, parameters).ok(),
        Operand::Condition(condition) => Some(AttributeValue::BOOL(matches_conditions(
            item,
            std::slice::from_ref(condition.as_ref()),
            parameters,
        ))),
        Operand::Size(inner) => {
            let size = match operand_value(item, inner, parameters)? {
                AttributeValue::S(s) => s.encode_utf16().count(),
                AttributeValue::B(b) => b.len(),
                AttributeValue::SS(set) => set.len(),
                AttributeValue::NS(set) => set.len(),
                AttributeValue::BS(set) => set.len(),
                AttributeValue::L(list) => list.len(),
                AttributeValue::M(map) => map.len(),
                _ => return None,
            };
            Some(AttributeValue::N(size.to_string()))
        }
        Operand::Refused(_) => {
            debug_assert!(false, "a refused operand reached evaluation");
            None
        }
    }
}

/// Whether `path` holds a value containing `substr_val`, as [`holds_value`]
/// decides it.
///
/// Shared by `CONTAINS` and `NOT CONTAINS` so the two cannot answer different
/// questions. A path that does not resolve, or a value that cannot be compared
/// to the operand, contains nothing.
fn contains_value(
    item: &Item,
    path: &str,
    substr_val: &PartiqlValue,
    parameters: &[AttributeValue],
) -> bool {
    let Some(item_val) = resolve_nested_path(item, path) else {
        return false;
    };
    let Ok(substr) = resolve_value(substr_val, parameters) else {
        return false;
    };
    holds_value(item_val, &substr)
}

/// Whether `value` holds `target`: a substring of a string, a run of bytes in
/// a binary, a member of a set, or an element of a list, which holds a value
/// and not a list of it. Values of other types hold nothing (captured
/// eu-west-2, 2026-11-12, for a binary, a binary set and a number set).
fn holds_value(value: &AttributeValue, target: &AttributeValue) -> bool {
    match (value, target) {
        (AttributeValue::S(s), AttributeValue::S(sub)) => s.contains(sub.as_str()),
        (AttributeValue::B(b), AttributeValue::B(sub)) => {
            sub.is_empty() || b.windows(sub.len()).any(|window| window == sub.as_slice())
        }
        (AttributeValue::SS(set), AttributeValue::S(val)) => set.contains(val),
        (AttributeValue::NS(set), AttributeValue::N(val)) => set.contains(val),
        (AttributeValue::BS(set), AttributeValue::B(val)) => set.contains(val),
        (AttributeValue::L(list), target) => list.contains(target),
        _ => false,
    }
}

/// Resolve a dotted/indexed path to a nested attribute value.
///
/// Supports paths like `"a"`, `"a.b.c"`, and `"a[0].b"`.
fn resolve_nested_path<'a>(item: &'a Item, path: &str) -> Option<&'a AttributeValue> {
    // Fast path: no dots, brackets or quoted name means a simple top-level
    // lookup.
    if !path.contains(['.', '[']) && !path.starts_with('"') {
        return item.get(path);
    }

    let segments = split_path_segments(path)?;
    if segments.is_empty() {
        return None;
    }

    // First segment must be a map key on the top-level item
    let mut current = match &segments[0] {
        PathSegment::Key(k) => item.get(k.as_ref())?,
        PathSegment::Index(_) => return None,
    };

    for seg in &segments[1..] {
        current = match seg {
            PathSegment::Key(k) => match current {
                AttributeValue::M(map) => map.get(k.as_ref())?,
                _ => return None,
            },
            PathSegment::Index(idx) => match current {
                AttributeValue::L(list) => list.get(*idx)?,
                _ => return None,
            },
        };
    }

    Some(current)
}

/// Format a BigDecimal number, stripping unnecessary trailing zeros.
fn format_bigdecimal(n: &bigdecimal::BigDecimal) -> String {
    let normalized = n.normalized();
    if normalized.as_bigint_and_exponent().1 < 0 {
        normalized.with_scale(0).to_string()
    } else {
        normalized.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `set_add` appends the members it doesn't hold, in the order written,
    /// once each; `set_delete` keeps the held members it doesn't name. A
    /// number set matches by value. Each member's key is worked out once, so a
    /// large set costs in proportion to its size rather than its square.
    #[test]
    fn set_members_combine_once_per_member() {
        let s = |v: &[&str]| v.iter().map(|m| m.to_string()).collect::<Vec<_>>();
        let held = s(&["a", "b", "c"]);
        assert_eq!(
            combine_set_members(&held, &s(&["c", "d", "d", "e"]), false, String::clone),
            s(&["a", "b", "c", "d", "e"])
        );
        assert_eq!(
            combine_set_members(&held, &s(&["c", "a", "z"]), true, String::clone),
            s(&["b"])
        );
        let numbers = s(&["1", "2.0", "30"]);
        let by_value = |n: &String| crate::types::normalize_dynamo_number(n);
        assert_eq!(
            combine_set_members(&numbers, &s(&["2", "3e1", "4"]), false, by_value),
            s(&["1", "2.0", "30", "4"])
        );
        assert_eq!(
            combine_set_members(&numbers, &s(&["1.00", "30"]), true, by_value),
            s(&["2.0"])
        );

        let held: Vec<String> = (0..2_000).map(|i| format!("h{i}")).collect();
        let change: Vec<String> = (0..2_000).map(|i| format!("c{i}")).collect();
        for delete in [false, true] {
            let calls = std::cell::Cell::new(0usize);
            let counted = |m: &String| {
                calls.set(calls.get() + 1);
                m.clone()
            };
            combine_set_members(&held, &change, delete, counted);
            assert_eq!(
                calls.get(),
                held.len() + change.len(),
                "set_{} worked out {} keys for {} members",
                if delete { "delete" } else { "add" },
                calls.get(),
                held.len() + change.len()
            );
        }
    }

    /// A statement's WHERE clause as read, without the statement check, so a
    /// clause can be evaluated with fewer parameters than it holds.
    fn where_of(statement: &str) -> WhereClause {
        match crate::partiql::parser::parse_statement(statement)
            .ok()
            .expect("parses")
            .statement
        {
            Statement::Select {
                where_clause: Some(wc),
                ..
            } => wc,
            other => panic!("expected a SELECT with WHERE: {other:?}"),
        }
    }

    /// The fingerprint gives the same answer for the same statement and
    /// parameters, and tells apart any change to the text as written or to a
    /// parameter, so a NextToken resumes only the read it was minted for.
    #[test]
    fn a_fingerprint_follows_the_text_as_written() {
        let fingerprint = |statement: &str| statement_fingerprint(statement, &[]);
        let a = r#"SELECT * FROM "t" WHERE pk = 'k' AND (a = 1 OR b = 2)"#;
        let b = r#"SELECT * FROM "t" WHERE pk = 'k' AND (a = 1 OR b = 3)"#;
        let c = r#"SELECT * FROM "t" WHERE pk = 'k' AND (a = 1 AND b = 2)"#;
        let spaced = r#"SELECT * FROM "t" WHERE pk = 'k' AND (a = 1 OR  b = 2)"#;
        let lower = r#"select * FROM "t" WHERE pk = 'k' AND (a = 1 OR b = 2)"#;
        assert_eq!(fingerprint(a), fingerprint(a));
        for other in [b, c, spaced, lower] {
            assert_ne!(fingerprint(a), fingerprint(other), "{other}");
        }

        // Parameters count by value.
        let with =
            |p: &[AttributeValue]| statement_fingerprint(r#"SELECT * FROM "t" WHERE pk = ?"#, p);
        let one = [AttributeValue::S("1".to_string())];
        let two = [AttributeValue::S("2".to_string())];
        assert_eq!(with(&one), with(&one));
        assert_ne!(with(&one), with(&two));
        assert_ne!(with(&one), with(&[]));
    }

    /// A placeholder with no parameter to fill it decides nothing, whatever
    /// the condition: each of these would hold of the item if the missing
    /// value were simply skipped (a `<>`, a negation, or an IN list whose
    /// other member matches).
    #[test]
    fn a_condition_short_of_its_parameters_never_matches() {
        let item: Item = [
            ("pk".to_string(), AttributeValue::S("a".to_string())),
            ("tag".to_string(), AttributeValue::S("x".to_string())),
        ]
        .into_iter()
        .collect();
        let matched: Vec<&str> = [
            ("Comparison", "flag <> ?"),
            ("NotComparison", "NOT flag = ?"),
            ("In", "tag IN [?, 'x']"),
            ("Compare", "size(tag) <> ?"),
            ("Compare, parameter first", "? <> size(tag)"),
            // A condition function is an operand too: the call itself is
            // fine, and it is the placeholder beside it that is unfilled.
            ("Condition operand", "attribute_exists(flag) <> ?"),
            (
                "Condition operand holding the parameter",
                "attribute_type(flag, ?) <> tag",
            ),
            (
                "Condition operand holding the parameter, on a present path",
                "attribute_type(tag, ?) <> flag",
            ),
            (
                "Condition operand, parameter first",
                "? <> attribute_exists(flag)",
            ),
            (
                "Condition operand under NOT",
                "NOT attribute_exists(flag) = ?",
            ),
            (
                "Condition operand in an IN list",
                "attribute_exists(flag) IN [?, false]",
            ),
            (
                "Condition operand in an IN list under NOT",
                "NOT attribute_exists(flag) IN [?, true]",
            ),
            (
                "begins_with on a parameter and a path, under NOT",
                "NOT begins_with(?, tag)",
            ),
            (
                "contains on a parameter and a path, under NOT",
                "NOT contains(?, tag)",
            ),
        ]
        .into_iter()
        .filter(|(_, clause)| {
            let wc = where_of(&format!(r#"SELECT * FROM "t" WHERE {clause}"#));
            matches_where(&item, Some(&wc), &[])
        })
        .map(|(kind, _)| kind)
        .collect();
        assert!(
            matched.is_empty(),
            "matched with no parameters: {matched:?}"
        );
        // The same conditions with their parameter supplied are evaluated.
        let wc = where_of(r#"SELECT * FROM "t" WHERE tag IN [?, 'x']"#);
        assert!(matches_where(
            &item,
            Some(&wc),
            &[AttributeValue::S("y".to_string())]
        ));
        // And so are the condition function forms: with the parameter
        // supplied, each of them holds of this item, so it is the missing
        // parameter and nothing else that stops them above.
        let supplied = AttributeValue::BOOL(true);
        for clause in [
            "attribute_exists(flag) <> ?",
            "? <> attribute_exists(flag)",
            "attribute_type(flag, ?) <> tag",
            "attribute_type(tag, ?) <> flag",
            "NOT attribute_exists(flag) = ?",
            "attribute_exists(flag) IN [?, false]",
            "NOT attribute_exists(flag) IN [?, true]",
            "NOT begins_with(?, tag)",
            "NOT contains(?, tag)",
        ] {
            let wc = where_of(&format!(r#"SELECT * FROM "t" WHERE {clause}"#));
            assert!(
                matches_where(&item, Some(&wc), std::slice::from_ref(&supplied)),
                "{clause}"
            );
        }
    }

    /// The first refusal the statement check finds in a SELECT's WHERE clause.
    fn operand_refusal(clause: &str, parameters: &[AttributeValue]) -> Option<String> {
        let parsed = crate::partiql::parser::parse_statement(&format!(
            r#"SELECT * FROM "t" WHERE {clause}"#
        ))
        .ok()
        .expect("parses");
        validate_operand_types(statement_where_clause(&parsed.statement), parameters)
            .err()
            .map(|e| e.to_string())
    }

    /// A refused call keeps the operands it was written with, so a refusal
    /// inside one of them comes first, a type among them included.
    #[test]
    fn a_refused_call_reports_its_operands_first() {
        let count = |name: &str, n: usize| {
            format!(
                "Incorrect number of operands for operator or function; operator or function: \
                 {name}, number of operands: {n}"
            )
        };
        let size_bool = "Incorrect operand type for operator or function; operator or function: \
                         size, operand type: BOOL";
        assert_eq!(
            operand_refusal("attribute_exists(size(s, s))", &[]),
            Some(count("size", 2))
        );
        assert_eq!(
            operand_refusal("size(size(true), 1) > 0", &[]),
            Some(size_bool.to_string())
        );
        assert_eq!(
            operand_refusal(
                "attribute_type(size(?, 1), 'N')",
                &[AttributeValue::S("a".into())]
            ),
            Some(count("size", 2))
        );
        assert_eq!(
            operand_refusal("size(?) > 0 AND n = n", &[AttributeValue::BOOL(true)]),
            Some(size_bool.to_string())
        );
        assert_eq!(operand_refusal("size(s) > 0 AND n = 1", &[]), None);
    }

    /// A clause refused for an operand is checked as written, not flattened,
    /// so one too long for the flattening's budget still reports the IN.
    #[test]
    fn a_long_refused_clause_reports_its_in_limit() {
        let path = "a".repeat(4_000);
        let values = vec!["1"; 101].join(",");
        assert_eq!(
            operand_refusal(
                &format!("NOT {path} IN [{values}] AND (x = 1 OR x = 2)"),
                &[]
            ),
            Some(
                "The IN operator is provided with too many operands; number of operands: 101"
                    .to_string()
            )
        );
    }
}
